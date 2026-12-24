// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// fenceWorkers is how many Fences are enforced at once: Fences are
// independent, and one call that waits for its timeout must not hold back
// another Machine's recovery.
const fenceWorkers = 4

// fenceReconciler enforces the Fences that name its plugin (network-provider
// spec §5): it fences each interface subject the Fence gives the plugin at
// the backend, up to its epoch, then applies its own entry of the Fence's
// status under its own field manager. Once the lifecycle controller let a
// Fence go, or the Fence is deleted, it unfences its subjects.
//
// Fence and Unfence of one Machine never interleave: an Unfence ends every
// address fence of a subject, whichever Fence set it. Each runs under the
// Machine's lock (see machineLocks), which covers the read of the Machine's
// other Fences and the calls.
//
// In a cell it enforces the Fences of the cell's own executions
// (cellconn.OursToFence), through a cellconn.Conn.
type fenceReconciler struct {
	client.Client
	inCell bool
	// reader reads past the cache: an Unfence decides on the Machine's
	// Fences as the apiserver shows them.
	reader      client.Reader
	plugin      string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	network     networkruntimev1alpha1.NetworkRuntimeClient
	locks       machineLocks
	// gone holds the Fences deleted and not lifted yet, by UID: a deleted
	// Fence is unfenced (see liftGone), and its spec is gone from the cache
	// by the time it is reconciled. A deletion while the
	// networkprovider does not run is missed, and its subjects stay fenced:
	// the Machine's UID is never used again.
	gone sync.Map
}

// machineLocks are a mutex per Machine UID. They are never dropped: a
// Machine's lock is a few bytes, and Machines with Fences are few.
type machineLocks struct {
	m sync.Map
}

// lock locks the Machine uid's mutex, and returns its unlock.
func (l *machineLocks) lock(uid types.UID) func() {
	mu, _ := l.m.LoadOrStore(uid, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	return mu.(*sync.Mutex).Unlock
}

// Reconcile enforces one Fence naming the plugin, or unfences it once it is
// let go (see LetGo) or deleted. Its entry only moves forward: once it is
// Enforced for the Fence's present spec, or the Fence is Complete, the Fence is
// only looked at to unfence it. Every call is bounded by the call timeout; NotFound counts as done, but not for a delegated
// Machine (see done). A transient error retries with backoff and reports
// nothing; any other refusal reports Failed with the error, and retries after
// the resync interval. So does a Fence that covers a grant another
// registration of the plugin may still hold (see unconfirmed): this
// provider's backend cannot fence it. And so does the Fence of a lost host that
// did not cut the host off at the network, for whatever reason, while an
// interface needs it and no operator vouches for the host (see hostCut and
// cellconn.ExclusionOpen): the interfaces are fenced as they can be, and the
// recovery waits.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	err := r.Get(ctx, req.NamespacedName, f)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	found := err == nil
	retry, err := r.liftGone(ctx, req.NamespacedName, f.UID)
	if err != nil {
		return ctrl.Result{}, err
	}
	var res ctrl.Result
	if retry {
		res.RequeueAfter = r.resync
	}
	if !found || !slices.Contains(f.Spec.Enforcers, r.plugin) || !cellconn.OursToFence(f, r.inCell) {
		return res, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if LetGo(f) {
		_, err := r.lift(ctx, f)
		return res, err
	}
	// A Complete Fence is never enforced again, whatever number the entry has: it may
	// be lifted already.
	if lifecycle.Complete(f) || runtimev1alpha1.Enforced(f, r.plugin) {
		return res, nil
	}
	if msg := cellconn.WholeInCell(f); r.inCell && msg != "" {
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, msg)
	}
	grants, err := r.covered(ctx, f)
	if err != nil {
		return ctrl.Result{}, err
	}
	// A cell knows no registration: its grants are made from the assignment's,
	// which central checked.
	if !r.inCell {
		held, err := r.unconfirmed(ctx, grants)
		if err != nil {
			return ctrl.Result{}, err
		}
		if held != "" {
			return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, held)
		}
	}
	unlock := r.locks.lock(f.Spec.MachineRef.UID)
	by, missed, err := r.fence(ctx, f)
	unlock()
	if err != nil {
		if msg := cellconn.FenceRefusal(f, "machine "+f.Spec.MachineRef.Name, err); msg != "" {
			return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, msg)
		}
		if computelet.Classify(err) == computelet.Transient {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, err.Error())
	}
	cut, says := hostCut(f, r.plugin, by, missed)
	message := fmt.Sprintf("fenced %d interface(s) of machine %s; %s", len(Interfaces(f, r.plugin)), f.Spec.MachineRef.Name, says)
	if !cut && cellconn.ExclusionOpen(f) {
		if required := requiresHostFencing(f, r.plugin, grants); len(required) > 0 {
			message += fmt.Sprintf(". Its interface(s) %s require that (hostFencing). %s", strings.Join(required, ", "), cellconn.ConfirmExclusion)
			return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, message)
		}
	}
	return res, r.report(ctx, f, runtimev1alpha1.FenceEnforcerEnforced, message)
}

// hostFencing is how a backend cuts a lost host off as a whole, by its
// capabilities: by the end of its generation (GenerationFencing), which goes
// before, or by its addresses (AddressFencing).
type hostFencing struct{ generations, addresses bool }

// hostCut reports whether f cut its host off at the network, and says so; if
// not, also why: the backend of plugin fences no host as a whole (by), f does not
// name the host in the way the backend needs, or the backend answered that the
// host was not cut off (missed, see fence). One interface is enough: the host
// then has a way in that is not cut off.
//
// Only a Fence with hostExclusionRequired waits for the cut, until an operator
// confirms the host's exclusion on it. A CellLost one exists only once the
// operator confirmed the exclusion of the cell for that loss (the lifecycle
// controller's createFence), which stands for it.
func hostCut(f *runtimev1alpha1.Fence, plugin string, by hostFencing, missed []string) (cut bool, says string) {
	if !fencesHost(f) { // an operator's
		return false, "the host was not cut off at the network: the Fence names no address of it (it was not known to be lost, or no address of its own is known)"
	}
	var why []string
	how, named := "the end of its generation", "the generations that the Fence names"
	switch {
	case by.generations:
		for _, h := range f.Spec.LostHosts {
			named += fmt.Sprintf(" (host %s under %s)", h.Name, h.Generation)
		}
		if len(f.Spec.LostHosts) == 0 && !f.Spec.CellLost {
			why = append(why, "the Fence names no host whose generation is over")
		}
	case by.addresses:
		how, named = "its addresses", "the Fence's addresses ("+strings.Join(f.Spec.HostAddresses, ", ")+")"
		if len(f.Spec.HostAddresses) == 0 {
			why = append(why, "the Fence names no address of the host (it reported none, or a host that is not lost reports them too)")
		}
	default:
		why = append(why, fmt.Sprintf("network plugin %s does not declare address-fencing or generation-fencing", plugin))
	}
	if len(missed) > 0 {
		why = append(why, named+" missed it: "+strings.Join(missed, "; "))
	}
	if len(why) == 0 {
		return true, "the lost host was cut off at the network by " + how
	}
	says = "the lost host was not cut off at the network: " + strings.Join(why, ", and ")
	switch {
	case f.Spec.Reason == runtimev1alpha1.FenceReasonCellLost, f.Spec.CellLost:
		says += "; the operator's confirmation of the cell's exclusion stands for it"
	case f.Spec.HostExclusionRequired && !cellconn.ExclusionOpen(f):
		says += "; the operator's confirmation of the host's exclusion stands for it"
	}
	return false, says
}

// fencesHost reports whether f is the Fence of a host lost as a whole: its
// reason says so, or it requires the host's exclusion, names its addresses or
// names the host as lost (a Manual one).
func fencesHost(f *runtimev1alpha1.Fence) bool {
	return lifecycle.HostIsLost(f.Spec.Reason) || f.Spec.HostExclusionRequired || len(f.Spec.HostAddresses) > 0 || len(f.Spec.LostHosts) > 0
}

// fence makes the plugin's Fence calls of f. For the Fence of a lost host it
// returns how the backend cuts off a host as a whole; for any other, nothing.
// missed is, per interface whose host the backend says was not cut off, why:
// that interface is fenced, like every other, and what the miss means is
// hostCut's. Call it under f's Machine's lock.
func (r *fenceReconciler) fence(ctx context.Context, f *runtimev1alpha1.Fence) (by hostFencing, missed []string, err error) {
	// The capability is read for the Fence itself: one taken for absent while
	// the endpoint is away would fence a lost host without its addresses.
	if fencesHost(f) {
		if by, err = hostFencingOf(ctx, r.eps.conn, r.callTimeout); err != nil {
			return by, nil, err
		}
	}
	ctx = r.of(ctx, f)
	for _, fr := range FenceRequests(f, r.plugin, by.addresses) {
		if fr.GetEndsDelegation() != nil && !r.eps.delegates() {
			return by, nil, cellconn.ErrUnsupported
		}
		resp, err := eriCall(ctx, r.callTimeout, r.network.Fence, fr)
		if err = r.done(f, err); err != nil {
			return by, nil, fmt.Errorf("fencing interface %s up to epoch %d: %w", fr.GetSubject().GetInterface(), fr.GetUpToEpoch(), err)
		}
		if why := resp.GetHostNotCutOff(); why != "" && fencesHost(f) {
			missed = append(missed, fmt.Sprintf("interface %s: %s", fr.GetSubject().GetInterface(), why))
		}
	}
	return by, missed, nil
}

// of returns ctx for the calls of f: in a cell, with f's own assignment, also
// where f is another than the Fence reconciled (see lift).
func (r *fenceReconciler) of(ctx context.Context, f *runtimev1alpha1.Fence) context.Context {
	if r.inCell {
		return cellconn.WithAssignment(ctx, f.Spec.AssignmentRef.UID)
	}
	return ctx
}

// done returns err, the answer to a call for f, unless it says that nothing is
// left to do: NotFound for an undelegated Machine, and in a cell that the
// delegation is over (cellconn.Over). For a delegated Machine NotFound says
// nothing, as the NetworkRuntime creates the record it does not have (M5
// contracts, 1.2).
func (r *fenceReconciler) done(f *runtimev1alpha1.Fence, err error) error {
	switch {
	case f.Spec.AssignmentRef == nil:
		return ignoreERINotFound(err)
	case r.inCell && cellconn.Over(err):
		return nil
	}
	return err
}

// hostFencingOf returns how the backend at conn declares that it cuts off a host.
// Without an answer nobody may act as if it did not: the caller retries.
func hostFencingOf(ctx context.Context, conn grpc.ClientConnInterface, timeout time.Duration) (hostFencing, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	caps, err := computelet.CheckEndpoint(ctx, conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return hostFencing{}, fmt.Errorf("reading the NetworkRuntime's capabilities: %w", err)
	}
	return hostFencing{generations: caps[capability.GenerationFencing] == "true", addresses: caps[capability.AddressFencing] == "true"}, nil
}

// LetGo reports whether the lifecycle controller let f go: it is Complete,
// and no longer held by lifecycle.FinalizerRelease, nor being deleted. The
// lifecycle controller holds every Fence before it completes it, and lets it
// go once its Machine moved past the epoch and no grant it covers is left.
func LetGo(f *runtimev1alpha1.Fence) bool {
	return lifecycle.Complete(f) && !controllerutil.ContainsFinalizer(f, lifecycle.FinalizerRelease) && f.DeletionTimestamp.IsZero()
}

// standing reports whether f is a Fence of the plugin's that still stands:
// it names the plugin and a network part, is this side's to enforce, and is
// not let go.
func (r *fenceReconciler) standing(f *runtimev1alpha1.Fence) bool {
	return f.Spec.Network != nil && slices.Contains(f.Spec.Enforcers, r.plugin) && !LetGo(f) &&
		cellconn.OursToFence(f, r.inCell) && (!r.inCell || cellconn.WholeInCell(f) == "")
}

// liftGone lifts the Fences deleted under name (see gone), other than the
// live one, uid, of that name now: one at a time, each once it may be
// lifted (see liftable). A deleted Fence stays in gone until every one of
// its interfaces is lifted, as no standing Fence of its Machine covers it
// any more; retry says some stays, to be looked at again after the resync
// interval.
func (r *fenceReconciler) liftGone(ctx context.Context, name types.NamespacedName, uid types.UID) (retry bool, err error) {
	var deleted []*runtimev1alpha1.Fence
	r.gone.Range(func(k, v any) bool {
		if f := v.(*runtimev1alpha1.Fence); client.ObjectKeyFromObject(f) == name && f.UID != uid {
			deleted = append(deleted, f)
		}
		return true
	})
	for _, f := range deleted {
		ok, err := r.liftable(ctx, f)
		if err != nil {
			return true, err
		}
		if !ok && r.inCell {
			// Nothing in the cell says later that the host may be back: the
			// address fences stay until the backend ends them.
			r.gone.Delete(f.UID)
			continue
		}
		if !ok {
			retry = true
			continue
		}
		blocked, err := r.lift(ctx, f)
		if err != nil {
			return true, err
		}
		if blocked > 0 {
			retry = true
			continue
		}
		r.gone.Delete(f.UID)
	}
	return retry, nil
}

// liftable reports whether the deleted Fence f may be lifted: it was let go
// before it was deleted (Complete, not held, and deleted without a
// deletionTimestamp ever shown, so the lifecycle controller had moved past
// its epochs), or its Machine is gone or being deleted, read past the
// cache. A Fence an operator deleted while the lifecycle controller held it
// (under the Wait policy, say), or before it was Complete, fences an epoch
// its Machine may still run at: it stays fenced while the Machine lives,
// and the lifecycle controller fences the epoch anew. A cell has no Machine:
// there only a Fence that was let go may be lifted.
func (r *fenceReconciler) liftable(ctx context.Context, f *runtimev1alpha1.Fence) (bool, error) {
	if lifecycle.Complete(f) && !controllerutil.ContainsFinalizer(f, lifecycle.FinalizerRelease) && f.DeletionTimestamp.IsZero() {
		return true, nil
	}
	if r.inCell {
		return false, nil
	}
	m := &computev1alpha1.Machine{}
	if err := r.reader.Get(ctx, client.ObjectKey{Namespace: f.Namespace, Name: f.Spec.MachineRef.Name}, m); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("reading the Machine of the fence %s: %w", f.Name, err)
	}
	return m.UID != f.Spec.MachineRef.UID || !m.DeletionTimestamp.IsZero(), nil
}

// lift lifts f's fence on each of the plugin's subjects of it that no other
// Fence of the same Machine that stands covers, as the apiserver shows
// them: a subject has one watermark, and lifting it for an earlier epoch's
// Fence would lift a later one too. It returns how many of f's interfaces
// it left fenced for that reason; the standing Fence lifts them once it is
// let go. The caller decides that f may be lifted: let go (see LetGo), or
// deleted and liftable. The Machine runs at an epoch above every fenced one
// by then, or is gone, and stale callers stay stale.
//
// It runs under the Machine's lock, and fences again, after the Unfence,
// every Fence of the Machine that stands by then, read anew: none may have
// been lifted. Unfence is idempotent: a restart may repeat it. A transient
// error retries with backoff; any other refusal of an Unfence is logged,
// as the fence then simply stays.
//
// Unfence ends address fences and never a watermark, so the second Fence
// restores those only. In a cell an Unfence of a delegation that is over, or
// that the backend does not have, is done.
func (r *fenceReconciler) lift(ctx context.Context, f *runtimev1alpha1.Fence) (int, error) {
	if f.Spec.Network == nil || !slices.Contains(f.Spec.Enforcers, r.plugin) || !cellconn.OursToFence(f, r.inCell) || r.inCell && cellconn.WholeInCell(f) != "" {
		return 0, nil
	}
	defer r.locks.lock(f.Spec.MachineRef.UID)()
	others, err := r.siblings(ctx, f)
	if err != nil {
		return 0, err
	}
	covered := map[string]bool{}
	for i := range others {
		if r.standing(&others[i]) {
			for _, iface := range Interfaces(&others[i], r.plugin) {
				covered[iface] = true
			}
		}
	}
	blocked := 0
	for _, req := range UnfenceRequests(f, r.plugin) {
		if covered[req.GetSubject().GetInterface()] {
			blocked++
			continue
		}
		_, err := eriCall(r.of(ctx, f), r.callTimeout, r.network.Unfence, req)
		if err = ignoreERINotFound(err); err == nil || r.inCell && (cellconn.Over(err) || eristatus.Reason(err) == eristatus.ReasonNotDelegated) {
			continue
		}
		if computelet.Classify(err) == computelet.Transient {
			return 0, fmt.Errorf("unfencing interface %s: %w", req.GetSubject().GetInterface(), err)
		}
		ctrl.LoggerFrom(ctx).Info("the backend refused to unfence", "interface", req.GetSubject().GetInterface(), "error", err.Error())
	}
	if others, err = r.siblings(ctx, f); err != nil {
		return 0, err
	}
	for i := range others {
		if r.standing(&others[i]) {
			_, _, err := r.fence(ctx, &others[i])
			if eristatus.Reason(err) == eristatus.ReasonDelegatedRangeNotCovered &&
				(lifecycle.Complete(&others[i]) || runtimev1alpha1.Enforced(&others[i], r.plugin)) {
				// A later delegation is active by now; what this Fence cut off
				// stays cut off (M5 contracts, section 6).
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("fencing again the fence %s after an unfence: %w", others[i].Name, err)
			}
		}
	}
	return blocked, nil
}

// siblings lists the other Fences of f's Machine, past the cache.
func (r *fenceReconciler) siblings(ctx context.Context, f *runtimev1alpha1.Fence) ([]runtimev1alpha1.Fence, error) {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.reader.List(ctx, fences, client.InNamespace(f.Namespace),
		client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(f.Spec.MachineRef.UID)}); err != nil {
		return nil, fmt.Errorf("listing the Machine's fences: %w", err)
	}
	var others []runtimev1alpha1.Fence
	for _, o := range fences.Items {
		if o.UID != f.UID && o.Spec.MachineRef.UID == f.Spec.MachineRef.UID {
			others = append(others, o)
		}
	}
	return others, nil
}

// report applies the plugin's own entry of f's status, guarded by f's UID,
// under the plugin's enforcer field manager. It writes nothing when f
// already shows the entry; a Fence gone is done. The entry is about f as it was
// read, which its number says: an entry about an older spec counts for nobody,
// and the Fence's validation lets it replace no newer one. For a delegated Machine
// an entry other than Enforced is also conditional on f as it was read, because a
// later answer may be about a later delegation (M5 contracts, section 6).
func (r *fenceReconciler) report(ctx context.Context, f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase, message string) error {
	if e := runtimev1alpha1.EnforcerStatus(f, r.plugin); e != nil && e.Phase == phase && e.Message == message && e.ObservedGeneration == f.Generation {
		return nil
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithEnforcers(runtimeac.FenceEnforcerStatus().
			WithName(r.plugin).
			WithPhase(phase).
			WithMessage(message).
			WithObservedGeneration(f.Generation)))
	if f.Spec.AssignmentRef != nil && phase != runtimev1alpha1.FenceEnforcerEnforced {
		obj.WithResourceVersion(f.ResourceVersion)
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(r.plugin)), client.ForceOwnership); err != nil {
		if err := applyutil.IgnoreGone(err); err != nil {
			return fmt.Errorf("reporting the fence %s: %w", f.Name, err)
		}
	}
	return nil
}

// SetupWithManager registers the reconciler. Fences are few; the cache holds
// them all, and Fences that do not name the plugin are left alone. A Fence's
// update (its completion, its hold going) enqueues it, and so do the other
// Fences of its Machine: one let go may free another's unfence.
func (r *fenceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	options := controller.Options{MaxConcurrentReconciles: fenceWorkers}
	if r.inCell {
		options.RateLimiter = cellconn.Backoff(r.resync)
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("networkprovider-fence").
		For(&runtimev1alpha1.Fence{}, builder.WithPredicates(predicate.Funcs{DeleteFunc: func(e event.DeleteEvent) bool {
			// The deleted Fence's spec, which its reconcile unfences.
			if f, ok := e.Object.(*runtimev1alpha1.Fence); ok && slices.Contains(f.Spec.Enforcers, r.plugin) {
				r.gone.Store(f.UID, f.DeepCopy())
			}
			return true
		}})).
		WithOptions(options).
		Watches(&runtimev1alpha1.Fence{}, siblingFences(mgr.GetClient())).
		Complete(r)
}

// siblingFences maps a Fence to the other Fences of its Machine.
func siblingFences(c client.Client) handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		machine := obj.GetLabels()[runtimev1alpha1.LabelMachineUID]
		if machine == "" {
			return nil
		}
		fences := &runtimev1alpha1.FenceList{}
		if err := c.List(ctx, fences, client.InNamespace(obj.GetNamespace()), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
			return nil
		}
		var reqs []reconcile.Request
		for i := range fences.Items {
			if fences.Items[i].UID != obj.GetUID() {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&fences.Items[i])})
			}
		}
		return reqs
	})
}
