// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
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
// status under its own field manager. What it fenced stays fenced for good, also
// once the Fence is deleted: the subject's next epoch is above it.
//
// In a cell it enforces the Fences of the cell's own executions
// (cellconn.OursToFence), through a cellconn.Conn.
type fenceReconciler struct {
	client.Client
	inCell      bool
	reader      client.Reader // past the cache
	plugin      string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	network     networkruntimev1alpha1.NetworkRuntimeClient
}

// Reconcile enforces one Fence naming the plugin. Its entry only moves forward: once
// it is Enforced for the Fence's present spec, or the Fence is Complete, the Fence is
// left alone. Every call is bounded by the call timeout; NotFound counts as done, but
// not for a delegated Machine (see done). A transient error retries with backoff and reports
// nothing; any other refusal reports Failed with the error, and retries after
// the resync interval. So does a Fence that covers a grant another
// registration of the plugin may still hold (see unconfirmed): this
// provider's backend cannot fence it. And so does the Fence of a lost host that
// did not cut its interfaces off from the network there, for whatever reason, while
// one of them needs it and no operator vouches for the host (see hostCut and
// cellconn.ExclusionOpen): the interfaces are fenced as they can be, and the
// recovery waits.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	err := r.Get(ctx, req.NamespacedName, f)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	if err != nil || !slices.Contains(f.Spec.Enforcers, r.plugin) || !cellconn.OursToFence(f, r.inCell) {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	// A Complete Fence is never enforced again, whatever number the entry has.
	if lifecycle.Complete(f) || runtimev1alpha1.Enforced(f, r.plugin) {
		return ctrl.Result{}, nil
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
	by, missed, err := r.fence(ctx, f)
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
	return ctrl.Result{}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerEnforced, message)
}

// hostFencing is how a backend, by its capabilities, cuts a subject's old holder off
// if its host is lost and cannot let go itself: by the subject, on whatever host the
// holder is (SubjectFencing), or by the end of the host's generation, which the Fence
// has to name (GenerationFencing). Either is a cut in the network: guests on the old
// host itself, and a host that no longer follows the network's control plane, may
// still see the old holder.
type hostFencing struct{ subjects, generations bool }

// hostCut reports whether f, which the backend of plugin answered with OK, cut its
// interfaces off from the network on their old host, and says so. Nothing is said of
// the host's other Machines, which keep the network until a Fence of their own, unless
// the host's generation was ended. If f did not cut them off, hostCut says why:
// the backend cannot (by), f does not name the host as it needs, or it answered that
// the host was not cut off (missed, see fence). One interface is enough: the host then
// has a way in that is not cut off.
//
// Only a Fence with hostExclusionRequired waits for the cut, until an operator
// confirms the host's exclusion on it. A CellLost one exists only once the
// operator confirmed the exclusion of the cell for that loss (the lifecycle
// controller's createFence), which stands for it.
func hostCut(f *runtimev1alpha1.Fence, plugin string, by hostFencing, missed []string) (cut bool, says string) {
	var why []string
	named := "the generations that the Fence names"
	switch {
	case by.subjects:
		named = "the Fence"
	case by.generations:
		for _, h := range f.Spec.LostHosts {
			named += fmt.Sprintf(" (host %s under %s)", h.Name, h.Generation)
		}
		if len(f.Spec.LostHosts) == 0 && !f.Spec.CellLost {
			why = append(why, "the Fence names no host whose generation is over")
		}
	default:
		why = append(why, fmt.Sprintf("network plugin %s declares neither subject-fencing nor generation-fencing", plugin))
	}
	if len(missed) > 0 {
		why = append(why, named+" missed it: "+strings.Join(missed, "; "))
	}
	host := "the host"
	if fencesHost(f) { // any other is an operator's, who may be the first to know of a loss
		host = "the lost host"
	}
	switch {
	case len(why) > 0:
		says = "its interfaces were not cut off from the network on " + host + ": " + strings.Join(why, ", and ")
	case by.subjects:
		return true, "its interfaces were cut off from the network, on whatever host"
	default:
		return true, "its interfaces were cut off from the network on " + host + ", by the end of that host's generation"
	}
	switch {
	case f.Spec.Reason == runtimev1alpha1.FenceReasonCellLost, f.Spec.CellLost:
		says += "; the operator's confirmation of the cell's exclusion stands for it"
	case f.Spec.HostExclusionRequired && !cellconn.ExclusionOpen(f):
		says += "; the operator's confirmation of the host's exclusion stands for it"
	}
	return false, says
}

// fencesHost reports whether f is the Fence of a lost host: its reason says so, or it
// names the host as lost, or its addresses (a Manual one).
func fencesHost(f *runtimev1alpha1.Fence) bool {
	return lifecycle.HostIsLost(f.Spec.Reason) || len(f.Spec.LostHosts) > 0 || len(f.Spec.HostAddresses) > 0
}

// fence makes the plugin's Fence calls of f, and returns how the backend cuts off an
// old holder on a lost host. missed is, per interface whose host the backend says was
// not cut off, why: that interface is fenced, like every other, and what the miss
// means is hostCut's.
func (r *fenceReconciler) fence(ctx context.Context, f *runtimev1alpha1.Fence) (by hostFencing, missed []string, err error) {
	// The capability is read for the Fence itself: one taken for absent while
	// the endpoint is away would hold a recovery up.
	if by, err = hostFencingOf(ctx, r.eps.conn, r.callTimeout); err != nil {
		return by, nil, err
	}
	if r.inCell {
		ctx = cellconn.WithAssignment(ctx, f.Spec.AssignmentRef.UID)
	}
	for _, fr := range FenceRequests(f, r.plugin) {
		if fr.GetEndsDelegation() != nil && !r.eps.delegates() {
			return by, nil, cellconn.ErrUnsupported
		}
		resp, err := eriCall(ctx, r.callTimeout, r.network.Fence, fr)
		if err = r.done(f, err); err != nil {
			return by, nil, fmt.Errorf("fencing interface %s up to epoch %d: %w", fr.GetSubject().GetInterface(), fr.GetUpToEpoch(), err)
		}
		if why := resp.GetHostNotCutOff(); why != "" {
			missed = append(missed, fmt.Sprintf("interface %s: %s", fr.GetSubject().GetInterface(), why))
		}
	}
	return by, missed, nil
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

// hostFencingOf returns how the backend at conn declares that it cuts off an old holder.
// Without an answer nobody may act as if it did not: the caller retries.
func hostFencingOf(ctx context.Context, conn grpc.ClientConnInterface, timeout time.Duration) (hostFencing, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	caps, err := computelet.CheckEndpoint(ctx, conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return hostFencing{}, fmt.Errorf("reading the NetworkRuntime's capabilities: %w", err)
	}
	return hostFencing{subjects: caps[capability.SubjectFencing] == "true", generations: caps[capability.GenerationFencing] == "true"}, nil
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
// them all, and Fences that do not name the plugin are left alone.
func (r *fenceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	options := controller.Options{MaxConcurrentReconciles: fenceWorkers}
	if r.inCell {
		options.RateLimiter = cellconn.Backoff(r.resync)
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("networkprovider-fence").
		For(&runtimev1alpha1.Fence{}).
		WithOptions(options).
		Complete(r)
}
