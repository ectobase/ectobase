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
	subjects, err := r.fence(ctx, f)
	if err != nil {
		if msg := cellconn.FenceRefusal(f, "machine "+f.Spec.MachineRef.Name, err); msg != "" {
			return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, msg)
		}
		if computelet.Classify(err) == computelet.Transient {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, err.Error())
	}
	cut, says := hostCut(f, r.plugin, subjects)
	message := fmt.Sprintf("fenced %d interface(s) of machine %s; %s", len(Interfaces(f, r.plugin)), f.Spec.MachineRef.Name, says)
	if !cut && cellconn.ExclusionOpen(f) {
		if required := requiresHostFencing(f, r.plugin, grants); len(required) > 0 {
			message += fmt.Sprintf(". Its interface(s) %s require that (hostFencing). %s", strings.Join(required, ", "), cellconn.ConfirmExclusion)
			return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, message)
		}
	}
	return ctrl.Result{}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerEnforced, message)
}

// hostCut reports whether f, which the backend of plugin answered with OK, cut its
// interfaces off from the network on their old host, and says so. A backend does that by
// the subject, on whatever host the old holder is, or not at all: subjects is whether it
// declares subject-fencing. It is a cut in the network: guests on the old host itself, and
// a host that no longer follows the network's control plane, may still see the old holder.
// Nothing is said of the host's other Machines, which keep the network until a Fence of
// their own.
//
// Only a Fence with hostExclusionRequired waits for the cut, until an operator
// confirms the host's exclusion on it. A CellLost one exists only once the
// operator confirmed the exclusion of the cell for that loss (the lifecycle
// controller's exclusionHold), which stands for it.
func hostCut(f *runtimev1alpha1.Fence, plugin string, subjects bool) (cut bool, says string) {
	if subjects {
		return true, "its interfaces were cut off from the network, on whatever host"
	}
	host := "the host"
	if fencesHost(f) { // any other is an operator's, who may be the first to know of a loss
		host = "the lost host"
	}
	says = fmt.Sprintf("its interfaces were not cut off from the network on %s: network plugin %s does not declare subject-fencing", host, plugin)
	switch {
	case f.Spec.Reason == runtimev1alpha1.FenceReasonCellLost, f.Spec.CellLost:
		says += "; the operator's confirmation of the cell's exclusion stands for it"
	case f.Spec.HostExclusionRequired && !cellconn.ExclusionOpen(f):
		says += "; the operator's confirmation of the host's exclusion stands for it"
	}
	return false, says
}

// fencesHost reports whether f is the Fence of a lost host: its reason says so, or it
// has the host's addresses (a Manual one).
func fencesHost(f *runtimev1alpha1.Fence) bool {
	return lifecycle.HostIsLost(f.Spec.Reason) || len(f.Spec.HostAddresses) > 0
}

// fence makes the plugin's Fence calls of f, and returns whether the backend declares
// that they cut off an old holder on a lost host.
func (r *fenceReconciler) fence(ctx context.Context, f *runtimev1alpha1.Fence) (subjects bool, err error) {
	// The capability is read for the Fence itself: one taken for absent while
	// the endpoint is away would hold a recovery up.
	if subjects, err = fencesSubjects(ctx, r.eps.conn, r.callTimeout); err != nil {
		return false, err
	}
	if r.inCell {
		ctx = cellconn.WithAssignment(ctx, f.Spec.AssignmentRef.UID)
	}
	for _, fr := range FenceRequests(f, r.plugin) {
		if fr.GetEndsDelegation() != nil && !r.eps.delegates() {
			return subjects, cellconn.ErrUnsupported
		}
		_, err := eriCall(ctx, r.callTimeout, r.network.Fence, fr)
		if err = r.done(f, err); err != nil {
			return subjects, fmt.Errorf("fencing interface %s up to epoch %d: %w", fr.GetSubject().GetInterface(), fr.GetUpToEpoch(), err)
		}
	}
	return subjects, nil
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

// fencesSubjects returns whether the backend at conn declares subject-fencing.
// Without an answer nobody may act as if it did not: the caller retries.
func fencesSubjects(ctx context.Context, conn grpc.ClientConnInterface, timeout time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	caps, err := computelet.CheckEndpoint(ctx, conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return false, fmt.Errorf("reading the NetworkRuntime's capabilities: %w", err)
	}
	return caps[capability.SubjectFencing] == "true", nil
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
