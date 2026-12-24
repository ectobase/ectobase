// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// fenceWorkers is how many Fences are enforced at once, as in the
// networkprovider: one that takes long holds back no other Machine's recovery.
const fenceWorkers = 4

// fenceReconciler enforces the Fences that name its pool's enforcer
// (volumepool/<pool>) (recovery spec §6): it fences each volume of the Fence
// on its pool at the backend, up to the volume epoch the Fence gives, then
// applies its own entry of the Fence's status under its own field manager.
// After Fence(up_to=N), any backend call at a volume epoch ≤ N is FENCED;
// the next holder's epochs are above it.
//
// In a cell it enforces the Fences of the cell's own executions
// (cellconn.OursToFence), through a cellconn.Conn.
type fenceReconciler struct {
	client.Client
	inCell      bool
	pool        string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoints
	volumes     volumeruntimev1alpha1.VolumeRuntimeClient
}

// Reconcile enforces one Fence. Its entry only moves forward: once it is
// Enforced for the Fence's present spec, or the Fence is Complete, the Fence is
// left alone. Every call is bounded by the call
// timeout; NotFound counts as done (a volume the backend does not have has
// no holder to cut off). A transient error retries with backoff and reports
// nothing; any other refusal reports Failed with the error, and retries
// after the resync interval. In a cell, an answer that the delegation is over
// is done too (cellconn.Over).
//
// A backend that cannot tell that a lost host stopped writing has fenced the
// volume and says HOST_ADDRESSES_REQUIRED. The Fence's other volumes are fenced
// all the same, and the entry is Failed until an operator vouches for the host
// (cellconn.ExclusionOpen): no later epoch gets the volumes before.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, req.NamespacedName, f); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	name := runtimev1alpha1.VolumePoolEnforcer(r.pool)
	if !slices.Contains(f.Spec.Enforcers, name) || !cellconn.OursToFence(f, r.inCell) {
		return ctrl.Result{}, nil
	}
	if meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) || runtimev1alpha1.Enforced(f, name) {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	failed := func(msg string) (ctrl.Result, error) {
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, name, runtimev1alpha1.FenceEnforcerFailed, msg)
	}
	if r.inCell {
		if msg := cellconn.WholeInCell(f); msg != "" {
			return failed(msg)
		}
		ctx = cellconn.WithAssignment(ctx, f.Spec.AssignmentRef.UID)
	}
	reqs := FenceRequests(f, r.pool)
	var open []string
	for _, fr := range reqs {
		var err error
		if fr.GetEndsDelegation() != nil && !r.eps.load().delegates() {
			err = cellconn.ErrUnsupported
		} else {
			_, err = eriCall(ctx, r.callTimeout, r.volumes.Fence, fr)
		}
		if err = ignoreERINotFound(err); err == nil || r.inCell && cellconn.Over(err) {
			continue
		}
		if eristatus.Reason(err) == eristatus.ReasonHostAddressesRequired {
			open = append(open, fmt.Sprintf("volume %s: %v", fr.GetVolumeId(), err))
			continue
		}
		what := fmt.Sprintf("fencing volume %s up to epoch %d", fr.GetVolumeId(), fr.GetUpToEpoch())
		if msg := cellconn.FenceRefusal(f, what, err); msg != "" {
			return failed(msg)
		}
		if computelet.Classify(err) == computelet.Transient {
			return ctrl.Result{}, fmt.Errorf("fencing volume %s: %w", fr.GetVolumeId(), err)
		}
		return failed(fmt.Sprintf("%s: %v", what, err))
	}
	if len(open) > 0 {
		return failed(fmt.Sprintf("fenced %d volume(s) of pool %s, but the lost host may still write: %s. %s",
			len(reqs), r.pool, strings.Join(open, "; "), cellconn.ConfirmExclusion))
	}
	return ctrl.Result{}, r.report(ctx, f, name, runtimev1alpha1.FenceEnforcerEnforced,
		fmt.Sprintf("fenced %d volume(s) of pool %s", len(reqs), r.pool))
}

// report applies the volumeprovider's own entry of f's status, guarded by f's
// UID, under its own field manager: an apply removes what its manager owned
// and left out, and every volumeprovider shares FieldManager. It writes
// nothing when f already shows the entry; a Fence gone is done. The entry is
// about f as it was read, which its number says: an entry about an older spec
// counts for nobody, and the Fence's validation lets it replace no newer one. For
// a delegated Machine an entry other than Enforced is also conditional on f as it
// was read, because a later answer may be about a later delegation (M5 contracts,
// section 6).
func (r *fenceReconciler) report(ctx context.Context, f *runtimev1alpha1.Fence, name string, phase runtimev1alpha1.FenceEnforcerPhase, message string) error {
	if e := runtimev1alpha1.EnforcerStatus(f, name); e != nil && e.Phase == phase && e.Message == message && e.ObservedGeneration == f.Generation {
		return nil
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithEnforcers(runtimeac.FenceEnforcerStatus().
			WithName(name).
			WithPhase(phase).
			WithMessage(message).
			WithObservedGeneration(f.Generation)))
	if f.Spec.AssignmentRef != nil && phase != runtimev1alpha1.FenceEnforcerEnforced {
		obj.WithResourceVersion(f.ResourceVersion)
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(name)), client.ForceOwnership); err != nil {
		if applyutil.IsGone(err) {
			return nil
		}
		return fmt.Errorf("reporting the fence %s: %w", f.Name, err)
	}
	return nil
}

// SetupWithManager registers the reconciler. Fences are few; the cache holds
// them all, and Fences that do not name the pool are left alone.
func (r *fenceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	options := controller.Options{MaxConcurrentReconciles: fenceWorkers}
	if r.inCell {
		options.RateLimiter = cellconn.Backoff(r.resync)
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("volumeprovider-fence").
		For(&runtimev1alpha1.Fence{}).
		WithOptions(options).
		Complete(r)
}
