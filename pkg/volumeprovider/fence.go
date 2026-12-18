// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// fenceReconciler enforces the Fences that name its pool's enforcer
// (volumepool/<pool>) (recovery spec §6): it fences each volume of the Fence
// on its pool at the backend, up to the volume epoch the Fence gives, then
// applies its own entry of the Fence's status under its own field manager.
// After Fence(up_to=N), any backend call at a volume epoch ≤ N is FENCED;
// the next holder's epochs are above it.
type fenceReconciler struct {
	client.Client
	pool        string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoints
	volumes     volumeruntimev1alpha1.VolumeRuntimeClient
}

// Reconcile enforces one Fence. Its entry only moves forward: once it is
// Enforced, the Fence is left alone. Every call is bounded by the call
// timeout; NotFound counts as done (a volume the backend does not have has
// no holder to cut off). A transient error retries with backoff and reports
// nothing; any other refusal reports Failed with the error, and retries
// after the resync interval.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, req.NamespacedName, f); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	name := runtimev1alpha1.VolumePoolEnforcer(r.pool)
	if !slices.Contains(f.Spec.Enforcers, name) {
		return ctrl.Result{}, nil
	}
	if e := runtimev1alpha1.EnforcerStatus(f, name); e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	reqs := FenceRequests(f, r.pool)
	for _, fr := range reqs {
		_, err := eriCall(ctx, r.callTimeout, r.volumes.Fence, fr)
		if err = ignoreERINotFound(err); err == nil {
			continue
		}
		if computelet.Classify(err) == computelet.Transient {
			return ctrl.Result{}, fmt.Errorf("fencing volume %s: %w", fr.GetVolumeId(), err)
		}
		msg := fmt.Sprintf("fencing volume %s up to epoch %d: %v", fr.GetVolumeId(), fr.GetUpToEpoch(), err)
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, name, runtimev1alpha1.FenceEnforcerFailed, msg)
	}
	return ctrl.Result{}, r.report(ctx, f, name, runtimev1alpha1.FenceEnforcerEnforced,
		fmt.Sprintf("fenced %d volume(s) of pool %s", len(reqs), r.pool))
}

// report applies the volumeprovider's own entry of f's status, guarded by f's
// UID, under its own field manager: an apply removes what its manager owned
// and left out, and every volumeprovider shares FieldManager. It writes
// nothing when f already shows the entry; a Fence gone is done.
func (r *fenceReconciler) report(ctx context.Context, f *runtimev1alpha1.Fence, name string, phase runtimev1alpha1.FenceEnforcerPhase, message string) error {
	if e := runtimev1alpha1.EnforcerStatus(f, name); e != nil && e.Phase == phase && e.Message == message {
		return nil
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithEnforcers(runtimeac.FenceEnforcerStatus().
			WithName(name).
			WithPhase(phase).
			WithMessage(message)))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(name)), client.ForceOwnership); err != nil {
		if applyutil.IsGone(err) {
			return nil
		}
		return fmt.Errorf("reporting the fence %s: %w", f.Name, err)
	}
	return nil
}

// SetupWithManager registers the reconciler. Fences are few and live in
// central only; the cache holds them all, and Fences that do not name the
// pool are left alone.
func (r *fenceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("volumeprovider-fence").
		For(&runtimev1alpha1.Fence{}).
		Complete(r)
}
