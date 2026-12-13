// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"context"
	"fmt"
	"slices"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/pkg/poollet"
)

// fenceWorkers is how many Fences are enforced at once: Fences are
// independent, and one call that waits for its timeout must not hold back
// another Machine's recovery.
const fenceWorkers = 4

// fenceReconciler enforces the Fences that name its class (network-provider
// spec §5): it fences each interface subject of the Fence's network part at
// the backend, up to its epoch, then applies its own entry of the Fence's
// status under its own field manager. Once the lifecycle controller let a
// Fence go, it unfences its subjects.
type fenceReconciler struct {
	client.Client
	class       string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	network     networkruntimev1alpha1.NetworkRuntimeClient
}

// Reconcile enforces one Fence naming the class, or unfences it once it is
// let go (see LetGo). Its entry only moves forward: once it is Enforced, the
// Fence is only looked at to unfence it. Every call is bounded by the call
// timeout; NotFound counts as done. A transient error retries with backoff
// and reports nothing; any other refusal reports Failed with the error, and
// retries after the resync interval.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, req.NamespacedName, f); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !slices.Contains(f.Spec.Enforcers, r.class) {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if e := runtimev1alpha1.EnforcerStatus(f, r.class); e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced {
		return ctrl.Result{}, r.unfence(ctx, f)
	}
	reqs := FenceRequests(f, r.class)
	for _, fr := range reqs {
		_, err := eriCall(ctx, r.callTimeout, r.network.Fence, fr)
		if err = ignoreERINotFound(err); err == nil {
			continue
		}
		if poollet.Classify(err) == poollet.Transient {
			return ctrl.Result{}, fmt.Errorf("fencing interface %s: %w", fr.GetSubject().GetInterface(), err)
		}
		msg := fmt.Sprintf("fencing interface %s up to epoch %d: %v", fr.GetSubject().GetInterface(), fr.GetUpToEpoch(), err)
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, msg)
	}
	return ctrl.Result{}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerEnforced,
		fmt.Sprintf("fenced %d interface(s) of machine %s", len(reqs), f.Spec.MachineRef.Name))
}

// LetGo reports whether the lifecycle controller let f go: it is Complete,
// and no longer held by lifecycle.FinalizerRelease, nor being deleted. The
// lifecycle controller holds every Fence before it completes it, and lets it
// go once its Machine moved past the epoch and no grant it covers is left.
func LetGo(f *runtimev1alpha1.Fence) bool {
	return lifecycle.Complete(f) && !controllerutil.ContainsFinalizer(f, lifecycle.FinalizerRelease) && f.DeletionTimestamp.IsZero()
}

// unfence lifts f's fence on each of its subjects once f is let go (see
// LetGo), unless another Fence of the same Machine is not: a subject has one
// watermark, and Unfence resets it (ERI §3), so lifting it for an earlier
// epoch's Fence would lift a later one too. The Machine runs at an epoch
// above every fenced one by then, and stale callers stay stale. Unfence is
// idempotent: a restart may repeat it. A transient error retries with
// backoff; any other is logged, as the fence then simply stays.
func (r *fenceReconciler) unfence(ctx context.Context, f *runtimev1alpha1.Fence) error {
	if !LetGo(f) || f.Spec.Network == nil {
		return nil
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(f.Namespace),
		client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(f.Spec.MachineRef.UID)}); err != nil {
		return fmt.Errorf("listing the Machine's fences: %w", err)
	}
	for i := range fences.Items {
		other := &fences.Items[i]
		if other.UID != f.UID && other.Spec.MachineRef.UID == f.Spec.MachineRef.UID && other.Spec.Network != nil && !LetGo(other) {
			return nil
		}
	}
	for _, req := range UnfenceRequests(f, r.class) {
		_, err := eriCall(ctx, r.callTimeout, r.network.Unfence, req)
		if err = ignoreERINotFound(err); err == nil {
			continue
		}
		if poollet.Classify(err) == poollet.Transient {
			return fmt.Errorf("unfencing interface %s: %w", req.GetSubject().GetInterface(), err)
		}
		ctrl.LoggerFrom(ctx).Info("the backend refused to unfence", "interface", req.GetSubject().GetInterface(), "error", err.Error())
	}
	return nil
}

// report applies the class's own entry of f's status, guarded by f's UID,
// under the class's enforcer field manager. It writes nothing when f
// already shows the entry; a Fence gone is done.
func (r *fenceReconciler) report(ctx context.Context, f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase, message string) error {
	if e := runtimev1alpha1.EnforcerStatus(f, r.class); e != nil && e.Phase == phase && e.Message == message {
		return nil
	}
	obj := runtimeac.Fence(f.Name, f.Namespace).
		WithUID(f.UID).
		WithStatus(runtimeac.FenceStatus().WithEnforcers(runtimeac.FenceEnforcerStatus().
			WithName(r.class).
			WithPhase(phase).
			WithMessage(message)))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(r.class)), client.ForceOwnership); err != nil {
		if err := applyutil.IgnoreGone(err); err != nil {
			return fmt.Errorf("reporting the fence %s: %w", f.Name, err)
		}
	}
	return nil
}

// SetupWithManager registers the reconciler. Fences are few and live in
// central only; the cache holds them all, and Fences that do not name the
// class are left alone. A Fence's update (its completion, its hold going)
// enqueues it, and so do the other Fences of its Machine: one let go may
// free another's unfence.
func (r *fenceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("networkpoollet-fence").
		For(&runtimev1alpha1.Fence{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: fenceWorkers}).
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
