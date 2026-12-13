// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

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
// spec §5): it fences each interface subject the Fence gives the class at
// the backend, up to its epoch, then applies its own entry of the Fence's
// status under its own field manager. Once the lifecycle controller let a
// Fence go, or the Fence is deleted, it unfences its subjects.
//
// Fence and Unfence of one Machine never interleave: a subject has one
// watermark, and Unfence resets it (ERI §3). Each runs under the Machine's
// lock (see machineLocks), which covers the read of the Machine's other
// Fences and the calls.
type fenceReconciler struct {
	client.Client
	// reader reads past the cache: an Unfence decides on the Machine's
	// Fences as the apiserver shows them.
	reader      client.Reader
	class       string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	network     networkruntimev1alpha1.NetworkRuntimeClient
	locks       machineLocks
	// gone holds the Fences deleted since they were last reconciled, by
	// name: a deleted Fence is unfenced, and its spec is gone from the
	// cache by the time it is reconciled. A deletion while the
	// networkpoollet does not run is missed, and its subjects stay fenced:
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

// Reconcile enforces one Fence naming the class, or unfences it once it is
// let go (see LetGo) or deleted. Its entry only moves forward: once it is
// Enforced, the Fence is only looked at to unfence it. Every call is bounded
// by the call timeout; NotFound counts as done. A transient error retries
// with backoff and reports nothing; any other refusal reports Failed with
// the error, and retries after the resync interval.
func (r *fenceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, req.NamespacedName, f); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if gone, ok := r.gone.LoadAndDelete(req.NamespacedName); ok {
			if err := r.lift(ctx, gone.(*runtimev1alpha1.Fence), true); err != nil {
				r.gone.Store(req.NamespacedName, gone)
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}
	if !slices.Contains(f.Spec.Enforcers, r.class) {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if e := runtimev1alpha1.EnforcerStatus(f, r.class); e != nil && e.Phase == runtimev1alpha1.FenceEnforcerEnforced {
		return ctrl.Result{}, r.lift(ctx, f, false)
	}
	unlock := r.locks.lock(f.Spec.MachineRef.UID)
	n, err := r.fence(ctx, f)
	unlock()
	if err != nil {
		if poollet.Classify(err) == poollet.Transient {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.resync}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerFailed, err.Error())
	}
	return ctrl.Result{}, r.report(ctx, f, runtimev1alpha1.FenceEnforcerEnforced,
		fmt.Sprintf("fenced %d interface(s) of machine %s", n, f.Spec.MachineRef.Name))
}

// fence makes the class's Fence calls of f, and returns how many it made.
// Call it under f's Machine's lock.
func (r *fenceReconciler) fence(ctx context.Context, f *runtimev1alpha1.Fence) (int, error) {
	reqs := FenceRequests(f, r.class)
	for _, fr := range reqs {
		_, err := eriCall(ctx, r.callTimeout, r.network.Fence, fr)
		if err = ignoreERINotFound(err); err != nil {
			return 0, fmt.Errorf("fencing interface %s up to epoch %d: %w", fr.GetSubject().GetInterface(), fr.GetUpToEpoch(), err)
		}
	}
	return len(reqs), nil
}

// LetGo reports whether the lifecycle controller let f go: it is Complete,
// and no longer held by lifecycle.FinalizerRelease, nor being deleted. The
// lifecycle controller holds every Fence before it completes it, and lets it
// go once its Machine moved past the epoch and no grant it covers is left.
func LetGo(f *runtimev1alpha1.Fence) bool {
	return lifecycle.Complete(f) && !controllerutil.ContainsFinalizer(f, lifecycle.FinalizerRelease) && f.DeletionTimestamp.IsZero()
}

// standing reports whether f is a Fence of the class's that still stands:
// it names the class and a network part, and is not let go.
func (r *fenceReconciler) standing(f *runtimev1alpha1.Fence) bool {
	return f.Spec.Network != nil && slices.Contains(f.Spec.Enforcers, r.class) && !LetGo(f)
}

// lift lifts f's fence on each of the class's subjects of it once f is let
// go (see LetGo), or deleted, unless another Fence of the same Machine
// stands, as the apiserver shows them: lifting the watermark for an earlier
// epoch's Fence would lift a later one too. The Machine runs at an epoch
// above every fenced one by then, and stale callers stay stale (its UID is
// never used again once it is deleted). It runs under the Machine's lock,
// and fences again, after the Unfence, every Fence of the Machine that
// stands by then, read anew: none may have been lifted. Unfence is
// idempotent: a restart may repeat it. A transient error retries with
// backoff; any other refusal of an Unfence is logged, as the fence then
// simply stays.
func (r *fenceReconciler) lift(ctx context.Context, f *runtimev1alpha1.Fence, deleted bool) error {
	if f.Spec.Network == nil || !slices.Contains(f.Spec.Enforcers, r.class) || (!deleted && !LetGo(f)) {
		return nil
	}
	defer r.locks.lock(f.Spec.MachineRef.UID)()
	others, err := r.siblings(ctx, f)
	if err != nil {
		return err
	}
	for i := range others {
		if r.standing(&others[i]) {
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
	if others, err = r.siblings(ctx, f); err != nil {
		return err
	}
	for i := range others {
		if r.standing(&others[i]) {
			if _, err := r.fence(ctx, &others[i]); err != nil {
				return fmt.Errorf("fencing again the fence %s after an unfence: %w", others[i].Name, err)
			}
		}
	}
	return nil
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
		For(&runtimev1alpha1.Fence{}, builder.WithPredicates(predicate.Funcs{DeleteFunc: func(e event.DeleteEvent) bool {
			// The deleted Fence's spec, which its reconcile unfences.
			if f, ok := e.Object.(*runtimev1alpha1.Fence); ok && slices.Contains(f.Spec.Enforcers, r.class) {
				r.gone.Store(client.ObjectKeyFromObject(f), f.DeepCopy())
			}
			return true
		}})).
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
