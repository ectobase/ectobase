// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/liveness"
)

// DefaultPoolGrace is how long a pool's Lease must stay expired before the
// pool is Lost, unless configured otherwise (--pool-grace).
const DefaultPoolGrace = 5 * time.Minute

// PoolReconciler declares a MachinePool Lost once the Lease its broker renews
// in central (pool-<name>, see runtimev1alpha1.PoolLeaseName) stayed expired
// longer than Grace (recovery spec §3). After it starts, or takes leadership,
// it declares nothing Lost until it has watched for a full Grace (Frozen), so
// a restarted central never takes its own downtime for pool loss. Only an
// operator clears Lost.
type PoolReconciler struct {
	client.Client
	// LeaseNamespace holds the pools' Leases.
	LeaseNamespace string
	// Grace is the pool grace period. Zero means DefaultPoolGrace.
	Grace time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	// watching is when this process began watching as the leader, in Unix
	// nanoseconds; 0 until then.
	watching atomic.Int64
}

// Reconcile looks at the pool named req.Name. A pool without a Lease, whose
// broker never ran, is never Lost; a Lost one is left as it is.
func (r *PoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pool := &computev1alpha1.MachinePool{}
	if err := r.Get(ctx, req.NamespacedName, pool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if meta.IsStatusConditionTrue(pool.Status.Conditions, computev1alpha1.ConditionLost) {
		return ctrl.Result{}, nil
	}
	lease := &coordinationv1.Lease{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: runtimev1alpha1.PoolLeaseName(pool.Name)}, lease); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	now := r.now()
	if wait := liveness.FrozenFor(r.since(), now, r.grace()); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}
	if !liveness.Lost(lease, now, r.grace()) {
		// A Lease lapsing makes no event: look again when it would be Lost.
		return ctrl.Result{RequeueAfter: liveness.Next(lease, now, r.grace())}, nil
	}
	return ctrl.Result{}, r.setLost(ctx, pool, lease)
}

// setLost applies the pool's Lost condition, guarded by its UID and the
// resourceVersion it was read at. A conflict is dropped: the change behind
// it enqueues the pool again.
func (r *PoolReconciler) setLost(ctx context.Context, pool *computev1alpha1.MachinePool, lease *coordinationv1.Lease) error {
	expiry, _ := hostscheduler.Expiry(lease)
	lost := metav1ac.Condition().
		WithType(computev1alpha1.ConditionLost).
		WithStatus(metav1.ConditionTrue).
		WithReason(computev1alpha1.ReasonLeaseExpired).
		WithMessage(fmt.Sprintf("the pool's Lease expired at %s and was not renewed within %s", expiry.UTC().Format(time.RFC3339), r.grace())).
		WithObservedGeneration(pool.Generation).
		WithLastTransitionTime(metav1.Now())
	obj := computeac.MachinePool(pool.Name).
		WithUID(pool.UID).
		WithResourceVersion(pool.ResourceVersion).
		WithStatus(computeac.MachinePoolStatus().WithConditions(lost))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			return nil
		}
		return fmt.Errorf("declaring pool %s lost: %w", pool.Name, err)
	}
	return nil
}

func (r *PoolReconciler) grace() time.Duration {
	if r.Grace > 0 {
		return r.Grace
	}
	return DefaultPoolGrace
}

func (r *PoolReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *PoolReconciler) since() time.Time {
	if n := r.watching.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return time.Time{}
}

// SetupWithManager registers the pool reconciler. A pool Lease maps to its
// pool. A leader-election runnable records when the watching began.
func (r *PoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		r.watching.Store(r.now().UnixNano())
		<-ctx.Done()
		return nil
	})); err != nil {
		return err
	}
	byLease := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != r.LeaseNamespace {
			return nil
		}
		pool, ok := strings.CutPrefix(obj.GetName(), runtimev1alpha1.PoolLeasePrefix)
		if !ok || pool == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: pool}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("pool-lifecycle").
		For(&computev1alpha1.MachinePool{}).
		Watches(&coordinationv1.Lease{}, byLease).
		Complete(r)
}
