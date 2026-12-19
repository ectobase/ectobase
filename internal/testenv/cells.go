// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

// CreatePlaceablePool creates the MachinePool name with labels, a
// ComputeCell "cell-<name>" designated to it, both bound in both
// directions, and the cell's conditions written as a central admin
// (Registered, Connected, HealthReported, SchedulingReady True): a pool
// central's scheduler places on, for suites that run no CellReconciler
// and no broker. It returns the pool.
func CreatePlaceablePool(ctx context.Context, c client.Client, name string, labels map[string]string) *computev1alpha1.MachinePool {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-" + name}, Spec: computev1alpha1.ComputeCellSpec{Pool: name}}
	gomega.Expect(c.Create(ctx, cell)).To(gomega.Succeed())
	pool := &computev1alpha1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec:       computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: cell.Name, UID: cell.UID}},
	}
	gomega.Expect(c.Create(ctx, pool)).To(gomega.Succeed())
	now := metav1.Now()
	for _, t := range PlaceableConditions {
		meta.SetStatusCondition(&cell.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: now})
	}
	gomega.Expect(c.Status().Update(ctx, cell)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(ctx context.Context) {
		_ = c.Delete(ctx, pool)
		_ = c.Delete(ctx, cell) // no finalizer: no CellReconciler runs
	})
	return pool
}

// PlaceableConditions are the cell conditions placement requires
// (cell.PlaceableConditions).
var PlaceableConditions = cell.PlaceableConditions

// DeletePool deletes pool as a spec's cleanup: central refuses the deletion
// of a pool an instance or grant is still assigned to (PoolReferences), and
// envtest runs no namespace controller to delete a spec's instances, so a
// refused pool stays (every spec names its pools uniquely).
func DeletePool(ctx context.Context, c client.Client, pool *computev1alpha1.MachinePool) error {
	if err := c.Delete(ctx, pool); err != nil && !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// CreateCellNamespaces creates the cells' namespaces and the cells' shared
// ClusterRole (empty: the rules are central's, plan A D-A3) that the
// CellReconciler binds each principal to.
func CreateCellNamespaces(ctx context.Context, c client.Client, clusterRole string) {
	for _, ns := range []string{computev1alpha1.CellNamespace, computev1alpha1.CellAgentNamespace} {
		gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))).To(gomega.Succeed())
	}
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: clusterRole}}))).To(gomega.Succeed())
}

// CreateCell creates the ComputeCell name designated to pool, and the
// MachinePool pool (with labels) bound back to it, as an operator does: no
// condition is written. With a CellReconciler running, the cell is not
// deleted at the end of the spec (its finalizer waits for retirement);
// the pool is.
func CreateCell(ctx context.Context, c client.Client, name, pool string, labels map[string]string) (*computev1alpha1.ComputeCell, *computev1alpha1.MachinePool) {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.ComputeCellSpec{Pool: pool}}
	gomega.Expect(c.Create(ctx, cell)).To(gomega.Succeed())
	mp := &computev1alpha1.MachinePool{
		ObjectMeta: metav1.ObjectMeta{Name: pool, Labels: labels},
		Spec:       computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: cell.Name, UID: cell.UID}},
	}
	gomega.Expect(c.Create(ctx, mp)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(ctx context.Context) {
		_ = c.Delete(ctx, mp)
	})
	return cell, mp
}

// RegisterCell records cell's registration as its broker does: identity
// as its CellIdentity UID, and the UID of its principal ServiceAccount,
// once the CellReconciler created it.
func RegisterCell(ctx context.Context, c client.Client, cell *computev1alpha1.ComputeCell, identity string) {
	sa := &corev1.ServiceAccount{}
	gomega.Eventually(func() error {
		return c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: cell.Name}, sa)
	}).Should(gomega.Succeed())
	gomega.Eventually(func() error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cell), cell); err != nil {
			return err
		}
		cell.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: types.UID(identity), PrincipalUID: sa.UID, RegisteredAt: metav1.Now()}
		return c.Status().Update(ctx, cell)
	}).Should(gomega.Succeed())
}

// RenewCellLease renews cell's heartbeat Lease as holder, for seconds, with
// renewTime at (the renewer's clock), creating it if the CellReconciler
// has not yet.
func RenewCellLease(ctx context.Context, c client.Client, cell, holder string, seconds int32, at time.Time) {
	gomega.Expect(renewCellLease(ctx, c, cell, holder, seconds, at)).To(gomega.Succeed())
}

func renewCellLease(ctx context.Context, c client.Client, cell, holder string, seconds int32, at time.Time) error {
	lease := coordinationv1ac.Lease(computev1alpha1.CellLeaseName(cell), computev1alpha1.CellNamespace).WithSpec(coordinationv1ac.LeaseSpec().
		WithHolderIdentity(holder).WithLeaseDurationSeconds(seconds).WithRenewTime(metav1.NewMicroTime(at)))
	return c.Apply(ctx, lease, client.FieldOwner("test-cell"), client.ForceOwnership)
}

// StartCellHeartbeat renews cell's heartbeat Lease as holder, for seconds,
// every quarter of that, until stop is called (or the spec ends).
func StartCellHeartbeat(ctx context.Context, c client.Client, cell, holder string, seconds int32) (stop func()) {
	hctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer ginkgo.GinkgoRecover()
		defer close(done)
		for hctx.Err() == nil {
			if err := renewCellLease(hctx, c, cell, holder, seconds, time.Now()); err != nil && hctx.Err() == nil {
				ginkgo.Fail("renewing the heartbeat Lease: " + err.Error())
			}
			select {
			case <-hctx.Done():
			case <-time.After(time.Duration(seconds) * time.Second / 4):
			}
		}
	}()
	stopped := false
	stop = func() {
		if !stopped {
			stopped = true
			cancel()
			<-done
		}
	}
	ginkgo.DeferCleanup(stop)
	return stop
}

// DeleteCell retires the ComputeCell name as an operator does (Active →
// Cordoned → Draining → Retired), deletes it and waits until the
// CellReconciler released it: its pool must be empty or gone. A spec that
// recreates a cell of the same name calls it first.
func DeleteCell(ctx context.Context, c client.Client, name string) {
	for _, l := range []computev1alpha1.CellLifecycle{computev1alpha1.CellCordoned, computev1alpha1.CellDraining, computev1alpha1.CellRetired} {
		gomega.Eventually(func(g gomega.Gomega) {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: name}, cc)).To(gomega.Succeed())
			if cc.Spec.Lifecycle == l {
				return
			}
			cc.Spec.Lifecycle = l
			g.Expect(c.Update(ctx, cc)).To(gomega.Succeed())
		}).Should(gomega.Succeed())
	}
	gomega.Expect(client.IgnoreNotFound(c.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(gomega.Succeed())
	gomega.Eventually(func() bool {
		return apierrors.IsNotFound(c.Get(ctx, client.ObjectKey{Name: name}, &computev1alpha1.ComputeCell{}))
	}).Should(gomega.BeTrue(), "the CellReconciler releases a Retired, empty cell")
}
