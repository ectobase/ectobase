// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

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
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellpki"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/trust"
)

// CreatePlaceableCell creates the ComputeCell name with labels, and its
// conditions written as a central admin (Registered, Connected,
// HealthReported, SchedulingReady, Trusted True): a cell central's scheduler places
// on once it reports capacity, for suites that run no CellReconciler and
// no broker. It returns the cell.
func CreatePlaceableCell(ctx context.Context, c client.Client, name string, labels map[string]string, ranges ...string) *computev1alpha1.ComputeCell {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: computev1alpha1.ComputeCellSpec{HostRanges: ranges}}
	gomega.Expect(c.Create(ctx, cell)).To(gomega.Succeed())
	now := metav1.Now()
	for _, t := range PlaceableConditions {
		meta.SetStatusCondition(&cell.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: now})
	}
	gomega.Expect(c.Status().Update(ctx, cell)).To(gomega.Succeed())
	ginkgo.DeferCleanup(func(ctx context.Context) {
		_ = c.Delete(ctx, cell) // no finalizer: no CellReconciler runs
	})
	return cell
}

// PlaceableConditions are the cell conditions placement requires
// (cell.PlaceableConditions).
var PlaceableConditions = cell.PlaceableConditions

// CreateCellNamespaces creates the cells' namespace, their shared
// ClusterRole (empty: the rules are central's, plan A D-A3), and their right to
// read central's trust bundle, as the chart does.
func CreateCellNamespaces(ctx context.Context, c client.Client, clusterRole string) {
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: computev1alpha1.CellNamespace}}))).To(gomega.Succeed())
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: clusterRole}}))).To(gomega.Succeed())
	meta := metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &rbacv1.Role{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""},
		Resources: []string{"configmaps"}, ResourceNames: []string{trust.CentralConfigMap}, Verbs: []string{"get"}}}}))).To(gomega.Succeed())
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &rbacv1.RoleBinding{ObjectMeta: meta,
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: meta.Name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: computev1alpha1.CellsGroup}}}))).To(gomega.Succeed())
}

// CreateCell creates the ComputeCell name with labels, as an operator
// does: no condition is written. With a CellReconciler running, the cell
// is not deleted at the end of the spec (its finalizer waits for
// retirement).
// ranges are its host ranges: without them none of the addresses its hosts report
// is ever fenced, and no other cell may have them while it exists.
func CreateCell(ctx context.Context, c client.Client, name string, labels map[string]string, ranges ...string) *computev1alpha1.ComputeCell {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Spec: computev1alpha1.ComputeCellSpec{HostRanges: ranges}}
	gomega.Expect(c.Create(ctx, cell)).To(gomega.Succeed())
	return cell
}

// RegisterCell records cell's registration as its broker does: identity
// as its CellIdentity UID.
func RegisterCell(ctx context.Context, c client.Client, cell *computev1alpha1.ComputeCell, identity string) {
	gomega.Eventually(func() error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cell), cell); err != nil {
			return err
		}
		cell.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: types.UID(identity), RegisteredAt: metav1.Now()}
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
// every quarter of that, until stop is called (or the spec ends). The cell that
// it plays has a CA too, and takes those of the others: it becomes Trusted.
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
			wait := time.Duration(seconds) * time.Second / 4
			if !exchangeCAs(hctx, c, cell) {
				wait = min(wait, 200*time.Millisecond)
			}
			select {
			case <-hctx.Done():
			case <-time.After(wait):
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

// exchangeCAs does once what the broker's TrustCopy does, and reports whether the
// cell has nothing left to say. What fails is tried again at the next beat.
func exchangeCAs(ctx context.Context, c client.Client, name string) (done bool) {
	cc, bundle := &computev1alpha1.ComputeCell{}, &corev1.ConfigMap{}
	if c.Get(ctx, client.ObjectKey{Name: name}, cc) != nil {
		return false
	}
	if cc.Status.Endpoint == nil {
		ca, err := cellpki.NewCA(name, time.Hour)
		if err != nil {
			return false
		}
		cc.Status.Endpoint = &computev1alpha1.CellEndpoint{Server: "https://" + name + ".test:6443", CABundle: ca.PEM}
		_ = c.Status().Update(ctx, cc)
		return false // it is not in the bundle yet
	}
	if c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: trust.CentralConfigMap}, bundle) != nil {
		return false
	}
	b, err := trust.Parse(bundle.Data)
	if err != nil || b.Since(trust.CellOwner(name, string(cc.UID))) == 0 {
		return false
	}
	if b.Number <= cc.Status.TrustConfirmed {
		return true
	}
	cc.Status.TrustConfirmed = b.Number
	return c.Status().Update(ctx, cc) == nil
}

// DeleteCell retires the ComputeCell name as an operator does (Active →
// Cordoned → Draining → Retired), deletes it and waits until the
// CellReconciler released it: it must be empty. A spec that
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

// TestCell is the cell a suite without ComputeCells commits its instances
// and grants to: a reference by name and UID, as the scheduler commits
// one, to no stored cell (nothing checks that one exists).
func TestCell() *runtimev1alpha1.CellObjectReference {
	return &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}
}
