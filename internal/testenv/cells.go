// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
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

// PlaceableConditions are the cell conditions placement requires (plan A
// D-A14; plan C adds Authorized).
var PlaceableConditions = []string{
	computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected,
	computev1alpha1.ConditionHealthReported, computev1alpha1.ConditionSchedulingReady,
}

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
