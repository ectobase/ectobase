// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestRegistered(t *testing.T) {
	cc := func() *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a"}}
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1", RegisteredAt: metav1.Now()}
		return c
	}
	mp := func(name, uid string) *computev1alpha1.MachinePool {
		return &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}, Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: name, UID: types.UID(uid)}}}
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{UID: "p1"}}
	for _, tc := range []struct {
		name   string
		cell   *computev1alpha1.ComputeCell
		pool   *computev1alpha1.MachinePool
		sa     *corev1.ServiceAccount
		status metav1.ConditionStatus
		reason string
	}{
		{"agree", cc(), mp("cell-a", "c1"), sa, metav1.ConditionTrue, computev1alpha1.ReasonRegistered},
		{"no pool", cc(), nil, sa, metav1.ConditionFalse, computev1alpha1.ReasonPoolMismatch},
		{"pool without cellRef", cc(), &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a"}}, sa, metav1.ConditionFalse, computev1alpha1.ReasonPoolMismatch},
		{"pool names another cell", cc(), mp("cell-b", "c1"), sa, metav1.ConditionFalse, computev1alpha1.ReasonPoolMismatch},
		{"pool names an old incarnation", cc(), mp("cell-a", "c0"), sa, metav1.ConditionFalse, computev1alpha1.ReasonPoolMismatch},
		{"not registered", func() *computev1alpha1.ComputeCell { c := cc(); c.Status.Registration = nil; return c }(), mp("cell-a", "c1"), sa, metav1.ConditionFalse, computev1alpha1.ReasonNotRegistered},
		{"service account recreated", cc(), mp("cell-a", "c1"), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{UID: "p2"}}, metav1.ConditionFalse, computev1alpha1.ReasonPrincipalMismatch},
		{"service account gone", cc(), mp("cell-a", "c1"), nil, metav1.ConditionFalse, computev1alpha1.ReasonPrincipalMismatch},
		{"revoked", func() *computev1alpha1.ComputeCell { c := cc(); c.Spec.Revoked = true; return c }(), mp("cell-a", "c1"), sa, metav1.ConditionFalse, computev1alpha1.ReasonRevoked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cell.Registered(tc.cell, tc.pool, tc.sa)
			if got.Type != computev1alpha1.ConditionRegistered || got.Status != tc.status || got.Reason != tc.reason || got.Message == "" {
				t.Fatalf("got %s %s/%s: %s", got.Type, got.Status, got.Reason, got.Message)
			}
		})
	}
	if !cell.BindingAgrees(cc(), mp("cell-a", "c1")) || cell.BindingAgrees(cc(), mp("cell-a", "c0")) || cell.BindingAgrees(cc(), nil) || cell.BindingAgrees(nil, mp("cell-a", "c1")) {
		t.Error("BindingAgrees")
	}
}
