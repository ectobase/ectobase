// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestRegistered(t *testing.T) {
	cc := func() *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}}
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1", RegisteredAt: metav1.Now()}
		return c
	}
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{UID: "p1"}}
	for _, tc := range []struct {
		name   string
		cell   *computev1alpha1.ComputeCell
		sa     *corev1.ServiceAccount
		status metav1.ConditionStatus
		reason string
	}{
		{"agree", cc(), sa, metav1.ConditionTrue, computev1alpha1.ReasonRegistered},
		{"not registered", func() *computev1alpha1.ComputeCell { c := cc(); c.Status.Registration = nil; return c }(), sa, metav1.ConditionFalse, computev1alpha1.ReasonNotRegistered},
		{"service account recreated", cc(), &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{UID: "p2"}}, metav1.ConditionFalse, computev1alpha1.ReasonPrincipalMismatch},
		{"service account gone", cc(), nil, metav1.ConditionFalse, computev1alpha1.ReasonPrincipalMismatch},
		{"revoked", func() *computev1alpha1.ComputeCell { c := cc(); c.Spec.Revoked = true; return c }(), sa, metav1.ConditionFalse, computev1alpha1.ReasonRevoked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cell.Registered(tc.cell, tc.sa)
			if got.Type != computev1alpha1.ConditionRegistered || got.Status != tc.status || got.Reason != tc.reason || got.Message == "" {
				t.Fatalf("got %s %s/%s: %s", got.Type, got.Status, got.Reason, got.Message)
			}
		})
	}
}
