// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/managedfields"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/testenv"
)

// TestGrantOnOtherPoolIsReported: a committed instance whose grant names
// another pool is reported, and the grant is not moved. Since grant pools
// are set once and assigned only to their instance's committed pool
// (GrantAssignment), this state predates 2c and cannot be produced through
// the API: the fake client runs no validation or admission.
func TestGrantOnOtherPoolIsReported(t *testing.T) {
	ctx := context.Background()
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "i1"},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
			PoolRef:    &runtimev1alpha1.LocalObjectReference{Name: "a"},
		},
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", UID: "g1"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web", InstanceUID: "i1", Interface: "eth0", Epoch: 1,
			Mode: runtimev1alpha1.GrantModeActive, PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "b"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained},
	}
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(inst, na).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(na), na); err != nil {
		t.Fatal(err)
	}
	if na.Spec.PoolRef == nil || na.Spec.PoolRef.Name != "b" {
		t.Fatalf("the grant moved to %v", na.Spec.PoolRef)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != scheduler.ReasonGrantOnOtherPool {
		t.Fatalf("Scheduled = %+v, want False/%s", cond, scheduler.ReasonGrantOnOtherPool)
	}
}

// TestGrantOnAPoolRefusesAFreshPlacement: an uncommitted instance whose
// grant already names a pool (pre-2c data, as above) is not placed: the
// grant could not follow any pool chosen now but its own.
func TestGrantOnAPoolRefusesAFreshPlacement(t *testing.T) {
	ctx := context.Background()
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "i1"},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
		},
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", UID: "g1"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web", InstanceUID: "i1", Interface: "eth0", Epoch: 1,
			Mode: runtimev1alpha1.GrantModeActive, PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "b"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained},
	}
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(inst, na).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.PoolRef != nil {
		t.Fatalf("placed on %s", inst.Spec.PoolRef.Name)
	}
	cond := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != scheduler.ReasonGrantOnOtherPool {
		t.Fatalf("Scheduled = %+v, want False/%s", cond, scheduler.ReasonGrantOnOtherPool)
	}
}
