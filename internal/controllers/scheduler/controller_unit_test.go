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

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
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
// grant could not follow any pool chosen now but its own. A feasible
// placeable pool exists (TestFeasiblePoolPlacesAFreshInstance).
func TestGrantOnAPoolRefusesAFreshPlacement(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasiblePool(), inst, na)...).WithStatusSubresource(inst, na).Build()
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

// feasiblePool is pool "a", placeable and with room for class "small" and
// the evpn network profile, with its cell: the place a fresh placement of
// TestGrantOnAPoolRefusesAFreshPlacement's instance would go to.
func feasiblePool() []client.Object {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"},
		Spec: computev1alpha1.ComputeCellSpec{Pool: "a", Lifecycle: computev1alpha1.CellActive}}
	for _, t := range cell.PlaceableConditions {
		meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	pool := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: "a"},
		Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}},
		Status: computev1alpha1.MachinePoolStatus{
			Classes: []computev1alpha1.MachinePoolClassStatus{{Name: "small", Allocatable: 10}},
			NetworkProfiles: []computev1alpha1.MachinePoolNetworkProfile{{Plugins: []computev1alpha1.MachinePoolNetworkPlugin{
				{Name: "evpn", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}}}},
		}}
	return []client.Object{cc, pool}
}

// The control of TestGrantOnAPoolRefusesAFreshPlacement: the same instance,
// its grant naming no pool, is placed on the feasible pool; so "not placed"
// there is the grant's doing.
func TestFeasiblePoolPlacesAFreshInstance(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	na.Spec.PoolRef = nil
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasiblePool(), inst, na)...).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.PoolRef == nil || inst.Spec.PoolRef.Name != "a" {
		t.Fatalf("not placed on the feasible pool: %+v, %+v", inst.Spec.PoolRef, inst.Status.Conditions)
	}
}

// freshInstance is an uncommitted instance and its network grant on pool b.
func freshInstance() (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.NetworkAttachment) {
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
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web", InstanceUID: "i1", Interface: "eth0", Epoch: 1, Plugin: "evpn",
			Mode: runtimev1alpha1.GrantModeActive, PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "b"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained},
	}
	return inst, na
}

// A grant of another incarnation (its instanceUID) is not the instance's:
// placement waits for the instance's own.
func TestGrantOfAnotherIncarnationIsNotPresent(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	na.Spec.PoolRef = nil
	na.Spec.InstanceUID = "i0"
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasiblePool(), inst, na)...).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.PoolRef != nil {
		t.Fatalf("placed with another incarnation's grant: %s", inst.Spec.PoolRef.Name)
	}
}

func TestPlaceabilityChanged(t *testing.T) {
	base := func() *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{Spec: computev1alpha1.ComputeCellSpec{Pool: "a", Lifecycle: computev1alpha1.CellActive}}
		c.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue}}
		return c
	}
	for _, tc := range []struct {
		name string
		mut  func(*computev1alpha1.ComputeCell)
		want bool
	}{
		{"a health report", func(c *computev1alpha1.ComputeCell) { c.Status.Health = &computev1alpha1.CellHealth{Sequence: 9} }, false},
		{"an unrelated condition", func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionExecutionHealthy, Status: metav1.ConditionTrue})
		}, false},
		{"a placeable condition", func(c *computev1alpha1.ComputeCell) { c.Status.Conditions[0].Status = metav1.ConditionFalse }, true},
		{"the lifecycle", func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellCordoned }, true},
		{"revoked", func(c *computev1alpha1.ComputeCell) { c.Spec.Revoked = true }, true},
		{"deleted", func(c *computev1alpha1.ComputeCell) { now := metav1.Now(); c.DeletionTimestamp = &now }, true},
	} {
		cur := base()
		tc.mut(cur)
		if got := scheduler.PlaceabilityChanged(base(), cur); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
