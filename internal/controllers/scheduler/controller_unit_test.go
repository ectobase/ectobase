// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/managedfields"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/testenv"
)

// TestGrantOnOtherCellIsReported: a committed instance whose grant names
// another cell is reported, and the grant is not moved. Since grant cells
// are set once and assigned only to their instance's committed cell
// (GrantAssignment), this state cannot be produced through the API: the
// fake client runs no validation or admission.
func TestGrantOnOtherCellIsReported(t *testing.T) {
	ctx := context.Background()
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "i1"},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
			CellRef:    &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"},
		},
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", UID: "g1"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web", InstanceUID: "i1", Interface: "eth0", Epoch: 1,
			Mode: runtimev1alpha1.GrantModeActive, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}},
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
	if na.Spec.CellRef == nil || na.Spec.CellRef.Name != "cell-b" {
		t.Fatalf("the grant moved to %v", na.Spec.CellRef)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != scheduler.ReasonGrantOnOtherCell {
		t.Fatalf("Scheduled = %+v, want False/%s", cond, scheduler.ReasonGrantOnOtherCell)
	}
}

// TestGrantOnACellRefusesAFreshPlacement: an uncommitted instance whose
// grant already names a cell (as above) is not placed: the grant could not
// follow any cell chosen now but its own. A feasible placeable cell exists
// (TestFeasibleCellPlacesAFreshInstance).
func TestGrantOnACellRefusesAFreshPlacement(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasibleCell(), inst, na)...).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.CellRef != nil {
		t.Fatalf("placed on %s", inst.Spec.CellRef.Name)
	}
	cond := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != scheduler.ReasonGrantOnOtherCell {
		t.Fatalf("Scheduled = %+v, want False/%s", cond, scheduler.ReasonGrantOnOtherCell)
	}
}

// feasibleCell is cell "cell-a", placeable and with room for class "small"
// and the evpn network profile: the place a fresh placement of
// TestGrantOnACellRefusesAFreshPlacement's instance would go to.
func feasibleCell() []client.Object {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"},
		Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive},
		Status: computev1alpha1.ComputeCellStatus{
			Classes: []computev1alpha1.CellClassStatus{{Name: "small", Allocatable: 10}},
			NetworkProfiles: []computev1alpha1.CellNetworkProfile{{Plugins: []computev1alpha1.CellNetworkPlugin{
				{Name: "evpn", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"}}}}},
		}}
	for _, t := range cell.PlaceableConditions {
		meta.SetStatusCondition(&cc.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	return []client.Object{cc}
}

// The control of TestGrantOnACellRefusesAFreshPlacement: the same instance,
// its grant naming no cell, is placed on the feasible cell; so "not placed"
// there is the grant's doing.
func TestFeasibleCellPlacesAFreshInstance(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	na.Spec.CellRef = nil
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasibleCell(), inst, na)...).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.CellRef == nil || *inst.Spec.CellRef != (runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}) {
		t.Fatalf("not placed on the feasible cell, by name and UID: %+v, %+v", inst.Spec.CellRef, inst.Status.Conditions)
	}
}

// freshInstance is an uncommitted instance and its network grant on cell b.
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
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web", InstanceUID: "i1", Interface: "eth0", Epoch: 1, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
			Mode: runtimev1alpha1.GrantModeActive, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained},
	}
	return inst, na
}

// A grant of another incarnation (its instanceUID) is not the instance's:
// placement waits for the instance's own.
func TestGrantOfAnotherIncarnationIsNotPresent(t *testing.T) {
	ctx := context.Background()
	inst, na := freshInstance()
	na.Spec.CellRef = nil
	na.Spec.InstanceUID = "i0"
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).
		WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasibleCell(), inst, na)...).WithStatusSubresource(inst, na).Build()
	r := &scheduler.Reconciler{Client: c}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if inst.Spec.CellRef != nil {
		t.Fatalf("placed with another incarnation's grant: %s", inst.Spec.CellRef.Name)
	}
}

func TestPlacementChanged(t *testing.T) {
	base := func() *computev1alpha1.ComputeCell {
		c := &computev1alpha1.ComputeCell{Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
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
		{"a label", func(c *computev1alpha1.ComputeCell) { c.Labels = map[string]string{"zone": "a"} }, true},
		{"the capacity", func(c *computev1alpha1.ComputeCell) {
			c.Status.Classes = []computev1alpha1.CellClassStatus{{Name: "small", Allocatable: 1}}
		}, true},
		{"the network profiles", func(c *computev1alpha1.ComputeCell) {
			c.Status.NetworkProfiles = []computev1alpha1.CellNetworkProfile{{Plugins: []computev1alpha1.CellNetworkPlugin{{Name: "evpn"}}}}
		}, true},
		{"Lost", func(c *computev1alpha1.ComputeCell) {
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue})
		}, true},
	} {
		cur := base()
		tc.mut(cur)
		if got := scheduler.PlacementChanged(base(), cur); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestEndingDelegationIsNotPlaced: an assignment gets no cell once its
// delegation is Revoking, and a placement decided on a read from before that
// write is refused.
func TestEndingDelegationIsNotPlaced(t *testing.T) {
	ctx := context.Background()
	assignment := func(phase runtimev1alpha1.DelegationPhase) (client.Client, *runtimev1alpha1.MachineInstance) {
		inst, na := freshInstance()
		na.Spec.CellRef = nil
		inst.Spec.Role = runtimev1alpha1.RoleAssignment
		inst.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: phase}
		return fake.NewClientBuilder().WithScheme(testenv.Scheme()).
			WithTypeConverters(managedfields.NewDeducedTypeConverter()).
			WithObjects(append(feasibleCell(), inst, na)...).WithStatusSubresource(inst, na).Build(), inst
	}
	for phase, placed := range map[runtimev1alpha1.DelegationPhase]bool{
		runtimev1alpha1.DelegationPhasePreparing: true,
		runtimev1alpha1.DelegationPhaseActive:    true,
		runtimev1alpha1.DelegationPhaseRevoking:  false,
		runtimev1alpha1.DelegationPhaseRevoked:   false,
	} {
		c, inst := assignment(phase)
		r := &scheduler.Reconciler{Client: c}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			t.Fatal(err)
		}
		if got := inst.Spec.CellRef != nil; got != placed {
			t.Errorf("%s: placed %v, want %v (%+v)", phase, got, placed, inst.Status.Conditions)
		}
	}

	// Revoking is written after the scheduler's read, before its commit.
	c, inst := assignment(runtimev1alpha1.DelegationPhaseActive)
	revoked := false
	r := &scheduler.Reconciler{Client: interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Apply: func(ctx context.Context, w client.WithWatch, obj kruntime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if !revoked {
				revoked = true
				live := &runtimev1alpha1.MachineInstance{}
				if err := w.Get(ctx, client.ObjectKeyFromObject(inst), live); err != nil {
					return err
				}
				live.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
				if err := w.Status().Update(ctx, live); err != nil {
					return err
				}
			}
			return w.Apply(ctx, obj, opts...)
		},
	})}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
		t.Fatal(err)
	}
	if !revoked || inst.Spec.CellRef != nil {
		t.Fatalf("placed after Revoking: %+v", inst.Spec.CellRef)
	}
}
