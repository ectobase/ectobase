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
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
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
			Role:       runtimev1alpha1.RoleAssignment,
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
	r := &scheduler.Reconciler{Client: indexed(c)}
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
	r := &scheduler.Reconciler{Client: indexed(c)}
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
			ServingProviders: []computev1alpha1.CellServingProvider{{Kind: "NetworkPlugin", Name: "evpn"}},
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
	r := &scheduler.Reconciler{Client: indexed(c)}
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
			Role:       runtimev1alpha1.RoleAssignment,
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
	r := &scheduler.Reconciler{Client: indexed(c)}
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
		{"the providers that serve it", func(c *computev1alpha1.ComputeCell) {
			c.Status.ServingProviders = []computev1alpha1.CellServingProvider{{Kind: "VolumePool", Name: "ssd"}}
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
		r := &scheduler.Reconciler{Client: indexed(c)}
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
	r := &scheduler.Reconciler{Client: indexed(interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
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
	}))}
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

// TestAnAssignmentGoesWhereItsPlaceIsHeld: the next assignment of a Machine that moves
// goes to the cell in which it has a place, though another has more room and that cell
// has none left. A place that is lost, or not there yet, holds it nowhere.
func TestAnAssignmentGoesWhereItsPlaceIsHeld(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		change func(*runtimev1alpha1.MachineInstance)
		want   string
	}{
		"held":                        {func(*runtimev1alpha1.MachineInstance) {}, "cell-b"},
		"not there yet":               {func(h *runtimev1alpha1.MachineInstance) { h.Status.HostRef = nil }, "cell-a"},
		"of another Machine":          {func(h *runtimev1alpha1.MachineInstance) { h.Labels[runtimev1alpha1.LabelMachineUID] = "m2" }, "cell-a"},
		"an instance that ran":        {func(h *runtimev1alpha1.MachineInstance) { h.Spec.Reservation = nil }, "cell-a"},
		"held for the one after this": {func(h *runtimev1alpha1.MachineInstance) { h.Spec.Epoch = 9 }, "cell-a"},
		"its host is lost": {func(h *runtimev1alpha1.MachineInstance) {
			h.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue}}
		}, "cell-a"},
	} {
		t.Run(name, func(t *testing.T) {
			a, na := freshInstance()
			a.Labels = map[string]string{runtimev1alpha1.LabelMachineUID: "m1"}
			a.Spec.MachineRef.UID, a.Spec.Epoch, a.Spec.Role = "m1", 3, runtimev1alpha1.RoleAssignment
			a.Spec.Delegation = &runtimev1alpha1.EpochDelegation{UpToEpoch: 1003}
			na.Spec.CellRef, na.Spec.Epoch = nil, 3
			roomy := feasibleCell()[0].(*computev1alpha1.ComputeCell)
			full := roomy.DeepCopy()
			full.Name, full.UID, full.Status.Classes[0].Allocatable = "cell-b", "c2", 0
			full.Status.Classes[0].Allocated = 1
			h := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2", UID: "i-held", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m1"}},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: a.Spec.MachineRef, Epoch: 2, Role: runtimev1alpha1.RoleReservation, Class: a.Spec.Class,
					Reservation: &runtimev1alpha1.InstanceReservation{}, CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}},
				Status: runtimev1alpha1.MachineInstanceStatus{HostRef: &runtimev1alpha1.HostReference{Name: "h", UID: "u", Generation: "x"}}}
			tc.change(h)
			c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).WithTypeConverters(managedfields.NewDeducedTypeConverter()).
				WithObjects(roomy, full, a, na, h).WithStatusSubresource(a, na).Build()
			if _, err := (&scheduler.Reconciler{Client: indexed(c)}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(a), a); err != nil {
				t.Fatal(err)
			}
			if a.Spec.CellRef == nil || a.Spec.CellRef.Name != tc.want {
				t.Errorf("placed on %+v, want %s: %+v", a.Spec.CellRef, tc.want, a.Status.Conditions)
			}
		})
	}
}

// TestTheCellThatAskedIsNotAsked: the place for a Machine whose cell has none is looked for
// in the other cells only, for as long as the cell says so.
func TestTheCellThatAskedIsNotAsked(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		reason string
		placed bool
	}{"it has no place": {runtimev1alpha1.ReasonNoPlaceInCell, false}, "it says nothing": {"", true}} {
		t.Run(name, func(t *testing.T) {
			held, _ := freshInstance()
			labels := map[string]string{runtimev1alpha1.LabelMachineUID: "m1"}
			held.Labels, held.Spec.MachineRef.UID, held.Spec.Epoch = labels, "m1", 9
			held.Spec.Role, held.Spec.Reservation = runtimev1alpha1.RoleReservation, &runtimev1alpha1.InstanceReservation{}
			held.Spec.Interfaces = nil
			a := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: "i-a", Labels: labels},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: held.Spec.MachineRef, Epoch: 1, Role: runtimev1alpha1.RoleAssignment, Class: held.Spec.Class,
					CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}}}
			if tc.reason != "" {
				a.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionMigrationRequested, Status: metav1.ConditionTrue, Reason: tc.reason}}
			}
			c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).WithTypeConverters(managedfields.NewDeducedTypeConverter()).
				WithObjects(append(feasibleCell(), held, a)...).WithStatusSubresource(held).Build()
			if _, err := (&scheduler.Reconciler{Client: indexed(c)}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(held)}); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(held), held); err != nil {
				t.Fatal(err)
			}
			if (held.Spec.CellRef != nil) != tc.placed {
				t.Errorf("placed on %+v, want placed %v: %+v", held.Spec.CellRef, tc.placed, held.Status.Conditions)
			}
		})
	}
}

// A delegated Machine waits for the providers of its grants to serve the cell, and so
// does what holds a place for it.
func TestAnAssignmentNeedsItsProvidersInTheCell(t *testing.T) {
	ctx := context.Background()
	evpn := computev1alpha1.CellServingProvider{Kind: "NetworkPlugin", Name: "evpn"}
	ssd := computev1alpha1.CellServingProvider{Kind: "VolumePool", Name: "ssd"}
	for name, tc := range map[string]struct {
		role     runtimev1alpha1.Role
		reserved bool
		serving  []computev1alpha1.CellServingProvider
		placed   bool
	}{
		"delegated, nobody serves":     {runtimev1alpha1.RoleAssignment, false, nil, false},
		"delegated, only the plugin":   {runtimev1alpha1.RoleAssignment, false, []computev1alpha1.CellServingProvider{evpn}, false},
		"delegated, both":              {runtimev1alpha1.RoleAssignment, false, []computev1alpha1.CellServingProvider{evpn, ssd}, true},
		"holds a place, only the pool": {runtimev1alpha1.RoleReservation, true, []computev1alpha1.CellServingProvider{ssd}, false},
		"holds a place, both":          {runtimev1alpha1.RoleReservation, true, []computev1alpha1.CellServingProvider{evpn, ssd}, true},
	} {
		t.Run(name, func(t *testing.T) {
			inst, na := freshInstance()
			na.Spec.CellRef = nil
			pool := &runtimev1alpha1.StorageProviderReference{Name: "ssd", UID: "pool-uid"}
			va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.root", UID: "g2"},
				Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "i1", StorageProviderRef: pool},
				Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained}}
			inst.Spec.Role = tc.role
			inst.Spec.Volumes = []runtimev1alpha1.InstanceVolume{{Name: "root", AttachmentName: "web.root"}}
			objs := append(feasibleCell(), inst)
			objs[0].(*computev1alpha1.ComputeCell).Status.ServingProviders = tc.serving
			if tc.reserved {
				inst.Spec.Reservation = &runtimev1alpha1.InstanceReservation{
					Interfaces: []runtimev1alpha1.ReservedInterface{{Name: "eth0", PluginRef: na.Spec.PluginRef}},
					Volumes:    []runtimev1alpha1.ReservedVolume{{Name: "root", StorageProviderRef: pool}}}
			} else {
				objs = append(objs, na, va)
			}
			c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).WithTypeConverters(managedfields.NewDeducedTypeConverter()).
				WithObjects(objs...).WithStatusSubresource(inst, na, va).Build()
			if _, err := (&scheduler.Reconciler{Client: indexed(c)}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
				t.Fatal(err)
			}
			if placed := inst.Spec.CellRef != nil; placed != tc.placed {
				t.Errorf("placed: %v, want %v: %+v", placed, tc.placed, inst.Status.Conditions)
			}
		})
	}
}

// placedInstance is an instance with a network and a volume grant, all placed on feasibleCell
// but for the volume grant if added is set. The client counts the writes into the int.
func placedInstance(added bool) (client.WithWatch, *runtimev1alpha1.MachineInstance, *int) {
	inst, na := freshInstance()
	on, label := runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}, map[string]string{runtimev1alpha1.LabelCell: "cell-a"}
	va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.data", UID: "g2"},
		Spec:   runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "i1", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
		Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseConstrained}}
	inst.Labels, na.Labels, na.Spec.CellRef = label, label, &on
	inst.Spec.CellRef = &on
	inst.Spec.Volumes = []runtimev1alpha1.InstanceVolume{{Name: "data", AttachmentName: "web.data"}}
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionScheduled, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonScheduled, Message: "placed on cell cell-a", LastTransitionTime: metav1.Unix(1000, 0)}}
	if !added {
		va.Labels, va.Spec.CellRef = label, &on
	}
	c := fake.NewClientBuilder().WithScheme(testenv.Scheme()).WithTypeConverters(managedfields.NewDeducedTypeConverter()).
		WithObjects(append(feasibleCell(), inst, na, va)...).WithStatusSubresource(inst, na, va).Build()
	writes := new(int)
	return interceptor.NewClient(c, interceptor.Funcs{
		Apply: func(ctx context.Context, w client.WithWatch, obj kruntime.ApplyConfiguration, opts ...client.ApplyOption) error {
			*writes++
			return w.Apply(ctx, obj, opts...)
		},
		SubResourceApply: func(ctx context.Context, w client.Client, sub string, obj kruntime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			*writes++
			return w.SubResource(sub).Apply(ctx, obj, opts...)
		},
	}), inst, writes
}

// The events of a placed instance and of its grants write nothing. A grant that comes
// later is placed on the instance's cell, after a write of the instance that fails if that
// changed; the grant that has its place is left alone.
func TestAPlacementIsWrittenOnce(t *testing.T) {
	for name, tc := range map[string]struct {
		added  bool
		writes int
	}{
		"nothing new":      {false, 0},
		"a grant is added": {true, 2},
	} {
		t.Run(name, func(t *testing.T) {
			c, inst, writes := placedInstance(tc.added)
			if _, err := (&scheduler.Reconciler{Client: indexed(c)}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)}); err != nil {
				t.Fatal(err)
			}
			if *writes != tc.writes {
				t.Errorf("%d writes, want %d", *writes, tc.writes)
			}
			va := &runtimev1alpha1.VolumeAttachment{}
			if err := c.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.data"}, va); err != nil || va.Spec.CellRef == nil || *va.Spec.CellRef != *inst.Spec.CellRef {
				t.Errorf("the grant is on %v, %v, want %v", va.Spec.CellRef, err, inst.Spec.CellRef)
			}
		})
	}
}

// The cache lags: it shows a placed instance as it was before the last write.
func TestALaggingCacheOfAPlacedInstance(t *testing.T) {
	// reconcile is a pass whose cache shows before.
	reconcile := func(t *testing.T, c client.WithWatch, before *runtimev1alpha1.MachineInstance) {
		t.Helper()
		lagging := interceptor.NewClient(c, interceptor.Funcs{Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if o, ok := obj.(*runtimev1alpha1.MachineInstance); ok {
				before.DeepCopyInto(o)
				return nil
			}
			return w.Get(ctx, key, obj, opts...)
		}})
		if _, err := (&scheduler.Reconciler{Client: indexed(lagging)}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(before)}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(t *testing.T, c client.Client, inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		t.Helper()
		got := &runtimev1alpha1.MachineInstance{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(inst), got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	t.Run("a grant is not placed once the delegation ends", func(t *testing.T) {
		c, inst, writes := placedInstance(true)
		before := read(t, c, inst)
		live := before.DeepCopy()
		live.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseRevoking}
		if err := c.Status().Update(t.Context(), live); err != nil {
			t.Fatal(err)
		}
		reconcile(t, c, before)
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := c.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.data"}, va); err != nil || va.Spec.CellRef != nil || *writes == 0 {
			t.Errorf("the grant is on %v, %v, want none, by a write that was refused (%d writes)", va.Spec.CellRef, err, *writes)
		}
	})
	t.Run("the condition keeps its time", func(t *testing.T) {
		c, inst, writes := placedInstance(false)
		before := read(t, c, inst)
		live := before.DeepCopy()
		live.Annotations = map[string]string{"test/touch": "1"}
		if err := c.Update(t.Context(), live); err != nil {
			t.Fatal(err)
		}
		before.Status.Conditions = nil
		reconcile(t, c, before)
		got := meta.FindStatusCondition(read(t, c, inst).Status.Conditions, runtimev1alpha1.ConditionScheduled)
		if got == nil || !got.LastTransitionTime.Equal(&inst.Status.Conditions[0].LastTransitionTime) || *writes == 0 {
			t.Errorf("Scheduled = %+v after %d writes", got, *writes)
		}
	})
}

// indexed is c, which has no cache, for a controller that lists by an index.
func indexed(c client.Client) client.Client { return indextest.Client(c, index.MachineUID) }
