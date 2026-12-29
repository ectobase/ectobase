// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// copyOf is an execution whose UID, and so its ERI id, is id, of Machine machine at
// epoch, bound to host incarnation hostUID.
func copyOf(id, machine string, epoch int64, hostUID types.UID) runtimev1alpha1.MachineInstance {
	return runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: id, UID: types.UID(id)},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{UID: types.UID(machine)}, Epoch: epoch,
			Role: runtimev1alpha1.RoleExecution, AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: machine, UID: "a-uid"},
			HostRef: &runtimev1alpha1.HostReference{Name: "h", UID: hostUID, Generation: testGeneration}},
	}
}

// TestClassifyMachines: a machine is explained iff it maps, by the ERI id
// and epoch the computelet sets, to a copy bound to the current
// incarnation whose entry in that incarnation's record names its Machine
// and epoch (design §4.19, "Inventory pass"); any other is foreign, with
// its reason.
func TestClassifyMachines(t *testing.T) {
	m := func(id, machine string, epoch int64) *machinev1alpha1.Machine {
		return &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: machine, Epoch: epoch}}
	}
	entry := func(id, machine string, epoch int64) runtimev1alpha1.AllocationEntry {
		return runtimev1alpha1.AllocationEntry{InstanceUID: types.UID(id), MachineUID: types.UID(machine), Epoch: epoch}
	}
	rec := &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u1", Entries: []runtimev1alpha1.AllocationEntry{
		entry("ok", "m-ok", 1), entry("mis", "m-other", 1),
	}}}
	copies := []runtimev1alpha1.MachineInstance{
		copyOf("ok", "m-ok", 1, "u1"), copyOf("noentry", "m-noentry", 1, "u1"), copyOf("old", "m-old", 1, "u0"), copyOf("mis", "m-mis", 1, "u1"),
	}
	for _, tc := range []struct {
		name    string
		machine *machinev1alpha1.Machine
		rec     *runtimev1alpha1.HostAllocation
		reason  string // "" explained
	}{
		{"its copy is bound here, and its entry names it", m("ok", "m-ok", 1), rec, ""},
		{"no copy", m("stray", "m-stray", 1), rec, ReasonForeignNoCopy},
		{"its copy is bound to another incarnation", m("old", "m-old", 1), rec, ReasonForeignOtherIncarnation},
		{"its copy has no entry", m("noentry", "m-noentry", 1), rec, ReasonForeignNoEntry},
		{"its entry names another Machine", m("mis", "m-mis", 1), rec, ReasonForeignMismatch},
		{"another epoch than its copy's", m("ok", "m-ok", 2), rec, ReasonForeignMismatch},
		{"the record is another incarnation's", m("ok", "m-ok", 1), &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u0",
			Entries: rec.Spec.Entries}}, ReasonForeignOtherIncarnation},
		{"no record", m("ok", "m-ok", 1), nil, ReasonForeignNoEntry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			explained, foreign, _ := classifyMachines([]*machinev1alpha1.Machine{tc.machine}, tc.rec, "u1", copies)
			switch {
			case tc.reason == "" && (explained != 1 || len(foreign) != 0):
				t.Fatalf("explained %d, foreign %+v", explained, foreign)
			case tc.reason != "" && (explained != 0 || len(foreign) != 1 || foreign[0].Reason != tc.reason):
				t.Fatalf("explained %d, foreign %+v, want %s", explained, foreign, tc.reason)
			}
		})
	}
}

type nicInventory struct {
	*harness
	conn  *sessionConn
	inst  *runtimev1alpha1.MachineInstance
	grant *runtimev1alpha1.NetworkAttachment
	entry runtimev1alpha1.AllocationEntry
}

// inventoryNIC sets up a bound copy with a slot for its grant. The
// provider still has to authorize the disk.
func inventoryNIC(t *testing.T, opts ...func(*runtimev1alpha1.NetworkAttachment)) *nicInventory {
	t.Helper()
	inst := gatedInstance(withVolumes("root"))
	na := boundGrant(ownedGrant, withFinalizer)
	na.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: testHostUID}
	for _, o := range opts {
		o(na)
	}
	h := newHarness(t, inst, na, volumeGrant("root", connected, unauthorized))
	h.r.journal.SetHostUID(testHostUID)
	f := &nicInventory{
		harness: h, conn: h.withSession(t).Conn(h.machineConn, "").(*sessionConn), inst: inst, grant: na,
		entry: runtimev1alpha1.AllocationEntry{
			Instance:    runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
			InstanceUID: inst.UID, MachineUID: inst.Spec.MachineRef.UID, Epoch: inst.Spec.Epoch,
			State: runtimev1alpha1.AllocationBound, Resources: inst.Spec.Class.Resources,
			Interfaces: []runtimev1alpha1.AllocationInterface{{Name: "eth0", Plugin: "evpn", Attachment: na.Name}},
		},
	}
	h.allocation = func(rec *runtimev1alpha1.HostAllocation) {
		rec.Spec.Entries = []runtimev1alpha1.AllocationEntry{f.entry}
	}
	return f
}

func (f *nicInventory) report(t *testing.T) *runtimeac.HostInventoryApplyConfiguration {
	t.Helper()
	return f.reported(t, f.conn, f.inst, f.grant)
}

// TestInventoryBeforeCreate: the host has spent the copy's NIC slot, but
// cannot create its VM until the provider authorizes the disk.
func TestInventoryBeforeCreate(t *testing.T) {
	h := inventoryNIC(t)
	h.reconcileOK(t)
	h.expectNoStage(t)
	if open := h.r.journal.OpenAttachments(); len(open) != 1 || open[0].Key.Kind != AttachmentNetwork {
		t.Fatalf("open attachments %+v, want the NIC", open)
	}
	inv := h.report(t)
	if *inv.Machines != 0 || *inv.Explained != 0 || len(inv.ForeignAttachments) != 0 {
		t.Fatalf("%d machines, %d explained, %d foreign attachments, want none before CreateMachine",
			*inv.Machines, *inv.Explained, len(inv.ForeignAttachments))
	}
	h.entry.State = runtimev1alpha1.AllocationReserved
	if got := h.report(t).ForeignAttachments; len(got) != 0 {
		t.Fatalf("the copy is bound while its entry still says Reserved, foreign %+v", got)
	}
	h.changeGrant(t, "root", authorizedFor(1, testHost, testHostUID))
	h.reconcileOK(t)
	if got := h.calls.count(createMachine); got != 1 {
		t.Fatalf("%d CreateMachine calls after authorization, want one", got)
	}
}

// TestInventoryBeforeAnotherStart: an interface that was added while the VM ran has epochs
// of its own. The VM's slot for it counts all the same while the VM is not there.
func TestInventoryBeforeAnotherStart(t *testing.T) {
	h := inventoryNIC(t, func(na *runtimev1alpha1.NetworkAttachment) { na.Spec.Epoch = 1006 })
	h.reconcileOK(t)
	h.expectNoStage(t)
	if open := h.r.journal.OpenAttachments(); len(open) != 1 || open[0].Key.Epoch != 1006 {
		t.Fatalf("open attachments %+v, want the NIC at epoch 1006", open)
	}
	if got := h.report(t).ForeignAttachments; len(got) != 0 {
		t.Fatalf("foreign %+v, want none before CreateMachine", got)
	}
}

// TestInventoryWithAForeignVM: a listed VM with another ERI id
// is still foreign, even if a copy of the same Machine has a slot.
func TestInventoryWithAForeignVM(t *testing.T) {
	h := inventoryNIC(t)
	h.reconcileOK(t)
	h.expectNoStage(t)
	req, err := CreateMachineRequest(h.inst, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Ref.Id = "stray"
	if _, err := h.machineC.CreateMachine(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	inv := h.report(t)
	if len(inv.ForeignMachines) != 1 || *inv.ForeignMachines[0].Reason != ReasonForeignNoCopy || len(inv.ForeignAttachments) != 1 {
		t.Fatalf("%d foreign machines, %d foreign attachments, want the stray and its NIC", len(inv.ForeignMachines), len(inv.ForeignAttachments))
	}
}

// TestInventoryChargesTheOldNIC: two open keys look the same in the
// inventory, but only the one named by the held grant has a slot.
func TestInventoryChargesTheOldNIC(t *testing.T) {
	h := inventoryNIC(t)
	for _, id := range []string{"old", h.grant.BackendAttachmentID()} {
		key := JournalKey{Kind: AttachmentNetwork, MachineUID: "m-web", Epoch: 1, Name: "eth0", Plugin: "evpn", Attachment: id}
		n, err := h.r.journal.Begin(JournalAttach, key)
		if err != nil {
			t.Fatal(err)
		}
		if err := h.r.journal.End(n, JournalUncertain, ""); err != nil {
			t.Fatal(err)
		}
		if got := h.report(t).ForeignAttachments; len(got) != 1 || *got[0].Target != "m-web/eth0" {
			t.Fatalf("after %s, foreign %+v, want only the old NIC", id, got)
		}
	}
	if got := h.report(t).UnresolvedOperations; len(got) != 2 {
		t.Fatalf("unresolved %+v, both calls are still uncertain", got)
	}
}

// TestInventoryNeedsAHeldNIC: a journal key alone does not say whether
// this host still holds the device for the copy that has the slot.
func TestInventoryNeedsAHeldNIC(t *testing.T) {
	for name, change := range map[string]func(*nicInventory){
		"released":              func(f *nicInventory) { f.grant.Finalizers = nil },
		"another host":          func(f *nicInventory) { f.grant.Labels[runtimev1alpha1.LabelHost] = "host-b" },
		"older incarnation":     func(f *nicInventory) { f.grant.Annotations[runtimev1alpha1.AnnotationHostUID] = "old" },
		"another copy":          func(f *nicInventory) { f.grant.OwnerReferences[0].UID = "other" },
		"no controller":         func(f *nicInventory) { f.grant.OwnerReferences[0].Controller = nil },
		"another interface":     func(f *nicInventory) { f.grant.Spec.Interface = "eth1" },
		"unbound":               func(f *nicInventory) { f.inst.Spec.HostRef = nil },
		"place only":            func(f *nicInventory) { f.inst.Spec.Reservation = &runtimev1alpha1.InstanceReservation{} },
		"previous host":         func(f *nicInventory) { f.inst.Spec.HostRef.UID = "previous" },
		"different machine":     func(f *nicInventory) { f.inst.Spec.MachineRef.UID = "m-other" },
		"missing slot":          func(f *nicInventory) { f.entry.Interfaces = nil },
		"other plugin":          func(f *nicInventory) { f.entry.Interfaces[0].Plugin = "another" },
		"other grant":           func(f *nicInventory) { f.entry.Interfaces[0].Attachment = "another" },
		"other epoch":           func(f *nicInventory) { f.entry.Epoch++ },
		"other namespace":       func(f *nicInventory) { f.entry.Instance.Namespace = "other" },
		"not reserved or bound": func(f *nicInventory) { f.entry.State = "" },
		"missing grant":         func(f *nicInventory) { f.grant.Name = "gone" },
	} {
		t.Run(name, func(t *testing.T) {
			f := inventoryNIC(t)
			f.reconcileOK(t)
			f.expectNoStage(t)
			change(f)
			got := f.report(t).ForeignAttachments
			if len(got) != 1 || *got[0].Kind != AttachmentNetwork || *got[0].Target != "m-web/eth0" || *got[0].Plugin != "evpn" {
				t.Fatalf("foreign %+v, want the NIC", got)
			}
		})
	}
}

// TestForeignAttachments: without a held NIC slot, only an explained
// copy accounts for an open attachment.
func TestForeignAttachments(t *testing.T) {
	j := OpenJournal("")
	_ = j.Verify("")
	for _, id := range []string{"ok", "gone"} {
		e, _ := j.Begin(JournalAttach, JournalKey{Kind: AttachmentNetwork, Attachment: "g-" + id, MachineUID: "m-" + id, Epoch: 1, Name: "eth0", Plugin: "evpn"})
		_ = j.End(e, JournalCompleted, "")
	}
	v, _ := j.Begin(JournalStage, JournalKey{Kind: AttachmentVolume, Attachment: "va-gone", Name: "vol", Epoch: 3})
	_ = j.End(v, JournalCompleted, "")
	explained := map[copyKey]bool{{machineUID: "m-ok", epoch: 1}: true}
	got := foreignAttachments(j.OpenAttachments(), explained, func(k JournalKey) copyKey { return copyKey{k.MachineUID, k.Epoch} }, func(JournalEntry, copyKey) bool { return false })
	if len(got) != 2 || got[0].Kind != AttachmentNetwork || got[0].Plugin != "evpn" || got[1].Kind != AttachmentVolume {
		t.Fatalf("foreign %+v: gone's NIC and its volume", got)
	}
	if got[0].Session != j.Session() {
		t.Fatalf("foreign %+v: names the session that attached it", got[0])
	}
}

// TestClassifyReceivedTargets (B7.4b.16 Step 3b, [af] §4.22.3): a paused
// received migration target is explained by the same rule as any machine,
// its receive state RECEIVED_PAUSED or PROMOTING (PAUSED), never taken for
// a stopped VM; a target whose received state is LOST is explained too, and
// left for recovery. Without its entry, each is foreign.
func TestClassifyReceivedTargets(t *testing.T) {
	received := func(id string, state machinev1alpha1.MigrationReceiveState) *machinev1alpha1.Machine {
		m := &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: "m-" + id, Epoch: 2},
			State: machinev1alpha1.MachineState_MACHINE_STATE_PAUSED, Receive: &machinev1alpha1.MigrationReceive{State: state, AttemptId: "a1"}}
		if state == machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_LOST {
			m.State, m.ExecutionState = machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED, machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST
		}
		return m
	}
	copies := []runtimev1alpha1.MachineInstance{copyOf("t", "m-t", 2, "u1")}
	withEntry := &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u1", Entries: []runtimev1alpha1.AllocationEntry{
		{InstanceUID: "t", MachineUID: "m-t", Epoch: 2},
	}}}
	noEntry := &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u1"}}
	for _, state := range []machinev1alpha1.MigrationReceiveState{
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED,
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING,
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_LOST,
	} {
		t.Run(state.String(), func(t *testing.T) {
			if explained, foreign, _ := classifyMachines([]*machinev1alpha1.Machine{received("t", state)}, withEntry, "u1", copies); explained != 1 || len(foreign) != 0 {
				t.Fatalf("with its entry: explained %d, foreign %+v; want explained", explained, foreign)
			}
			explained, foreign, _ := classifyMachines([]*machinev1alpha1.Machine{received("t", state)}, noEntry, "u1", copies)
			if explained != 0 || len(foreign) != 1 || foreign[0].Reason != ReasonForeignNoEntry {
				t.Fatalf("without its entry: explained %d, foreign %+v; want foreign, %s", explained, foreign, ReasonForeignNoEntry)
			}
		})
	}
}
