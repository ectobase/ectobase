// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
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

// TestForeignAttachments: an open attachment of no explained copy is
// foreign; one of an explained copy is not.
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
	got := foreignAttachments(j.OpenAttachments(), explained, func(string) (copyKey, bool) { return copyKey{}, false })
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
		{InstanceUID: "copy-t", MachineUID: "m-t", Epoch: 2},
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
