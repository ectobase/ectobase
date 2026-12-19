// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// TestClassifyMachines: a machine is explained by an entry of the current
// incarnation's record with its Machine and epoch; any other is foreign:
// no record, a record of another incarnation, or no such entry.
func TestClassifyMachines(t *testing.T) {
	m := func(id, machine string, epoch int64) *machinev1alpha1.Machine {
		return &machinev1alpha1.Machine{Ref: &machinev1alpha1.MachineRef{Id: id, MachineId: machine, Epoch: epoch}}
	}
	machines := []*machinev1alpha1.Machine{m("a", "ma", 1), m("b", "mb", 2), m("c", "mc", 1)}
	rec := &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: "u1", Entries: []runtimev1alpha1.AllocationEntry{
		{MachineUID: "ma", Epoch: 1}, {MachineUID: "mb", Epoch: 1},
	}}}
	explained, foreign := classifyMachines(machines, rec, "u1")
	if explained != 1 || len(foreign) != 2 || foreign[0].ID != "b" || foreign[0].Reason != "NoEntry" || foreign[1].ID != "c" {
		t.Errorf("current record: %d explained, foreign %+v", explained, foreign)
	}
	if explained, foreign := classifyMachines(machines, rec, "u2"); explained != 0 || len(foreign) != 3 || foreign[0].Reason != "OtherIncarnation" {
		t.Errorf("another incarnation's record: %d explained, foreign %+v", explained, foreign)
	}
	if explained, foreign := classifyMachines(machines, nil, "u1"); explained != 0 || len(foreign) != 3 || foreign[0].Reason != "NoEntry" {
		t.Errorf("no record: %d explained, foreign %+v", explained, foreign)
	}
}
