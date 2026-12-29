// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"testing"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// TestHoldsHost: an operation without a known outcome holds its VM alone if it can change
// nothing else, and the record counts the VM, and for an Attach the interface. Any other
// holds the host. The scheduler and the cell judge alike.
func TestHoldsHost(t *testing.T) {
	spec := HostAllocationSpec{Entries: []AllocationEntry{
		{MachineUID: "other", Epoch: 1},
		{MachineUID: "vm", Epoch: 2, Interfaces: []AllocationInterface{{Name: "eth0", Attachment: "vm.eth0", Plugin: "evpn"}}},
	}}
	for name, tc := range map[string]struct {
		op   UnresolvedOperation
		host bool
	}{
		"AttachVolume":                           {UnresolvedOperation{Op: "AttachVolume", MachineUID: "vm", Epoch: 2}, false},
		"AttachInterface":                        {UnresolvedOperation{Op: "AttachInterface", MachineUID: "vm", Epoch: 2}, false},
		"UpdatePower":                            {UnresolvedOperation{Op: "UpdatePower", MachineUID: "vm", Epoch: 2}, false},
		"Stage":                                  {UnresolvedOperation{Op: "Stage", MachineUID: "vm", Epoch: 2}, false},
		"Migrate":                                {UnresolvedOperation{Op: "Migrate", MachineUID: "vm", Epoch: 2}, false},
		"CancelMigration":                        {UnresolvedOperation{Op: "CancelMigration", MachineUID: "vm", Epoch: 2}, false},
		"Attach":                                 {UnresolvedOperation{Op: "Attach", MachineUID: "vm", Epoch: 2, Attachment: "vm.eth0"}, false},
		"Attach of an interface not counted":     {UnresolvedOperation{Op: "Attach", MachineUID: "vm", Epoch: 2, Attachment: "vm.eth1"}, true},
		"Attach of a grant the host has no more": {UnresolvedOperation{Op: "Attach", MachineUID: "vm", Epoch: 2}, true},
		"CreateMachine":                          {UnresolvedOperation{Op: "CreateMachine", MachineUID: "vm", Epoch: 2}, true},
		"PrepareMigration":                       {UnresolvedOperation{Op: "PrepareMigration", MachineUID: "vm", Epoch: 2}, true},
		"Promote":                                {UnresolvedOperation{Op: "Promote", MachineUID: "vm", Epoch: 2}, true},
		"one that nobody knows":                  {UnresolvedOperation{Op: "Later", MachineUID: "vm", Epoch: 2}, true},
		"of no VM":                               {UnresolvedOperation{Op: "Stage"}, true},
		"of a VM without an entry":               {UnresolvedOperation{Op: "UpdatePower", MachineUID: "gone", Epoch: 2}, true},
		"of another epoch":                       {UnresolvedOperation{Op: "UpdatePower", MachineUID: "vm", Epoch: 1}, true},
	} {
		t.Run(name, func(t *testing.T) {
			in, op := runtimeapi.HostAllocationSpec{}, runtimeapi.UnresolvedOperation{}
			if err := Convert_v1alpha1_HostAllocationSpec_To_runtime_HostAllocationSpec(&spec, &in, nil); err != nil {
				t.Fatal(err)
			}
			if err := Convert_v1alpha1_UnresolvedOperation_To_runtime_UnresolvedOperation(&tc.op, &op, nil); err != nil {
				t.Fatal(err)
			}
			if v, i := spec.HoldsHost(tc.op), in.HoldsHost(op); v != tc.host || i != tc.host {
				t.Errorf("v1alpha1 says %v and the cell %v, want %v", v, i, tc.host)
			}
		})
	}
}
