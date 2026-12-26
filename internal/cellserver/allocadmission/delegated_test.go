// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"errors"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// TestDelegated: a reservation for an instance of a delegated Machine and
// its binding each ask Options.Delegated, for every writer, and without it
// both are refused. What only holds a place is not asked about.
func TestDelegated(t *testing.T) {
	refuse := func(*runtimeapi.MachineInstance) error { return errors.New("the delegation is not Active") }
	accept := func(inst *runtimeapi.MachineInstance) error {
		if inst.Name != "web1.e1" {
			return errors.New("asked about " + inst.Name)
		}
		return nil
	}
	for _, tc := range []struct {
		name  string
		role  runtimeapi.Role
		asked func(*runtimeapi.MachineInstance) error
		want  string
	}{
		{"an execution with its evidence", runtimeapi.RoleExecution, accept, ""},
		{"an execution without it", runtimeapi.RoleExecution, refuse, "not Active"},
		{"an execution, and nobody to ask", runtimeapi.RoleExecution, nil, errReaders.Error()},
		{"an assignment", runtimeapi.RoleAssignment, refuse, "not Active"},
		{"a live migration's target", runtimeapi.RoleMigrationTarget, refuse, "not Active"},
		{"what holds a place", runtimeapi.RoleReservation, refuse, ""},
	} {
		unbound, bound := boundInstance("1", "", ""), boundInstance("1", "h1", "hu1")
		unbound.Spec.Role, bound.Spec.Role = tc.role, tc.role
		if tc.role == runtimeapi.RoleExecution || tc.role == runtimeapi.RoleMigrationTarget {
			ref := &runtimeapi.AssignmentReference{Name: "web1.e0", UID: "c0"}
			unbound.Spec.AssignmentRef, bound.Spec.AssignmentRef = ref, ref
		}
		reserving := reserveCell(func(c *cell) { c.instances[0], c.delegated = unbound, tc.asked })
		binding := bindCell(func(c *cell, _ *runtimeapi.HostAllocation) { c.instances[0], c.delegated = unbound, tc.asked })
		stored := clearedRecord()
		for _, u := range []user.Info{scheduler, admin} {
			check(t, u.GetName()+" reserves: "+tc.name, reserving, update(u, "", plus(stored, entryOf(unbound, runtimeapi.AllocationReserved, "evpn")), stored), tc.want)
			check(t, u.GetName()+" binds: "+tc.name, binding, update(u, "", bound, unbound), tc.want)
		}
	}
}
