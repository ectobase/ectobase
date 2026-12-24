// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"fmt"
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// rule allows verbs on a resource of group (and subresource) to a
// controller identity. leases, if set, are the only Lease names it allows,
// in runtimev1alpha1.DefaultElectionNamespace, and a create naming none
// (its name is in the body, which the cellcontrollers admission checks).
type rule struct {
	group, resource, sub string
	verbs                []string
	leases               []string
}

var (
	readVerbs  = []string{"get", "list", "watch"}
	writeVerbs = []string{"update", "patch"}
)

func rtRule(resource, sub string, verbs ...[]string) rule {
	return rule{group: runtimev1alpha1.SchemeGroupVersion.Group, resource: resource, sub: sub, verbs: slices.Concat(verbs...)}
}

// copies are the runtime objects the broker delivers into the cell.
var copies = []string{"machineinstances", "networkattachments", "volumeattachments"}

// matrix is the cell's permission matrix for its controller identities
// (cell-controllers spec §5.3, plan B D-B2): verb, resource, subresource
// and, for Leases, name and namespace. It is coarse: which fields a write
// may change is the cellcontrollers admission's (§5.4). Reads of Leases
// are allowed in the host Lease namespace and the election namespace
// (leaseReadable); everything else is denied.
var matrix = func() map[string][]rule {
	m := map[string][]rule{
		GroupCellBroker: {
			rtRule("hosts", "", readVerbs),
			rtRule("hostallocations", "", readVerbs),
			rtRule("cellconfigurations", "", readVerbs),
			rtRule("cellidentities", "", readVerbs, []string{"create"}),
			rtRule("cellidentities", "status", writeVerbs),
			// The broker reflects central's provider reports into the cell and
			// deletes those of a replaced incarnation (design §4.26); which it
			// writes is the cellcontrollers admission's.
			rtRule("hostproviderstatuses", "", readVerbs, writeVerbs, []string{"create", "delete"}),
			rtRule("hostproviderstatuses", "status", writeVerbs),
			{group: coordinationv1.GroupName, resource: "leases", verbs: []string{"create", "update", "patch"}, leases: ControllerLeases(GroupCellBroker)},
		},
		GroupCellScheduler: {
			rtRule("hosts", "", readVerbs),
			// The scheduler is the allocation records' one controller writer
			// (cell allocation and fencing design §4.3).
			rtRule("hostallocations", "", readVerbs, writeVerbs, []string{"create", "delete"}),
			rtRule("cellconfigurations", "", readVerbs),
			// Placement needs every provider it uses Ready (design §4.26).
			// The cell's execution authority, read before every reservation
			// and binding (M2).
			rtRule("cellidentities", "", []string{"get"}),
			rtRule("hostproviderstatuses", "", readVerbs),
			rtRule("machineinstances", "status", writeVerbs),
			{group: coordinationv1.GroupName, resource: "leases", verbs: []string{"create", "update", "patch"}, leases: ControllerLeases(GroupCellScheduler)},
		},
		GroupCellControllerManager: {
			rtRule("hosts", "", readVerbs),
			rtRule("hostallocations", "", readVerbs),
			rtRule("hosts", "status", writeVerbs),
			// A provider's refusal of a host's generation shows there.
			rtRule("hostproviderstatuses", "", readVerbs),
			rtRule("cellconfigurations", "", readVerbs),
			rtRule("machineinstances", "status", writeVerbs),
			// It fences the executions it ends (M5 contracts, section 6).
			rtRule("fences", "", readVerbs, writeVerbs, []string{"create", "delete"}),
			rtRule("fences", "status", writeVerbs),
			rtRule("networkattachments", "status", writeVerbs),
			rtRule("volumeattachments", "status", writeVerbs),
			{group: coordinationv1.GroupName, resource: "leases", verbs: []string{"create", "update", "patch"}, leases: ControllerLeases(GroupCellControllerManager)},
		},
	}
	for _, r := range copies {
		m[GroupCellBroker] = append(m[GroupCellBroker],
			rtRule(r, "", readVerbs, writeVerbs, []string{"create", "delete"}),
			rtRule(r, "status", writeVerbs))
		// The scheduler binds (instances) and labels (grants); the
		// controller manager releases the computelet's finalizer, and makes and
		// deletes a delegated Machine's executions and their grants. Which of
		// them are its own is the cellcontrollers admission's.
		m[GroupCellScheduler] = append(m[GroupCellScheduler], rtRule(r, "", readVerbs, writeVerbs))
		m[GroupCellControllerManager] = append(m[GroupCellControllerManager], rtRule(r, "", readVerbs, writeVerbs, []string{"create", "delete"}))
	}
	return m
}()

// controllers decides a request of the controller identity: allowed iff a
// rule of its row of the matrix allows it; denied otherwise.
func controllers(o Options, identity string, a authorizer.Attributes) (authorizer.Decision, string, error) {
	if a.IsResourceRequest() {
		if a.GetAPIGroup() == coordinationv1.GroupName && a.GetResource() == "leases" && a.GetSubresource() == "" &&
			slices.Contains(readVerbs, a.GetVerb()) && leaseReadable(o, a.GetNamespace()) {
			return authorizer.DecisionAllow, "", nil
		}
		if identity == GroupCellControllerManager && markLost(o, a) {
			return authorizer.DecisionAllow, "", nil
		}
		for _, r := range matrix[identity] {
			if r.allows(a) {
				return authorizer.DecisionAllow, "", nil
			}
		}
	}
	return authorizer.DecisionDeny, fmt.Sprintf("%s may not %s %s", identity, a.GetVerb(), describe(a)), nil
}

// markLost: the cell controller manager updates a host's Lease, by name, in
// the host Lease namespace, to mark it lost (cell allocation and fencing
// design §4.21); it never creates, patches or deletes one. Which change the
// update may make is the cellcontrollers admission's.
func markLost(o Options, a authorizer.Attributes) bool {
	return a.GetAPIGroup() == coordinationv1.GroupName && a.GetResource() == "leases" && a.GetSubresource() == "" &&
		a.GetVerb() == "update" && a.GetName() != "" && o.HostLeaseNamespace != "" && a.GetNamespace() == o.HostLeaseNamespace
}

// leaseReadable: the controllers read Leases in the host Lease namespace
// and the election namespace, by namespace (list and watch included), and
// nowhere else.
func leaseReadable(o Options, namespace string) bool {
	return namespace != "" && (namespace == o.HostLeaseNamespace || namespace == runtimev1alpha1.DefaultElectionNamespace)
}

func (r rule) allows(a authorizer.Attributes) bool {
	if a.GetAPIGroup() != r.group || a.GetResource() != r.resource || a.GetSubresource() != r.sub || !slices.Contains(r.verbs, a.GetVerb()) {
		return false
	}
	if r.leases == nil {
		return true
	}
	if a.GetNamespace() != runtimev1alpha1.DefaultElectionNamespace {
		return false
	}
	return slices.Contains(r.leases, a.GetName()) || (a.GetVerb() == "create" && a.GetName() == "")
}

// describe names a request's resource, subresource, namespace and name.
func describe(a authorizer.Attributes) string {
	s := resourceOf(a)
	if a.IsResourceRequest() {
		switch {
		case a.GetNamespace() != "" && a.GetName() != "":
			s += fmt.Sprintf(" (%s/%s)", a.GetNamespace(), a.GetName())
		case a.GetNamespace() != "":
			s += " in namespace " + a.GetNamespace()
		case a.GetName() != "":
			s += " (" + a.GetName() + ")"
		}
	}
	return s
}
