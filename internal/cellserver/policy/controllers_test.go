// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"context"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// TestControllersMatrix holds the authorizer to the permission matrix of
// cell-controllers plan B D-B2 (spec §5.3): every cell of it allowed, and a
// denied neighbour each.
func TestControllersMatrix(t *testing.T) {
	o := Options{HostLeaseNamespace: "ectobase-system"}
	b := &user.DefaultInfo{Name: GroupCellBroker, Groups: []string{GroupCellBroker, user.AllAuthenticated}}
	s := &user.DefaultInfo{Name: GroupCellScheduler, Groups: []string{GroupCellScheduler, user.AllAuthenticated}}
	m := &user.DefaultInfo{Name: GroupCellControllerManager, Groups: []string{GroupCellControllerManager, user.AllAuthenticated}}
	r := func(u user.Info, verb, group, resource, sub, ns, name string) authorizer.AttributesRecord {
		return authorizer.AttributesRecord{User: u, Verb: verb, APIGroup: group, Resource: resource, Subresource: sub, Namespace: ns, Name: name, ResourceRequest: true}
	}
	const rt, co = "runtime.ectobase.dev", "coordination.k8s.io"
	const allow, deny = authorizer.DecisionAllow, authorizer.DecisionDeny
	for _, tc := range []struct {
		a    authorizer.AttributesRecord
		want authorizer.Decision
	}{
		// HostAllocations (cell allocation and fencing design §8): the
		// scheduler writes them, the others read them.
		// Provider reports (design §4.26, plan B PR.2): the broker reflects
		// them, the scheduler and the controller manager read them.
		{r(b, "get", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), allow},
		{r(b, "list", rt, "hostproviderstatuses", "", "", ""), allow},
		{r(b, "create", rt, "hostproviderstatuses", "", "", ""), allow},
		{r(b, "update", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), allow},
		{r(b, "patch", rt, "hostproviderstatuses", "status", "", "u.volumepool.a"), allow},
		{r(b, "delete", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), allow},
		{r(s, "get", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), allow},
		{r(s, "watch", rt, "hostproviderstatuses", "", "", ""), allow},
		{r(s, "update", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), deny},
		{r(s, "patch", rt, "hostproviderstatuses", "status", "", "u.volumepool.a"), deny},
		{r(s, "create", rt, "hostproviderstatuses", "", "", ""), deny},
		{r(m, "get", rt, "hostproviderstatuses", "", "", "u.volumepool.a"), allow},
		{r(m, "update", rt, "hostproviderstatuses", "status", "", "u.volumepool.a"), deny},
		{r(s, "get", rt, "hostallocations", "", "", "h"), allow},
		{r(s, "list", rt, "hostallocations", "", "", ""), allow},
		{r(s, "watch", rt, "hostallocations", "", "", ""), allow},
		{r(s, "create", rt, "hostallocations", "", "", ""), allow},
		{r(s, "update", rt, "hostallocations", "", "", "h"), allow},
		{r(s, "patch", rt, "hostallocations", "", "", "h"), allow},
		{r(s, "delete", rt, "hostallocations", "", "", "h"), allow},
		{r(s, "deletecollection", rt, "hostallocations", "", "", ""), deny},
		{r(m, "get", rt, "hostallocations", "", "", "h"), allow},
		{r(m, "list", rt, "hostallocations", "", "", ""), allow},
		{r(m, "watch", rt, "hostallocations", "", "", ""), allow},
		{r(m, "update", rt, "hostallocations", "", "", "h"), deny},
		{r(m, "create", rt, "hostallocations", "", "", ""), deny},
		{r(b, "get", rt, "hostallocations", "", "", "h"), allow},
		{r(b, "list", rt, "hostallocations", "", "", ""), allow},
		{r(b, "watch", rt, "hostallocations", "", "", ""), allow},
		{r(b, "patch", rt, "hostallocations", "", "", "h"), deny},
		{r(b, "delete", rt, "hostallocations", "", "", "h"), deny},
		// The broker: copies.
		{r(b, "get", rt, "machineinstances", "", "t", "i"), allow},
		{r(b, "list", rt, "machineinstances", "", "", ""), allow},
		{r(b, "watch", rt, "networkattachments", "", "", ""), allow},
		{r(b, "create", rt, "machineinstances", "", "t", ""), allow},
		{r(b, "update", rt, "machineinstances", "", "t", "i"), allow},
		{r(b, "patch", rt, "networkattachments", "", "t", "g"), allow},
		{r(b, "delete", rt, "volumeattachments", "", "t", "g"), allow},
		{r(b, "patch", rt, "machineinstances", "status", "t", "i"), allow},
		{r(b, "patch", rt, "networkattachments", "status", "t", "g"), allow},
		{r(b, "update", rt, "volumeattachments", "status", "t", "g"), allow},
		{r(b, "deletecollection", rt, "machineinstances", "", "t", ""), deny},
		{r(b, "create", rt, "volumeattachments", "status", "t", "g"), deny},
		// The broker: Hosts, read only.
		{r(b, "list", rt, "hosts", "", "", ""), allow},
		{r(b, "get", rt, "hosts", "", "", "h"), allow},
		{r(b, "patch", rt, "hosts", "status", "", "h"), deny},
		{r(b, "update", rt, "hosts", "", "", "h"), deny},
		{r(b, "create", rt, "hosts", "", "", ""), deny},
		// The broker: its own election Lease, and the one that says that central answers;
		// reads in both namespaces.
		{r(b, "watch", co, "leases", "", "ectobase-election", ""), allow},
		{r(b, "list", co, "leases", "", "ectobase-system", ""), allow},
		{r(b, "get", co, "leases", "", "ectobase-election", "ectobase-cell-scheduler-progress"), allow},
		{r(b, "create", co, "leases", "", "ectobase-election", ""), allow},
		{r(b, "create", co, "leases", "", "ectobase-election", "ectobase-broker.ectobase.dev"), allow},
		{r(b, "update", co, "leases", "", "ectobase-election", "ectobase-broker.ectobase.dev"), allow},
		{r(b, "patch", co, "leases", "", "ectobase-election", "ectobase-broker.ectobase.dev"), allow},
		{r(b, "create", co, "leases", "", "ectobase-election", "ectobase-broker-central"), allow},
		{r(b, "update", co, "leases", "", "ectobase-election", "ectobase-broker-central"), allow},
		{r(b, "update", co, "leases", "", "ectobase-system", "ectobase-broker-central"), deny},
		{r(b, "delete", co, "leases", "", "ectobase-election", "ectobase-broker-central"), deny},
		{r(s, "update", co, "leases", "", "ectobase-election", "ectobase-broker-central"), deny},
		{r(m, "update", co, "leases", "", "ectobase-election", "ectobase-broker-central"), deny},
		{r(m, "get", co, "leases", "", "ectobase-election", "ectobase-broker-central"), allow},
		{r(b, "update", co, "leases", "", "ectobase-election", "ectobase-cell-scheduler.ectobase.dev"), deny},
		{r(b, "create", co, "leases", "", "ectobase-system", ""), deny},
		{r(b, "update", co, "leases", "", "ectobase-system", "ectobase-broker.ectobase.dev"), deny},
		{r(b, "update", co, "leases", "", "ectobase-system", "h1"), deny},
		{r(b, "delete", co, "leases", "", "ectobase-election", "ectobase-broker.ectobase.dev"), deny},
		{r(b, "list", co, "leases", "", "", ""), deny},
		{r(b, "list", co, "leases", "", "default", ""), deny},
		// The broker: CellConfiguration, read only.
		{r(b, "get", rt, "cellconfigurations", "", "", "local"), allow},
		{r(b, "list", rt, "cellconfigurations", "", "", ""), allow},
		{r(b, "watch", rt, "cellconfigurations", "", "", ""), allow},
		{r(b, "update", rt, "cellconfigurations", "", "", "local"), deny},
		{r(b, "create", rt, "cellconfigurations", "", "", ""), deny},
		{r(b, "delete", rt, "cellconfigurations", "", "", "local"), deny},
		// The broker: CellIdentity, created once, its status.
		{r(b, "get", rt, "cellidentities", "", "", "local"), allow},
		{r(b, "create", rt, "cellidentities", "", "", ""), allow},
		{r(b, "update", rt, "cellidentities", "status", "", "local"), allow},
		{r(b, "patch", rt, "cellidentities", "status", "", "local"), allow},
		{r(b, "update", rt, "cellidentities", "", "", "local"), deny},
		{r(b, "delete", rt, "cellidentities", "", "", "local"), deny},
		// The broker: nothing else.
		{r(b, "get", "", "secrets", "", "t", "s"), deny},
		{r(b, "list", rt, "fences", "", "", ""), deny},
		{r(b, "create", rt, "fences", "", "t", ""), deny},
		{r(b, "delete", rt, "fences", "", "t", "f"), deny},
		{r(b, "patch", rt, "fences", "status", "t", "f"), deny},

		// The cell scheduler: the binding.
		{r(s, "watch", rt, "machineinstances", "", "", ""), allow},
		{r(s, "patch", rt, "machineinstances", "", "t", "i"), allow},
		{r(s, "update", rt, "machineinstances", "", "t", "i"), allow},
		{r(s, "patch", rt, "machineinstances", "status", "t", "i"), allow},
		{r(s, "create", rt, "machineinstances", "", "t", ""), deny},
		{r(s, "delete", rt, "machineinstances", "", "t", "i"), deny},
		{r(s, "list", rt, "volumeattachments", "", "", ""), allow},
		{r(s, "patch", rt, "volumeattachments", "", "t", "g"), allow},
		{r(s, "update", rt, "networkattachments", "", "t", "g"), allow},
		{r(s, "patch", rt, "volumeattachments", "status", "t", "g"), deny},
		{r(s, "patch", rt, "networkattachments", "status", "t", "g"), deny},
		{r(s, "create", rt, "networkattachments", "", "t", ""), deny},
		{r(s, "get", rt, "hosts", "", "", "h"), allow},
		{r(s, "patch", rt, "hosts", "status", "", "h"), deny},
		{r(s, "get", rt, "fences", "", "t", "f"), deny},
		{r(s, "create", rt, "fences", "", "t", ""), deny},
		{r(s, "patch", rt, "fences", "status", "t", "f"), deny},
		{r(s, "get", rt, "cellconfigurations", "", "", "local"), allow},
		{r(s, "watch", rt, "cellconfigurations", "", "", ""), allow},
		{r(s, "patch", rt, "cellconfigurations", "", "", "local"), deny},
		{r(s, "get", rt, "cellidentities", "", "", "local"), deny},
		{r(s, "list", rt, "cellidentities", "", "", ""), deny},
		{r(s, "update", rt, "cellidentities", "status", "", "local"), deny},
		{r(s, "list", co, "leases", "", "ectobase-system", ""), allow},
		{r(s, "create", co, "leases", "", "ectobase-election", ""), allow},
		{r(s, "update", co, "leases", "", "ectobase-election", "ectobase-cell-scheduler.ectobase.dev"), allow},
		{r(s, "update", co, "leases", "", "ectobase-election", "ectobase-cell-scheduler-progress"), allow},
		{r(s, "patch", co, "leases", "", "ectobase-election", "ectobase-broker.ectobase.dev"), deny},
		{r(s, "update", co, "leases", "", "ectobase-election", "ectobase-cell-controller-manager-progress"), deny},
		{r(s, "update", co, "leases", "", "ectobase-system", "h1"), deny},

		// The cell controller manager: loss, drain, the forced release; a
		// delegated Machine's executions, grants and Fences.
		{r(m, "list", rt, "hosts", "", "", ""), allow},
		{r(m, "patch", rt, "hosts", "status", "", "h"), allow},
		{r(m, "update", rt, "hosts", "status", "", "h"), allow},
		{r(m, "patch", rt, "hosts", "", "", "h"), deny},
		{r(m, "delete", rt, "hosts", "", "", "h"), deny},
		{r(m, "get", rt, "machineinstances", "", "t", "i"), allow},
		{r(m, "patch", rt, "machineinstances", "", "t", "i"), allow},
		{r(m, "patch", rt, "machineinstances", "status", "t", "i"), allow},
		{r(m, "create", rt, "machineinstances", "", "t", ""), allow},
		{r(m, "delete", rt, "machineinstances", "", "t", "i"), allow},
		{r(m, "patch", rt, "networkattachments", "", "t", "g"), allow},
		{r(m, "update", rt, "volumeattachments", "", "t", "g"), allow},
		{r(m, "patch", rt, "networkattachments", "status", "t", "g"), allow},
		{r(m, "delete", rt, "volumeattachments", "", "t", "g"), allow},
		{r(m, "deletecollection", rt, "machineinstances", "", "t", ""), deny},
		{r(m, "create", rt, "volumeattachments", "status", "t", "g"), deny},
		{r(m, "list", rt, "fences", "", "", ""), allow},
		{r(m, "create", rt, "fences", "", "t", ""), allow},
		{r(m, "delete", rt, "fences", "", "t", "f"), allow},
		{r(m, "patch", rt, "fences", "", "t", "f"), allow},
		{r(m, "patch", rt, "fences", "status", "t", "f"), allow},
		{r(m, "deletecollection", rt, "fences", "", "t", ""), deny},
		{r(m, "list", rt, "cellconfigurations", "", "", ""), allow},
		{r(m, "update", rt, "cellconfigurations", "", "", "local"), deny},
		{r(m, "get", rt, "cellidentities", "", "", "local"), deny},
		{r(m, "watch", co, "leases", "", "ectobase-system", ""), allow},
		{r(m, "update", co, "leases", "", "ectobase-election", "ectobase-cell-controller-manager.ectobase.dev"), allow},
		{r(m, "patch", co, "leases", "", "ectobase-election", "ectobase-cell-controller-manager-progress"), allow},
		{r(m, "update", co, "leases", "", "ectobase-election", "ectobase-cell-scheduler-progress"), deny},
		{r(m, "create", co, "leases", "", "ectobase-system", "h1"), deny},
		// The lost marker (design §4.21): an update of a host Lease by name,
		// nothing else.
		{r(m, "update", co, "leases", "", "ectobase-system", "h1"), allow},
		{r(m, "patch", co, "leases", "", "ectobase-system", "h1"), deny},
		{r(m, "delete", co, "leases", "", "ectobase-system", "h1"), deny},
		{r(m, "update", co, "leases", "", "ectobase-system", ""), deny},
		{r(m, "update", co, "leases", "status", "ectobase-system", "h1"), deny},
		{r(m, "update", co, "leases", "", "default", "h1"), deny},
	} {
		got, why, err := Authorizer(o).Authorize(context.Background(), tc.a)
		if err != nil || got != tc.want {
			t.Errorf("%s %s %s/%s %s/%s: %v (%s, %v), want %v", tc.a.User.GetName(), tc.a.Verb, tc.a.Resource, tc.a.Subresource, tc.a.Namespace, tc.a.Name, got, why, err, tc.want)
		}
		if got == deny && why == "" {
			t.Errorf("%s %s %s: a denial without a reason", tc.a.User.GetName(), tc.a.Verb, tc.a.Resource)
		}
	}
}

// TestControllersNotMixed: a controller identity that also carries another
// group (authentication rejects it) is no controller, and no admin.
func TestControllersNotMixed(t *testing.T) {
	for _, u := range []user.Info{
		&user.DefaultInfo{Name: GroupCellBroker, Groups: []string{GroupCellBroker, GroupCellAdmins, user.AllAuthenticated}},
		&user.DefaultInfo{Name: GroupCellBroker, Groups: []string{GroupCellBroker, GroupCellScheduler, user.AllAuthenticated}},
		&user.DefaultInfo{Name: "ectobase:broker", Groups: []string{GroupRetiredCellControllers, user.AllAuthenticated}},
	} {
		a := authorizer.AttributesRecord{User: u, Verb: "update", APIGroup: "runtime.ectobase.dev", Resource: "cellconfigurations", Name: "local", ResourceRequest: true}
		if got, _, _ := Authorizer(Options{HostLeaseNamespace: "ectobase-system"}).Authorize(context.Background(), a); got == authorizer.DecisionAllow {
			t.Errorf("%v: allowed", u)
		}
	}
}
