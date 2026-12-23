// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

func TestValidateProviderIdentity(t *testing.T) {
	for _, tt := range []struct {
		name   string
		cn     string
		groups []string
		ok     bool
	}{
		{"a pool's", "system:provider:volumepool/ssd", []string{GroupCellProviders}, true},
		{"a plugin's", "system:provider:evpn", []string{GroupCellProviders}, true},
		{"a plugin's with dots", "system:provider:evpn.example.com", []string{GroupCellProviders}, true},
		{"no group", "system:provider:evpn", nil, false},
		{"an admin's group", "system:provider:evpn", []string{GroupCellAdmins}, false},
		{"the group and the admins'", "system:provider:evpn", []string{GroupCellProviders, GroupCellAdmins}, false},
		{"the group and a controller's", GroupCellBroker, []string{GroupCellBroker, GroupCellProviders}, false},
		{"the group and the hypervisors'", "system:hypervisor:h", []string{GroupHypervisors, GroupCellProviders}, false},
		{"the group twice", "system:provider:evpn", []string{GroupCellProviders, GroupCellProviders}, false},
		{"another CN", "evpn", []string{GroupCellProviders}, false},
		{"no name", "system:provider:", []string{GroupCellProviders}, false},
		{"no pool", "system:provider:volumepool/", []string{GroupCellProviders}, false},
		{"a pool that is no label", "system:provider:volumepool/a.b", []string{GroupCellProviders}, false},
		{"a pool of 64 characters", "system:provider:volumepool/" + strings.Repeat("a", 64), []string{GroupCellProviders}, false},
		{"a slash in a plugin", "system:provider:other/ssd", []string{GroupCellProviders}, false},
		{"an upper case plugin", "system:provider:EVPN", []string{GroupCellProviders}, false},
	} {
		if err := ValidateIdentity(tt.cn, tt.groups); (err == nil) != tt.ok {
			t.Errorf("%s: ValidateIdentity(%q, %q) = %v, want ok=%v", tt.name, tt.cn, tt.groups, err, tt.ok)
		}
		groups := append([]string{user.AllAuthenticated}, tt.groups...)
		if _, ok, _ := ProviderIdentity(&user.DefaultInfo{Name: tt.cn, Groups: groups}); ok != tt.ok && tt.name != "the group twice" {
			t.Errorf("%s: ProviderIdentity ok=%v, want %v", tt.name, ok, tt.ok)
		}
	}
	for _, enforcer := range []string{"volumepool/ssd", "evpn"} {
		p, err := ParseProvider(enforcer)
		if err != nil || p.Enforcer() != enforcer || p.UserName() != ProviderPrefix+enforcer {
			t.Errorf("%s: %+v (%s), %v", enforcer, p, p.Enforcer(), err)
		}
	}
}

func TestProviderAuthorizer(t *testing.T) {
	const rt, co = "runtime.ectobase.dev", "coordination.k8s.io"
	const allow, deny = authorizer.DecisionAllow, authorizer.DecisionDeny
	pool := &user.DefaultInfo{Name: "system:provider:volumepool/ssd", Groups: []string{GroupCellProviders, user.AllAuthenticated}}
	plugin := &user.DefaultInfo{Name: "system:provider:evpn", Groups: []string{GroupCellProviders, user.AllAuthenticated}}
	const poolSel, pluginSel = "storage.ectobase.dev/volume-pool=ssd", "runtime.ectobase.dev/provider=evpn"
	authz := Authorizer(Options{HostLeaseNamespace: "ectobase-system"})
	for _, tt := range []struct {
		name string
		u    user.Info
		r    req
		want authorizer.Decision
	}{
		// Its own kind of grant, listed only by its own label.
		{"list its grants", pool, req{group: rt, resource: "volumeattachments", verb: "list", labelSel: poolSel}, allow},
		{"watch its grants and more", pool, req{group: rt, resource: "volumeattachments", verb: "watch", labelSel: poolSel + ",a=b"}, allow},
		{"list all grants", pool, req{group: rt, resource: "volumeattachments", verb: "list"}, deny},
		{"list another pool's", pool, req{group: rt, resource: "volumeattachments", verb: "list", labelSel: "storage.ectobase.dev/volume-pool=hdd"}, deny},
		{"list its or another's", pool, req{group: rt, resource: "volumeattachments", verb: "watch", labelSel: "storage.ectobase.dev/volume-pool in (ssd,hdd)"}, deny},
		{"get a grant", pool, req{group: rt, resource: "volumeattachments", verb: "get", ns: "t", name: "g"}, allow},
		{"patch a grant", pool, req{group: rt, resource: "volumeattachments", verb: "patch", ns: "t", name: "g"}, allow},
		{"patch a grant's status", pool, req{group: rt, resource: "volumeattachments", sub: "status", verb: "patch", ns: "t", name: "g"}, allow},
		{"create a grant", pool, req{group: rt, resource: "volumeattachments", verb: "create", ns: "t"}, deny},
		{"delete a grant", pool, req{group: rt, resource: "volumeattachments", verb: "delete", ns: "t", name: "g"}, deny},
		{"delete its grants", pool, req{group: rt, resource: "volumeattachments", verb: "deletecollection", ns: "t", labelSel: poolSel}, deny},
		{"a network grant", pool, req{group: rt, resource: "networkattachments", verb: "get", ns: "t", name: "g"}, deny},
		{"network grants", pool, req{group: rt, resource: "networkattachments", verb: "list", labelSel: pluginSel}, deny},
		{"a plugin lists its grants", plugin, req{group: rt, resource: "networkattachments", verb: "watch", labelSel: pluginSel}, allow},
		{"a plugin lists another's", plugin, req{group: rt, resource: "networkattachments", verb: "list", labelSel: "runtime.ectobase.dev/provider=other"}, deny},
		{"a plugin and a volume grant", plugin, req{group: rt, resource: "volumeattachments", verb: "get", ns: "t", name: "g"}, deny},
		{"a plugin writes a volume grant's status", plugin, req{group: rt, resource: "volumeattachments", sub: "status", verb: "patch", ns: "t", name: "g"}, deny},
		// Fences and reports: read, and their status.
		{"watch Fences", pool, req{group: rt, resource: "fences", verb: "watch"}, allow},
		{"patch a Fence's status", plugin, req{group: rt, resource: "fences", sub: "status", verb: "patch", ns: "t", name: "f"}, allow},
		{"patch a Fence", pool, req{group: rt, resource: "fences", verb: "patch", ns: "t", name: "f"}, deny},
		{"create a Fence", pool, req{group: rt, resource: "fences", verb: "create", ns: "t"}, deny},
		{"delete a Fence", pool, req{group: rt, resource: "fences", verb: "delete", ns: "t", name: "f"}, deny},
		{"list reports", pool, req{group: rt, resource: "hostproviderstatuses", verb: "list"}, allow},
		{"patch a report's status", pool, req{group: rt, resource: "hostproviderstatuses", sub: "status", verb: "patch", name: "r"}, allow},
		{"create a report", pool, req{group: rt, resource: "hostproviderstatuses", verb: "create"}, deny},
		{"patch a report", pool, req{group: rt, resource: "hostproviderstatuses", verb: "patch", name: "r"}, deny},
		// The cell's identity, by its name.
		{"the cell's identity", pool, req{group: rt, resource: "cellidentities", verb: "get", name: "local"}, allow},
		{"the cell's identity, a plugin", plugin, req{group: rt, resource: "cellidentities", verb: "get", name: "local"}, allow},
		{"another identity", pool, req{group: rt, resource: "cellidentities", verb: "get", name: "other"}, deny},
		{"list identities", pool, req{group: rt, resource: "cellidentities", verb: "list"}, deny},
		{"patch the cell's identity", pool, req{group: rt, resource: "cellidentities", verb: "patch", name: "local"}, deny},
		{"patch the cell's identity's status", pool, req{group: rt, resource: "cellidentities", sub: "status", verb: "patch", name: "local"}, deny},
		// No instance, host or allocation of the cell.
		{"instances", pool, req{group: rt, resource: "machineinstances", verb: "list"}, deny},
		{"an instance", plugin, req{group: rt, resource: "machineinstances", verb: "get", ns: "t", name: "i"}, deny},
		{"hosts", pool, req{group: rt, resource: "hosts", verb: "list"}, deny},
		{"allocations", pool, req{group: rt, resource: "hostallocations", verb: "get", name: "h"}, deny},
		// Its own two Leases, in the election namespace.
		{"its Lease", pool, req{group: co, resource: "leases", verb: "patch", ns: "ectobase-election", name: "volume-pool.ssd"}, allow},
		{"read its election Lease", pool, req{group: co, resource: "leases", verb: "get", ns: "ectobase-election", name: "volumeprovider-ssd.storage.ectobase.dev"}, allow},
		{"a plugin's Lease", plugin, req{group: co, resource: "leases", verb: "update", ns: "ectobase-election", name: "network-plugin.evpn"}, allow},
		{"a plugin's election Lease", plugin, req{group: co, resource: "leases", verb: "update", ns: "ectobase-election", name: "networkprovider-evpn.runtime.ectobase.dev"}, allow},
		{"create a Lease, named in its body", pool, req{group: co, resource: "leases", verb: "create", ns: "ectobase-election"}, allow},
		{"another pool's Lease", pool, req{group: co, resource: "leases", verb: "patch", ns: "ectobase-election", name: "volume-pool.hdd"}, deny},
		{"the scheduler's election Lease", pool, req{group: co, resource: "leases", verb: "update", ns: "ectobase-election", name: LeaseScheduler}, deny},
		{"a host's Lease", pool, req{group: co, resource: "leases", verb: "get", ns: "ectobase-system", name: "h1"}, deny},
		{"a create among the hosts' Leases", pool, req{group: co, resource: "leases", verb: "create", ns: "ectobase-system"}, deny},
		{"list Leases", pool, req{group: co, resource: "leases", verb: "list", ns: "ectobase-election"}, deny},
		{"delete its Lease", pool, req{group: co, resource: "leases", verb: "delete", ns: "ectobase-election", name: "volume-pool.ssd"}, deny},
		// A malformed provider is nobody, whatever other group it has.
		{"a provider and an admin", &user.DefaultInfo{Name: "system:provider:evpn", Groups: []string{GroupCellProviders, GroupCellAdmins, user.AllAuthenticated}},
			req{group: rt, resource: "networkattachments", verb: "watch", labelSel: pluginSel}, deny},
		{"no provider's name", &user.DefaultInfo{Name: "alice", Groups: []string{GroupCellProviders, GroupCellAdmins, user.AllAuthenticated}},
			req{group: rt, resource: "hosts", verb: "list"}, deny},
	} {
		if got, reason, _ := authz.Authorize(context.Background(), tt.r.attrs(tt.u)); got != tt.want {
			t.Errorf("%s: %v (%s), want %v", tt.name, got, reason, tt.want)
		}
	}
}
