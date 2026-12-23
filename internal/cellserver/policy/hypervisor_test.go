// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

func hv(host string) user.Info {
	return &user.DefaultInfo{Name: HypervisorPrefix + host, Groups: []string{GroupHypervisors, user.AllAuthenticated}}
}

type req struct {
	group, resource, sub, verb, ns, name string
	labelSel, fieldSel                   string
}

func (r req) attrs(u user.Info) authorizer.AttributesRecord {
	a := authorizer.AttributesRecord{User: u, ResourceRequest: true, APIGroup: r.group, APIVersion: "v1", Resource: r.resource,
		Subresource: r.sub, Verb: r.verb, Namespace: r.ns, Name: r.name}
	if r.labelSel != "" {
		a.LabelSelectorRequirements, a.LabelSelectorParsingErr = labels.ParseToRequirements(r.labelSel)
	}
	if r.fieldSel != "" {
		sel, err := fields.ParseSelector(r.fieldSel)
		a.FieldSelectorParsingErr = err
		if err == nil {
			a.FieldSelectorRequirements = sel.Requirements()
		}
	}
	return a
}

func TestHostAuthorizer(t *testing.T) {
	const rt, co = "runtime.ectobase.dev", "coordination.k8s.io"
	const sel = "runtime.ectobase.dev/host=a"
	authz := Authorizer(Options{HostLeaseNamespace: "ectobase-system"})
	for _, tt := range []struct {
		name string
		r    req
		want authorizer.Decision
	}{
		// hostallocations: its own, read by name only (the activation check
		// and the inventory nonce); never written, never listed.
		// hostproviderstatuses: its machine runtime's report, written only;
		// hvadmission decides which (design §4.26).
		{"create a report", req{group: rt, resource: "hostproviderstatuses", verb: "create"}, authorizer.DecisionAllow},
		{"apply a report", req{group: rt, resource: "hostproviderstatuses", verb: "patch", name: "u.machineruntime.ch"}, authorizer.DecisionAllow},
		{"apply a report's status", req{group: rt, resource: "hostproviderstatuses", sub: "status", verb: "patch", name: "u.machineruntime.ch"}, authorizer.DecisionAllow},
		{"get a report", req{group: rt, resource: "hostproviderstatuses", verb: "get", name: "u.machineruntime.ch"}, authorizer.DecisionDeny},
		{"list reports", req{group: rt, resource: "hostproviderstatuses", verb: "list"}, authorizer.DecisionDeny},
		{"delete a report", req{group: rt, resource: "hostproviderstatuses", verb: "delete", name: "u.machineruntime.ch"}, authorizer.DecisionDeny},
		{"get the cell identity", req{group: rt, resource: "cellidentities", verb: "get", name: "local"}, authorizer.DecisionAllow},
		{"get another identity name", req{group: rt, resource: "cellidentities", verb: "get", name: "other"}, authorizer.DecisionDeny},
		{"list identities", req{group: rt, resource: "cellidentities", verb: "list"}, authorizer.DecisionDeny},
		{"write the identity status", req{group: rt, resource: "cellidentities", sub: "status", verb: "update", name: "local"}, authorizer.DecisionDeny},
		{"get own record", req{group: rt, resource: "hostallocations", verb: "get", name: "a"}, authorizer.DecisionAllow},
		{"get another record", req{group: rt, resource: "hostallocations", verb: "get", name: "b"}, authorizer.DecisionDeny},
		{"list records", req{group: rt, resource: "hostallocations", verb: "list"}, authorizer.DecisionDeny},
		{"watch records", req{group: rt, resource: "hostallocations", verb: "watch"}, authorizer.DecisionDeny},
		{"patch own record", req{group: rt, resource: "hostallocations", verb: "patch", name: "a"}, authorizer.DecisionDeny},
		{"create a record", req{group: rt, resource: "hostallocations", verb: "create"}, authorizer.DecisionDeny},
		// hosts
		{"get own Host", req{group: rt, resource: "hosts", verb: "get", name: "a"}, authorizer.DecisionAllow},
		{"get another Host", req{group: rt, resource: "hosts", verb: "get", name: "b"}, authorizer.DecisionDeny},
		{"create a Host (name in the body: storage and admission decide)", req{group: rt, resource: "hosts", verb: "create"}, authorizer.DecisionAllow},
		{"apply own Host", req{group: rt, resource: "hosts", verb: "patch", name: "a"}, authorizer.DecisionAllow},
		{"apply another Host", req{group: rt, resource: "hosts", verb: "patch", name: "b"}, authorizer.DecisionDeny},
		{"own Host status", req{group: rt, resource: "hosts", sub: "status", verb: "patch", name: "a"}, authorizer.DecisionAllow},
		{"another Host's status", req{group: rt, resource: "hosts", sub: "status", verb: "update", name: "b"}, authorizer.DecisionDeny},
		{"list Hosts by own name", req{group: rt, resource: "hosts", verb: "list", fieldSel: "metadata.name=a"}, authorizer.DecisionAllow},
		{"watch Hosts by own name, narrowed", req{group: rt, resource: "hosts", verb: "watch", fieldSel: "metadata.name=a,metadata.namespace="}, authorizer.DecisionAllow},
		{"list Hosts unselected", req{group: rt, resource: "hosts", verb: "list"}, authorizer.DecisionDeny},
		{"list Hosts by another name", req{group: rt, resource: "hosts", verb: "list", fieldSel: "metadata.name=b"}, authorizer.DecisionDeny},
		{"list Hosts by a negation", req{group: rt, resource: "hosts", verb: "list", fieldSel: "metadata.name!=b"}, authorizer.DecisionDeny},
		{"delete own Host", req{group: rt, resource: "hosts", verb: "delete", name: "a"}, authorizer.DecisionDeny},
		// instances and network grants
		{"get an instance (the boundary decides)", req{group: rt, resource: "machineinstances", verb: "get", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"list instances selected", req{group: rt, resource: "machineinstances", verb: "list", ns: "n", labelSel: sel}, authorizer.DecisionAllow},
		{"list instances in every namespace, selected", req{group: rt, resource: "machineinstances", verb: "list", labelSel: sel}, authorizer.DecisionAllow},
		{"watch instances selected, narrowed", req{group: rt, resource: "machineinstances", verb: "watch", labelSel: sel + ",x=y"}, authorizer.DecisionAllow},
		{"list instances unselected", req{group: rt, resource: "machineinstances", verb: "list", ns: "n"}, authorizer.DecisionDeny},
		{"list instances, set selector", req{group: rt, resource: "machineinstances", verb: "list", labelSel: "runtime.ectobase.dev/host in (a, b)"}, authorizer.DecisionDeny},
		{"list instances, negation", req{group: rt, resource: "machineinstances", verb: "list", labelSel: "runtime.ectobase.dev/host!=b"}, authorizer.DecisionDeny},
		{"list instances, another host", req{group: rt, resource: "machineinstances", verb: "list", labelSel: "runtime.ectobase.dev/host=b"}, authorizer.DecisionDeny},
		{"list instances, existence only", req{group: rt, resource: "machineinstances", verb: "list", labelSel: "runtime.ectobase.dev/host"}, authorizer.DecisionDeny},
		{"finalizer apply on an instance (admission decides the fields)", req{group: rt, resource: "machineinstances", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"instance status", req{group: rt, resource: "machineinstances", sub: "status", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"create an instance", req{group: rt, resource: "machineinstances", verb: "create", ns: "n"}, authorizer.DecisionDeny},
		{"delete an instance", req{group: rt, resource: "machineinstances", verb: "delete", ns: "n", name: "x"}, authorizer.DecisionDeny},
		{"deletecollection of instances", req{group: rt, resource: "machineinstances", verb: "deletecollection", ns: "n", labelSel: sel}, authorizer.DecisionDeny},
		{"network grant status", req{group: rt, resource: "networkattachments", sub: "status", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"list network grants selected", req{group: rt, resource: "networkattachments", verb: "list", ns: "n", labelSel: sel}, authorizer.DecisionAllow},
		// volume grants
		{"get a volume grant", req{group: rt, resource: "volumeattachments", verb: "get", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"finalizer apply on a volume grant", req{group: rt, resource: "volumeattachments", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionAllow},
		{"volume grant status: never", req{group: rt, resource: "volumeattachments", sub: "status", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionDeny},
		{"list volume grants unselected", req{group: rt, resource: "volumeattachments", verb: "list", ns: "n"}, authorizer.DecisionDeny},
		// fences and anything else
		{"fences", req{group: rt, resource: "fences", verb: "list", labelSel: sel}, authorizer.DecisionDeny},
		{"get a Fence", req{group: rt, resource: "fences", verb: "get", ns: "n", name: "x"}, authorizer.DecisionDeny},
		{"create a Fence", req{group: rt, resource: "fences", verb: "create", ns: "n"}, authorizer.DecisionDeny},
		{"a Fence's status", req{group: rt, resource: "fences", sub: "status", verb: "patch", ns: "n", name: "x"}, authorizer.DecisionDeny},
		// leases
		{"get own Lease", req{group: co, resource: "leases", verb: "get", ns: "ectobase-system", name: "a"}, authorizer.DecisionAllow},
		{"apply own Lease", req{group: co, resource: "leases", verb: "patch", ns: "ectobase-system", name: "a"}, authorizer.DecisionAllow},
		{"create a Lease (admission checks the name)", req{group: co, resource: "leases", verb: "create", ns: "ectobase-system"}, authorizer.DecisionAllow},
		{"another host's Lease", req{group: co, resource: "leases", verb: "update", ns: "ectobase-system", name: "b"}, authorizer.DecisionDeny},
		{"own name in the election namespace", req{group: co, resource: "leases", verb: "patch", ns: "ectobase-election", name: "a"}, authorizer.DecisionDeny},
		{"the broker's election Lease", req{group: co, resource: "leases", verb: "update", ns: "ectobase-election", name: "ectobase-broker"}, authorizer.DecisionDeny},
		{"list Leases", req{group: co, resource: "leases", verb: "list", ns: "ectobase-system", fieldSel: "metadata.name=a"}, authorizer.DecisionDeny},
		{"watch Leases", req{group: co, resource: "leases", verb: "watch", ns: "ectobase-system"}, authorizer.DecisionDeny},
		{"delete own Lease", req{group: co, resource: "leases", verb: "delete", ns: "ectobase-system", name: "a"}, authorizer.DecisionDeny},
		// everything else
		{"core API", req{group: "", resource: "secrets", verb: "get", ns: "n", name: "x"}, authorizer.DecisionDeny},
		{"impersonate", req{group: "", resource: "users", verb: "impersonate", name: "x"}, authorizer.DecisionDeny},
	} {
		a := tt.r.attrs(hv("a"))
		if d, reason, _ := authz.Authorize(context.Background(), a); d != tt.want {
			t.Errorf("%s: %v (%s), want %v", tt.name, d, reason, tt.want)
		}
	}
}

// TestHostAuthorizerIgnoresOthers: the hypervisor rules never widen another
// identity's access, and another identity never reaches them.
func TestHostAuthorizerIgnoresOthers(t *testing.T) {
	authz := Authorizer(Options{HostLeaseNamespace: "ectobase-system"})
	nobody := &user.DefaultInfo{Name: "system:hypervisor:a", Groups: []string{user.AllAuthenticated}} // not in the group
	r := req{group: "runtime.ectobase.dev", resource: "hosts", verb: "get", name: "a"}
	if d, _, _ := authz.Authorize(context.Background(), r.attrs(nobody)); d == authorizer.DecisionAllow {
		t.Error("a hypervisor name without the group was allowed")
	}
}
