// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
)

func TestAuthorize(t *testing.T) {
	x := centralcell.NewStaticIndex(true,
		[]*computev1alpha1.ComputeCell{registeredCell("cell-a", "pool-a", "p1"), unregisteredCell("cell-u", "pool-u"), registeredCell("cell-r", "pool-r", "p3")},
		[]*computev1alpha1.MachinePool{boundPool("pool-a", "cell-a"), boundPool("pool-u", "cell-u")})
	a := centralcell.NewAuthorizer(x)
	cellA := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-a", UID: "p1", Groups: []string{"system:serviceaccounts", "system:authenticated"}}
	cellA2 := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-a", UID: "p2", Groups: []string{"system:serviceaccounts", "system:authenticated"}}
	cellU := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-u", UID: "p7", Groups: []string{"system:authenticated"}}
	cellR := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-r", UID: "p3"} // its pool does not name it
	unknown := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:default", UID: "d"}
	other := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-system:controller-manager"}
	// The coarse ClusterRole's group without a cell principal's name (a
	// certificate's O, an impersonated group, an OIDC group): denied.
	groupOnly := &user.DefaultInfo{Name: "mallory", UID: "m", Groups: []string{"system:serviceaccounts:ectobase-cells", "system:authenticated"}}
	groupOtherSA := &user.DefaultInfo{Name: "system:serviceaccount:other:cell-a", UID: "p1", Groups: []string{"system:serviceaccounts:ectobase-cells"}}
	type row struct {
		name string
		u    user.Info
		a    authorizer.AttributesRecord
		want authorizer.Decision
	}
	res := func(verb, group, resource, sub, ns, name string) authorizer.AttributesRecord {
		return authorizer.AttributesRecord{Verb: verb, APIGroup: group, Resource: resource, Subresource: sub, Namespace: ns, Name: name, ResourceRequest: true}
	}
	withLabel := func(r authorizer.AttributesRecord, sel string) authorizer.AttributesRecord {
		reqs, _ := labels.ParseToRequirements(sel)
		r.LabelSelectorRequirements = reqs
		return r
	}
	withField := func(r authorizer.AttributesRecord, sel string) authorizer.AttributesRecord {
		reqs, _ := fields.ParseSelector(sel)
		r.FieldSelectorRequirements = reqs.Requirements()
		return r
	}
	const rt, cp = "runtime.ectobase.dev", "compute.ectobase.dev"
	for _, tc := range []row{
		{"not a cell principal", other, res("get", rt, "volumeattachments", "", "t", "x"), authorizer.DecisionNoOpinion},
		{"not a cell principal, impersonating", other, res("impersonate", "", "users", "", "", "x"), authorizer.DecisionNoOpinion},
		{"the cells' group only: get", groupOnly, res("get", rt, "volumeattachments", "", "t", "x"), authorizer.DecisionDeny},
		{"the cells' group only: list", groupOnly, withLabel(res("list", rt, "volumeattachments", "", "", ""), "runtime.ectobase.dev/pool=pool-a"), authorizer.DecisionDeny},
		{"the cells' group only: watch", groupOnly, res("watch", cp, "machinepools", "", "", ""), authorizer.DecisionDeny},
		{"the cells' group only: update", groupOnly, res("update", rt, "machineinstances", "status", "t", "i"), authorizer.DecisionDeny},
		{"the cells' group only: discovery", groupOnly, authorizer.AttributesRecord{Verb: "get", Path: "/apis"}, authorizer.DecisionDeny},
		{"the cells' group, another namespace's ServiceAccount", groupOtherSA, res("get", cp, "computecells", "", "", "cell-a"), authorizer.DecisionDeny},
		{"get own cell", cellA, res("get", cp, "computecells", "", "", "cell-a"), authorizer.DecisionAllow},
		{"get own cell's status", cellA, res("get", cp, "computecells", "status", "", "cell-a"), authorizer.DecisionAllow},
		{"get another cell", cellA, res("get", cp, "computecells", "", "", "cell-b"), authorizer.DecisionDeny},
		{"watch own cell by name", cellA, withField(res("watch", cp, "computecells", "", "", ""), "metadata.name=cell-a"), authorizer.DecisionAllow},
		{"list own cell by name", cellA, withField(res("list", cp, "computecells", "", "", ""), "metadata.name==cell-a"), authorizer.DecisionAllow},
		{"watch another cell by name", cellA, withField(res("watch", cp, "computecells", "", "", ""), "metadata.name=cell-b"), authorizer.DecisionDeny},
		{"list cells by a negated name", cellA, withField(res("list", cp, "computecells", "", "", ""), "metadata.name!=cell-b"), authorizer.DecisionDeny},
		{"list cells unselected", cellA, res("list", cp, "computecells", "", "", ""), authorizer.DecisionDeny},
		{"update own cell status", cellA, res("update", cp, "computecells", "status", "", "cell-a"), authorizer.DecisionAllow},
		{"patch own cell status (no compare-and-swap)", cellA, res("patch", cp, "computecells", "status", "", "cell-a"), authorizer.DecisionDeny},
		{"update another cell's status", cellA, res("update", cp, "computecells", "status", "", "cell-b"), authorizer.DecisionDeny},
		{"update own cell spec", cellA, res("update", cp, "computecells", "", "", "cell-a"), authorizer.DecisionDeny},
		{"delete own cell", cellA, res("delete", cp, "computecells", "", "", "cell-a"), authorizer.DecisionDeny},
		{"get own pool", cellA, res("get", cp, "machinepools", "", "", "pool-a"), authorizer.DecisionAllow},
		{"watch own pool by name", cellA, withField(res("watch", cp, "machinepools", "", "", ""), "metadata.name=pool-a"), authorizer.DecisionAllow},
		{"list pools unselected", cellA, res("list", cp, "machinepools", "", "", ""), authorizer.DecisionDeny},
		{"patch own pool status", cellA, res("patch", cp, "machinepools", "status", "", "pool-a"), authorizer.DecisionAllow},
		{"update own pool status", cellA, res("update", cp, "machinepools", "status", "", "pool-a"), authorizer.DecisionAllow},
		{"update own pool spec", cellA, res("update", cp, "machinepools", "", "", "pool-a"), authorizer.DecisionDeny},
		{"get another pool", cellA, res("get", cp, "machinepools", "", "", "pool-b"), authorizer.DecisionDeny},
		{"list machine classes", cellA, res("list", cp, "machineclasses", "", "", ""), authorizer.DecisionAllow},
		{"watch machine classes", cellA, res("watch", cp, "machineclasses", "", "", ""), authorizer.DecisionAllow},
		{"update a machine class", cellA, res("update", cp, "machineclasses", "", "", "c"), authorizer.DecisionDeny},
		{"list grants with own pool", cellA, withLabel(res("list", rt, "volumeattachments", "", "", ""), "runtime.ectobase.dev/pool=pool-a"), authorizer.DecisionAllow},
		{"watch grants with own pool, narrowed", cellA, withLabel(res("watch", rt, "networkattachments", "", "t", ""), "runtime.ectobase.dev/pool=pool-a,x=y"), authorizer.DecisionAllow},
		{"list grants unselected", cellA, res("list", rt, "volumeattachments", "", "", ""), authorizer.DecisionDeny},
		{"watch grants of another pool", cellA, withLabel(res("watch", rt, "volumeattachments", "", "", ""), "runtime.ectobase.dev/pool=pool-b"), authorizer.DecisionDeny},
		{"list with a set", cellA, withLabel(res("list", rt, "machineinstances", "", "", ""), "runtime.ectobase.dev/pool in (pool-a,pool-b)"), authorizer.DecisionDeny},
		{"list with a negation", cellA, withLabel(res("list", rt, "machineinstances", "", "", ""), "runtime.ectobase.dev/pool!=pool-b"), authorizer.DecisionDeny},
		{"list with existence", cellA, withLabel(res("list", rt, "machineinstances", "", "", ""), "runtime.ectobase.dev/pool"), authorizer.DecisionDeny},
		{"get a grant (boundary decides)", cellA, res("get", rt, "volumeattachments", "", "t", "g"), authorizer.DecisionAllow},
		{"status of an instance", cellA, res("patch", rt, "machineinstances", "status", "t", "i"), authorizer.DecisionAllow},
		{"finalizer update of a grant", cellA, res("update", rt, "networkattachments", "", "t", "g"), authorizer.DecisionAllow},
		{"binding of a network grant", cellA, res("patch", rt, "networkattachments", "status", "t", "g"), authorizer.DecisionAllow},
		{"status of a volume grant", cellA, res("patch", rt, "volumeattachments", "status", "t", "g"), authorizer.DecisionDeny},
		{"read a volume grant's status", cellA, res("get", rt, "volumeattachments", "status", "t", "g"), authorizer.DecisionDeny},
		{"create an instance", cellA, res("create", rt, "machineinstances", "", "t", ""), authorizer.DecisionDeny},
		{"delete a grant", cellA, res("delete", rt, "networkattachments", "", "t", "g"), authorizer.DecisionDeny},
		{"deletecollection of grants", cellA, withLabel(res("deletecollection", rt, "networkattachments", "", "t", ""), "runtime.ectobase.dev/pool=pool-a"), authorizer.DecisionDeny},
		{"read a Fence", cellA, res("get", rt, "fences", "", "t", "f"), authorizer.DecisionDeny},
		{"read a Machine", cellA, res("get", cp, "machines", "", "t", "m"), authorizer.DecisionDeny},
		{"read a Volume", cellA, res("get", "storage.ectobase.dev", "volumes", "", "t", "v"), authorizer.DecisionDeny},
		{"read a Secret", cellA, res("get", "", "secrets", "", "t", "s"), authorizer.DecisionDeny},
		{"impersonate a user", cellA, res("impersonate", "", "users", "", "", "x"), authorizer.DecisionDeny},
		{"impersonate a UID", cellA, res("impersonate", "authentication.k8s.io", "uids", "", "", "x"), authorizer.DecisionDeny},
		{"impersonate a service account", cellA, res("impersonate", "", "serviceaccounts", "", "ectobase-cells", "cell-b"), authorizer.DecisionDeny},
		{"impersonate-on (any variant)", cellA, res("impersonate-on:user-info:get", rt, "machineinstances", "", "t", "i"), authorizer.DecisionDeny},
		{"discovery", cellA, authorizer.AttributesRecord{Verb: "get", Path: "/apis/runtime.ectobase.dev/v1alpha1"}, authorizer.DecisionAllow},
		{"discovery root", cellA, authorizer.AttributesRecord{Verb: "get", Path: "/apis"}, authorizer.DecisionAllow},
		{"openapi", cellA, authorizer.AttributesRecord{Verb: "get", Path: "/openapi/v3"}, authorizer.DecisionAllow},
		{"discovery, posted", cellA, authorizer.AttributesRecord{Verb: "post", Path: "/apis"}, authorizer.DecisionDeny},
		{"another non-resource path", cellA, authorizer.AttributesRecord{Verb: "get", Path: "/metrics"}, authorizer.DecisionDeny},
		{"a path that only starts like discovery", cellA, authorizer.AttributesRecord{Verb: "get", Path: "/apisx"}, authorizer.DecisionDeny},
		{"another principal UID: own cell", cellA2, res("get", cp, "computecells", "", "", "cell-a"), authorizer.DecisionDeny},
		{"another principal UID: discovery", cellA2, authorizer.AttributesRecord{Verb: "get", Path: "/apis"}, authorizer.DecisionDeny},
		{"no UID", &user.DefaultInfo{Name: cellA.Name}, res("get", cp, "computecells", "", "", "cell-a"), authorizer.DecisionDeny},
		{"unknown cell (default)", unknown, res("get", cp, "computecells", "", "", "default"), authorizer.DecisionDeny},
		{"unbound cell", cellR, res("get", cp, "computecells", "", "", "cell-r"), authorizer.DecisionDeny},
		{"unregistered: get own cell", cellU, res("get", cp, "computecells", "", "", "cell-u"), authorizer.DecisionAllow},
		{"unregistered: status", cellU, res("update", cp, "computecells", "status", "", "cell-u"), authorizer.DecisionAllow},
		{"unregistered: own pool", cellU, res("get", cp, "machinepools", "", "", "pool-u"), authorizer.DecisionDeny},
		{"unregistered: machine classes", cellU, res("list", cp, "machineclasses", "", "", ""), authorizer.DecisionDeny},
		{"unregistered: grants", cellU, withLabel(res("list", rt, "machineinstances", "", "", ""), "runtime.ectobase.dev/pool=pool-u"), authorizer.DecisionDeny},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.a.User = tc.u
			got, why, _ := a.Authorize(context.Background(), tc.a)
			if got != tc.want {
				t.Fatalf("decision %v (%s), want %v", got, why, tc.want)
			}
		})
	}
}

func TestAuthorizeBeforeSync(t *testing.T) {
	a := centralcell.NewAuthorizer(centralcell.NewStaticIndex(false, []*computev1alpha1.ComputeCell{registeredCell("cell-a", "pool-a", "p1")},
		[]*computev1alpha1.MachinePool{boundPool("pool-a", "cell-a")}))
	u := &user.DefaultInfo{Name: "system:serviceaccount:ectobase-cells:cell-a", UID: "p1"}
	got, _, _ := a.Authorize(context.Background(), authorizer.AttributesRecord{User: u, Verb: "get", APIGroup: "compute.ectobase.dev",
		Resource: "computecells", Name: "cell-a", ResourceRequest: true})
	if got != authorizer.DecisionDeny {
		t.Fatalf("an unsynced replica decides %v", got)
	}
}
