// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"context"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

func TestAuthorize(t *testing.T) {
	admin := &user.DefaultInfo{Name: "op", Groups: []string{GroupCellAdmins, user.AllAuthenticated}}
	broker := &user.DefaultInfo{Name: "ectobase:broker", Groups: []string{GroupCellControllers, user.AllAuthenticated}}
	host := &user.DefaultInfo{Name: "system:hypervisor:a", Groups: []string{GroupHypervisors, user.AllAuthenticated}}
	mixed := &user.DefaultInfo{Name: "system:hypervisor:a", Groups: []string{GroupHypervisors, GroupCellAdmins, user.AllAuthenticated}}
	nobody := &user.DefaultInfo{Name: "nobody", Groups: []string{user.AllAuthenticated}}
	anon := &user.DefaultInfo{Name: user.Anonymous, Groups: []string{user.AllUnauthenticated}}
	res := func(u user.Info, verb, group, resource string) authorizer.AttributesRecord {
		return authorizer.AttributesRecord{User: u, Verb: verb, APIGroup: group, Resource: resource, ResourceRequest: true}
	}
	path := func(u user.Info, verb, p string) authorizer.AttributesRecord {
		return authorizer.AttributesRecord{User: u, Verb: verb, Path: p}
	}
	for name, tc := range map[string]struct {
		a    authorizer.AttributesRecord
		want authorizer.Decision
	}{
		"admin anything":                 {res(admin, "delete", "coordination.k8s.io", "leases"), authorizer.DecisionAllow},
		"broker runtime":                 {res(broker, "patch", "runtime.ectobase.dev", "machineinstances"), authorizer.DecisionAllow},
		"broker leases":                  {res(broker, "update", "coordination.k8s.io", "leases"), authorizer.DecisionAllow},
		"broker other group":             {res(broker, "get", "", "secrets"), authorizer.DecisionNoOpinion},
		"hypervisor runtime (TEMPORARY)": {res(host, "get", "runtime.ectobase.dev", "machineinstances"), authorizer.DecisionAllow},
		"hypervisor+admin is no admin":   {res(mixed, "delete", "coordination.k8s.io", "leases"), authorizer.DecisionNoOpinion},
		"authenticated discovery":        {path(nobody, "get", "/apis"), authorizer.DecisionAllow},
		"authenticated group disc.":      {path(nobody, "get", "/apis/runtime.ectobase.dev/v1alpha1"), authorizer.DecisionAllow},
		"authenticated openapi":          {path(nobody, "get", "/openapi/v3"), authorizer.DecisionAllow},
		"authenticated version":          {path(nobody, "get", "/version"), authorizer.DecisionAllow},
		"authenticated resources":        {res(nobody, "list", "runtime.ectobase.dev", "hosts"), authorizer.DecisionNoOpinion},
		"anonymous readyz":               {path(anon, "get", "/readyz"), authorizer.DecisionAllow},
		"anonymous livez":                {path(anon, "get", "/livez"), authorizer.DecisionAllow},
		"anonymous healthz":              {path(anon, "get", "/healthz"), authorizer.DecisionAllow},
		"anonymous readyz sub-check":     {path(anon, "get", "/readyz/etcd"), authorizer.DecisionNoOpinion},
		"anonymous post readyz":          {path(anon, "post", "/readyz"), authorizer.DecisionNoOpinion},
		"anonymous discovery":            {path(anon, "get", "/apis"), authorizer.DecisionNoOpinion},
	} {
		t.Run(name, func(t *testing.T) {
			got, _, err := Authorizer().Authorize(context.Background(), tc.a)
			if err != nil || got != tc.want {
				t.Fatalf("got %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}
