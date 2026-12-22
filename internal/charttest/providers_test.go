// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"slices"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/charttest"
)

// Central has the providers' namespace and a ClusterRole per kind of
// provider, bound by no one here and without the rights only a provider's
// own chart can name: Leases, Secrets, and any object's creation but
// Events'. A cell has none of it.
func TestCentralProviders(t *testing.T) {
	objs := charttest.Render(t, chart)
	charttest.Find(t, objs, "Namespace", runtimev1alpha1.ProviderNamespace)
	roles := []string{"ectobase-volume-provider", "ectobase-network-provider"}
	for _, name := range roles {
		var role rbacv1.ClusterRole
		decode(t, charttest.Find(t, objs, "ClusterRole", name), &role)
		for _, r := range role.Rules {
			if slices.Contains(r.Resources, "leases") || slices.Contains(r.Resources, "secrets") {
				t.Errorf("ClusterRole %s grants %v", name, r)
			}
			for _, v := range r.Verbs {
				if !slices.Contains([]string{"get", "list", "watch", "patch", "update"}, v) && !slices.Equal(r.Resources, []string{"events"}) {
					t.Errorf("ClusterRole %s grants %s on %v", name, v, r.Resources)
				}
			}
		}
	}
	for _, o := range objs {
		if k := o.GetKind(); k != "ClusterRoleBinding" && k != "RoleBinding" {
			continue
		}
		var b rbacv1.ClusterRoleBinding
		decode(t, o, &b)
		if slices.Contains(roles, b.RoleRef.Name) {
			t.Errorf("%s %s binds %s: a provider's own chart does", o.GetKind(), o.GetName(), b.RoleRef.Name)
		}
	}
	for _, o := range charttest.Render(t, chart, "-f", cellValues) {
		if o.GetName() == runtimev1alpha1.ProviderNamespace || slices.Contains(roles, o.GetName()) || o.GetKind() == "ValidatingAdmissionPolicy" {
			t.Errorf("a cell has central's %s %s", o.GetKind(), o.GetName())
		}
	}
}

// The provider Lease policy fails closed and covers the namespace the
// controller manager reads the provider Leases in, whatever it is. What it
// admits is cmd/ectobase-apiserver's test.
func TestProviderLeasePolicy(t *testing.T) {
	objs := charttest.Render(t, chart, "--set", "controllerManager.flags.provider-lease-namespace=leases-here")
	var p admissionregistrationv1.ValidatingAdmissionPolicy
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicy", "ectobase-provider-leases"), &p)
	if p.Spec.FailurePolicy == nil || *p.Spec.FailurePolicy != admissionregistrationv1.Fail {
		t.Errorf("failurePolicy %v, want Fail", p.Spec.FailurePolicy)
	}
	var b admissionregistrationv1.ValidatingAdmissionPolicyBinding
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicyBinding", "ectobase-provider-leases"), &b)
	if got := b.Spec.MatchResources.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; got != "leases-here" {
		t.Errorf("the policy covers namespace %q, want the controller manager's provider Lease namespace", got)
	}
	if b.Spec.PolicyName != p.Name || !slices.Equal(b.Spec.ValidationActions, []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}) {
		t.Errorf("binding %+v, want it to deny by %s", b.Spec, p.Name)
	}
}
