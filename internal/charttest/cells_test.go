// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/charttest"
	"github.com/ectobase/ectobase/internal/trust"
)

// decode converts a rendered object into out.
func decode(t *testing.T, o *unstructured.Unstructured, out any) {
	t.Helper()
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, out); err != nil {
		t.Fatalf("%s %s: %v", o.GetKind(), o.GetName(), err)
	}
}

// findIn returns the object of kind, namespace and name, failing the test
// if there is none.
func findIn(t *testing.T, objs []*unstructured.Unstructured, kind, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	for _, o := range objs {
		if o.GetKind() == kind && o.GetNamespace() == namespace && o.GetName() == name {
			return o
		}
	}
	t.Fatalf("the render has no %s %s/%s", kind, namespace, name)
	return nil
}

// Central has the cells' namespace, the cells' shared ClusterRole (the
// coarse rights kube-apiserver checks before it proxies to central's
// ectobase apiserver, plan A D-A3), bound once to the cells' group, and
// the controller manager's rights to make each cell's objects there.
func TestCentralCells(t *testing.T) {
	objs := charttest.Render(t, chart)
	charttest.Find(t, objs, "Namespace", computev1alpha1.CellNamespace)

	var role rbacv1.ClusterRole
	decode(t, charttest.Find(t, objs, "ClusterRole", charttest.Release+"-cell"), &role)
	if want := centralcell.ClusterRoleRules(); !reflect.DeepEqual(role.Rules, want) {
		t.Errorf("ClusterRole %s-cell's rules\n%+v\nwant centralcell.ClusterRoleRules()\n%+v", charttest.Release, role.Rules, want)
	}

	// Exactly one binding of the cells' ClusterRole, to the cells' group
	// alone: no per-cell binding (A2–A3 review #4), and no other subject
	// that would make some other identity a member of central's principal
	// rules (A4 review I1).
	var bindings []rbacv1.ClusterRoleBinding
	for _, o := range objs {
		if o.GetKind() != "ClusterRoleBinding" {
			continue
		}
		var b rbacv1.ClusterRoleBinding
		decode(t, o, &b)
		if b.RoleRef.Name == charttest.Release+"-cell" {
			bindings = append(bindings, b)
		}
	}
	want := []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: computev1alpha1.CellsGroup}}
	if len(bindings) != 1 || bindings[0].RoleRef.Kind != "ClusterRole" || !reflect.DeepEqual(bindings[0].Subjects, want) {
		t.Errorf("the bindings of %s-cell are %+v, want one ClusterRoleBinding to the group %s", charttest.Release, bindings, computev1alpha1.CellsGroup)
	}

	cm := charttest.Release + "-controller-manager"
	rw := func(groups []string, resources []string, verbs ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: groups, Resources: resources, Verbs: verbs}
	}
	lease, rbac := []string{"coordination.k8s.io"}, []string{rbacv1.GroupName}
	for ns, wantRules := range map[string][]rbacv1.PolicyRule{
		computev1alpha1.CellNamespace: {
			rw(lease, []string{"leases"}, "get", "list", "watch", "create", "update", "patch", "delete"),
			rw(rbac, []string{"roles", "rolebindings"}, "get", "list", "watch", "create", "update", "delete"),
		},
	} {
		var r rbacv1.Role
		decode(t, findIn(t, objs, "Role", ns, cm), &r)
		if !reflect.DeepEqual(r.Rules, wantRules) {
			t.Errorf("Role %s/%s's rules\n%+v\nwant\n%+v", ns, cm, r.Rules, wantRules)
		}
		var b rbacv1.RoleBinding
		decode(t, findIn(t, objs, "RoleBinding", ns, cm), &b)
		wantSubjects := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: charttest.Namespace, Name: cm}}
		if b.RoleRef != (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: cm}) || !reflect.DeepEqual(b.Subjects, wantSubjects) {
			t.Errorf("RoleBinding %s/%s: roleRef %+v, subjects %+v", ns, cm, b.RoleRef, b.Subjects)
		}
	}
}

// The controller manager makes each cell's Roles and RoleBindings by
// holding their rights itself (Kubernetes' escalation prevention), never
// by escalate, bind or rights on ClusterRoleBindings.
func TestControllerManagerCannotEscalate(t *testing.T) {
	for role, rs := range rules(t, charttest.Render(t, chart)) {
		if !strings.HasSuffix(role, "-controller-manager") {
			continue
		}
		for _, r := range rs {
			verbs, resources := strs(r["verbs"]), strs(r["resources"])
			for _, v := range []string{"escalate", "bind", "impersonate"} {
				if slices.Contains(verbs, v) {
					t.Errorf("%s grants %s: %v", role, v, r)
				}
			}
			if slices.Contains(resources, "clusterrolebindings") || slices.Contains(resources, "clusterroles") {
				t.Errorf("%s grants rights on cluster RBAC: %v", role, r)
			}
			groups := strs(r["apiGroups"])
			if slices.Contains(groups, rbacv1.GroupName) && (slices.Contains(verbs, "*") || slices.Contains(resources, "*")) {
				t.Errorf("%s grants a wildcard on RBAC: %v", role, r)
			}
		}
	}
}

// Brokers no longer run in central, and the values of what they had for
// credentials before cell-join.sh are refused.
func TestCentralHasNoBrokers(t *testing.T) {
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"brokerAccess":          {[]string{"--set-json", `brokerAccess=["pool-b"]`}, "brokerAccess was removed: a cell's broker is the cell in central"},
		"credentialAgent":       {[]string{"-f", cellValues, "--set", "credentialAgent.image=x"}, "credentialAgent was removed"},
		"cell.central":          {[]string{"-f", cellValues, "--set", "cell.central.server=https://central:6443"}, "hack/cell-join.sh"},
		"brokerAccess in cells": {[]string{"-f", cellValues, "--set-json", `brokerAccess=["pool-b"]`}, "brokerAccess was removed"},
		"a broker in central":   {[]string{"--set-json", `brokers=[{"name":"pool-a","pool":"pool-a","cellKubeconfigSecret":"x"}]`}, "brokers run in their cell (apiserver.mode cell)"},
	} {
		if msg := charttest.RenderError(t, chart, tt.args...); !strings.Contains(msg, tt.want) {
			t.Errorf("%s: render error %q lacks %q", name, msg, tt.want)
		}
	}
	for _, o := range charttest.Render(t, chart) {
		if strings.Contains(o.GetName(), "broker") {
			t.Errorf("central renders %s %s", o.GetKind(), o.GetName())
		}
	}
}

// A cell runs one broker (cell-controllers plan A D-A10, D-A16).
func TestCellBroker(t *testing.T) {
	objs := charttest.Render(t, chart, "-f", cellValues)
	d := charttest.Find(t, objs, "Deployment", charttest.Release+"-broker")
	for _, o := range objs {
		if o.GetKind() == "Deployment" && strings.HasPrefix(o.GetName(), charttest.Release+"-broker-") {
			t.Errorf("a cell renders a second broker %s", o.GetName())
		}
	}

	bargs := charttest.ContainerArgs(t, d, "broker")
	for _, want := range []string{"--cell=cell-a",
		"--cell-kubeconfig=/etc/ectobase/cell-kubeconfig/kubeconfig"} {
		if !slices.Contains(bargs, want) {
			t.Errorf("broker args %q lack %s", bargs, want)
		}
	}

	// It keeps the cell's certificate for central in one Secret here, which
	// an operator made, and copies central's trust bundle into one ConfigMap,
	// which the chart makes, empty: it may read and update these two, and create
	// nothing.
	if auto, ok, _ := unstructured.NestedBool(d.Object, "spec", "template", "spec", "automountServiceAccountToken"); ok && !auto {
		t.Error("the broker's pod has no token for the Kubernetes it runs in")
	}
	var r rbacv1.Role
	decode(t, findIn(t, objs, "Role", charttest.Namespace, charttest.Release+"-broker"), &r)
	if want := []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{celljoin.SecretName}, Verbs: []string{"get", "update"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{trust.CellConfigMap}, Verbs: []string{"get", "update"}},
	}; !reflect.DeepEqual(r.Rules, want) {
		t.Errorf("the broker's Role is %+v, want %+v", r.Rules, want)
	}
	bundle := findIn(t, objs, "ConfigMap", charttest.Namespace, trust.CellConfigMap)
	if _, ok := bundle.Object["data"]; ok {
		t.Error("an upgrade would take the bundle back that the broker wrote")
	}
	apiserver := charttest.Find(t, objs, "Deployment", charttest.Release+"-apiserver")
	if at := "/etc/ectobase/central-trust/" + trust.KeyProviderCA; !slices.Contains(charttest.ContainerArgs(t, apiserver, "apiserver"), "--provider-client-ca-file="+at) {
		t.Errorf("the cell-apiserver does not read %s", at)
	}
	var b rbacv1.RoleBinding
	decode(t, findIn(t, objs, "RoleBinding", charttest.Namespace, charttest.Release+"-broker"), &b)
	account := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: charttest.Namespace, Name: charttest.Release + "-broker"}}
	if b.RoleRef.Name != r.Name || !reflect.DeepEqual(b.Subjects, account) {
		t.Errorf("the broker's RoleBinding is %+v to %+v", b.RoleRef, b.Subjects)
	}
}

// The policy on the cells' heartbeat Leases fails closed, denies, and covers the cells'
// namespace and identities by the names that the code has for them. What it admits is
// internal/controllers/cell's test.
func TestCellLeasePolicy(t *testing.T) {
	objs := charttest.Render(t, chart)
	var p admissionregistrationv1.ValidatingAdmissionPolicy
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicy", "ectobase-cell-leases"), &p)
	if p.Spec.FailurePolicy == nil || *p.Spec.FailurePolicy != admissionregistrationv1.Fail {
		t.Errorf("failurePolicy %v, want Fail", p.Spec.FailurePolicy)
	}
	if c := p.Spec.MatchConditions; len(c) != 1 || !strings.Contains(c[0].Expression, "'"+computev1alpha1.CellsGroup+"'") {
		t.Errorf("matchConditions %+v, want the cells' group %s", c, computev1alpha1.CellsGroup)
	}
	var b admissionregistrationv1.ValidatingAdmissionPolicyBinding
	decode(t, charttest.Find(t, objs, "ValidatingAdmissionPolicyBinding", "ectobase-cell-leases"), &b)
	if got := b.Spec.MatchResources.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; got != computev1alpha1.CellNamespace {
		t.Errorf("the policy covers namespace %q, want the cells' %s", got, computev1alpha1.CellNamespace)
	}
	if b.Spec.PolicyName != p.Name || !slices.Equal(b.Spec.ValidationActions, []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}) {
		t.Errorf("binding %+v, want it to deny by %s", b.Spec, p.Name)
	}
}
