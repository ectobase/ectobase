// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package charttest_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/charttest"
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

// Central has the cells' namespaces, the cells' shared ClusterRole (the
// coarse rights kube-apiserver checks before it proxies to central's
// ectobase apiserver, plan A D-A3), bound once to the cells' group, and
// the controller manager's rights to make each cell's objects there.
func TestCentralCells(t *testing.T) {
	objs := charttest.Render(t, chart)
	for _, ns := range []string{computev1alpha1.CellNamespace, computev1alpha1.CellAgentNamespace} {
		charttest.Find(t, objs, "Namespace", ns)
	}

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
	want := []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: centralcell.PrincipalGroup}}
	if len(bindings) != 1 || bindings[0].RoleRef.Kind != "ClusterRole" || !reflect.DeepEqual(bindings[0].Subjects, want) {
		t.Errorf("the bindings of %s-cell are %+v, want one ClusterRoleBinding to the group %s", charttest.Release, bindings, centralcell.PrincipalGroup)
	}
	if centralcell.PrincipalGroup != "system:serviceaccounts:ectobase-cells" {
		t.Errorf("the cells' group is %q", centralcell.PrincipalGroup)
	}

	cm := charttest.Release + "-controller-manager"
	rw := func(groups []string, resources []string, verbs ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: groups, Resources: resources, Verbs: verbs}
	}
	core, lease, rbac := []string{""}, []string{"coordination.k8s.io"}, []string{rbacv1.GroupName}
	for ns, wantRules := range map[string][]rbacv1.PolicyRule{
		computev1alpha1.CellNamespace: {
			rw(core, []string{"serviceaccounts"}, "get", "list", "watch", "create", "delete"),
			rw(lease, []string{"leases"}, "get", "list", "watch", "create", "update", "patch", "delete"),
			rw(rbac, []string{"roles", "rolebindings"}, "get", "list", "watch", "create", "update", "delete"),
			rw(core, []string{"serviceaccounts/token"}, "create"),
		},
		computev1alpha1.CellAgentNamespace: {
			rw(core, []string{"serviceaccounts"}, "get", "list", "watch", "create", "delete"),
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

// Brokers no longer run in central, nor reach it as a central
// ServiceAccount: a cell's broker is its cell principal.
func TestCentralHasNoBrokers(t *testing.T) {
	for name, tt := range map[string]struct {
		args []string
		want string
	}{
		"brokerAccess":          {[]string{"--set-json", `brokerAccess=["pool-b"]`}, "brokerAccess was removed: a cell's broker is its cell principal (ectobase-cells/<cell>)"},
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
