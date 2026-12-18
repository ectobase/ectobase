// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"reflect"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestObjectsOfACell(t *testing.T) {
	objs := cell.Objects("cell-a", "ectobase-cell")
	byKind := map[string][]client.Object{}
	for _, o := range objs {
		k := reflect.TypeOf(o).Elem().Name()
		byKind[k] = append(byKind[k], o)
		if o.GetLabels()["compute.ectobase.dev/cell"] != "cell-a" || o.GetLabels()["app.kubernetes.io/managed-by"] != "ectobase-cell" {
			t.Errorf("%s %s labels %v", k, o.GetName(), o.GetLabels())
		}
	}
	sa := byKind["ServiceAccount"]
	if len(sa) != 2 || sa[0].GetNamespace() != "ectobase-cells" || sa[0].GetName() != "cell-a" ||
		sa[1].GetNamespace() != "ectobase-cell-agents" || sa[1].GetName() != "cell-a" {
		t.Fatalf("service accounts %v", sa)
	}
	var heartbeat *rbacv1.Role
	for _, r := range byKind["Role"] {
		if r.GetName() == "cell-cell-a-heartbeat" {
			heartbeat = r.(*rbacv1.Role)
		}
	}
	want := []rbacv1.PolicyRule{{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, ResourceNames: []string{"cell-cell-a"}, Verbs: []string{"get", "update", "patch"}}}
	if heartbeat == nil || !reflect.DeepEqual(heartbeat.Rules, want) {
		t.Fatalf("heartbeat role %+v", heartbeat)
	}
	lease := byKind["Lease"][0].(*coordinationv1.Lease)
	if lease.Namespace != "ectobase-cells" || lease.Name != "cell-cell-a" || lease.Spec.HolderIdentity != nil {
		t.Fatalf("lease %+v", lease)
	}
	crb := byKind["ClusterRoleBinding"][0].(*rbacv1.ClusterRoleBinding)
	if crb.Name != "ectobase-cell-cell-a" || crb.RoleRef.Name != "ectobase-cell" || crb.Subjects[0].Namespace != "ectobase-cells" || crb.Subjects[0].Name != "cell-a" {
		t.Fatalf("cluster role binding %+v", crb)
	}
	// The agent may only mint the cell's tokens.
	var token *rbacv1.Role
	for _, r := range byKind["Role"] {
		if r.GetName() == "cell-cell-a-token" {
			token = r.(*rbacv1.Role)
		}
	}
	if token == nil || token.Namespace != "ectobase-cells" || !reflect.DeepEqual(token.Rules, []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"serviceaccounts/token"}, ResourceNames: []string{"cell-a"}, Verbs: []string{"create"},
	}}) {
		t.Fatalf("token role %+v", token)
	}
	bindings := map[string]*rbacv1.RoleBinding{}
	for _, b := range byKind["RoleBinding"] {
		bindings[b.GetName()] = b.(*rbacv1.RoleBinding)
	}
	if b := bindings["cell-cell-a-heartbeat"]; b == nil || b.RoleRef.Name != "cell-cell-a-heartbeat" ||
		b.Subjects[0].Namespace != "ectobase-cells" || b.Subjects[0].Name != "cell-a" {
		t.Fatalf("heartbeat binding %+v", b)
	}
	if b := bindings["cell-cell-a-token"]; b == nil || b.RoleRef.Name != "cell-cell-a-token" ||
		b.Subjects[0].Namespace != "ectobase-cell-agents" || b.Subjects[0].Name != "cell-a" {
		t.Fatalf("token binding %+v", b)
	}
}
