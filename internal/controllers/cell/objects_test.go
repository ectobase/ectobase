// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"reflect"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

func TestObjectsOfACell(t *testing.T) {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}}
	objs := cell.Objects(cc)
	byKind := map[string][]client.Object{}
	for _, o := range objs {
		k := reflect.TypeOf(o).Elem().Name()
		byKind[k] = append(byKind[k], o)
		if o.GetLabels()["compute.ectobase.dev/cell"] != "cell-a" || o.GetLabels()["compute.ectobase.dev/cell-uid"] != "c1" ||
			o.GetLabels()["app.kubernetes.io/managed-by"] != "ectobase-cell" {
			t.Errorf("%s %s labels %v", k, o.GetName(), o.GetLabels())
		}
		// Bound to the cell by UID, without blocking its deletion: the
		// finalizer orders that.
		if refs := o.GetOwnerReferences(); len(refs) != 1 || refs[0].Kind != "ComputeCell" || refs[0].APIVersion != "compute.ectobase.dev/v1alpha1" ||
			refs[0].Name != "cell-a" || refs[0].UID != "c1" || refs[0].BlockOwnerDeletion == nil || *refs[0].BlockOwnerDeletion ||
			(refs[0].Controller != nil && *refs[0].Controller) {
			t.Errorf("%s %s owner references %+v", k, o.GetName(), refs)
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
	if len(byKind["ClusterRoleBinding"]) != 0 {
		t.Fatal("a cell has no ClusterRoleBinding of its own: the chart binds the shared ClusterRole to the cells' namespace")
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
