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
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{CredentialGeneration: 2}}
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
		t.Fatal("a cell has no ClusterRoleBinding of its own: the chart binds the shared ClusterRole to the cells' group")
	}
	bindings := map[string]*rbacv1.RoleBinding{}
	for _, b := range byKind["RoleBinding"] {
		bindings[b.GetName()] = b.(*rbacv1.RoleBinding)
	}
	if b := bindings["cell-cell-a-heartbeat"]; b == nil || b.RoleRef.Name != "cell-cell-a-heartbeat" ||
		!reflect.DeepEqual(b.Subjects, []rbacv1.Subject{{APIGroup: "rbac.authorization.k8s.io", Kind: "User", Name: "ectobase:cell:cell-a:c1:2"}}) {
		t.Fatalf("heartbeat binding %+v", b)
	}
}
