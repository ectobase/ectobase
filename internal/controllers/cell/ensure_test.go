// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// ensure puts drifted objects back: a Role's rules and a binding's subject by
// update, a binding that names another role by replacement (roleRef is
// immutable), and any object of an earlier cell of the same name (another cell
// UID) by replacement, the Lease especially.
func TestEnsureRestoresDrift(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c2"}}
	earlier := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}}
	var seed []client.Object
	for _, o := range Objects(cc) {
		switch o := o.(type) {
		case *rbacv1.Role:
			if o.Name == HeartbeatRoleName("cell-a") {
				o.Rules[0].Verbs = []string{"*"} // drifted rules
			}
		case *rbacv1.RoleBinding:
			if o.Name == HeartbeatRoleName("cell-a") {
				o.RoleRef.Name = "another-role" // drifted roleRef
			}
		}
		seed = append(seed, o)
	}
	// The Lease of an earlier cell of the same name survived.
	for i, o := range Objects(earlier) {
		if lease, ok := o.(*coordinationv1.Lease); ok {
			seed[i] = lease
		}
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(seed...).Build()
	if err := ensure(ctx, c, Objects(cc)); err != nil {
		t.Fatal(err)
	}
	role := &rbacv1.Role{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: HeartbeatRoleName("cell-a")}, role); err != nil ||
		len(role.Rules[0].Verbs) != 3 {
		t.Fatalf("heartbeat role %+v, %v", role.Rules, err)
	}
	rb := &rbacv1.RoleBinding{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: HeartbeatRoleName("cell-a")}, rb); err != nil ||
		rb.RoleRef.Name != HeartbeatRoleName("cell-a") {
		t.Fatalf("heartbeat binding %+v, %v", rb.RoleRef, err)
	}
	lease := &coordinationv1.Lease{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName("cell-a")}, lease); err != nil ||
		lease.Labels[LabelCellUID] != "c2" || lease.OwnerReferences[0].UID != "c2" {
		t.Fatalf("lease %+v, %v", lease.ObjectMeta, err)
	}
	// A new number: the earlier certificate renews nothing any more, and the
	// Lease stays.
	cc.Spec.CredentialGeneration++
	if err := ensure(ctx, c, Objects(cc)); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(rb), rb); err != nil || len(rb.Subjects) != 1 || rb.Subjects[0].Name != "ectobase:cell:cell-a:c2:1" {
		t.Fatalf("heartbeat binding %+v, %v", rb.Subjects, err)
	}
	uid := lease.UID
	if err := c.Get(ctx, client.ObjectKeyFromObject(lease), lease); err != nil || lease.UID != uid {
		t.Fatalf("lease %+v, %v", lease.ObjectMeta, err)
	}
}
