// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// ensure puts drifted objects back: a Role's rules by update, a binding
// that names another role by replacement (roleRef is immutable), and any
// object of an earlier cell of the same name (another cell UID) by
// replacement, the principal's ServiceAccount especially.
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
			if o.Name == TokenRoleName("cell-a") {
				o.RoleRef.Name = "another-role" // drifted roleRef
			}
		}
		seed = append(seed, o)
	}
	// The principal of an earlier cell of the same name survived.
	for i, o := range Objects(earlier) {
		if sa, ok := o.(*corev1.ServiceAccount); ok && sa.Namespace == computev1alpha1.CellNamespace {
			seed[i] = sa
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
	if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: TokenRoleName("cell-a")}, rb); err != nil ||
		rb.RoleRef.Name != TokenRoleName("cell-a") {
		t.Fatalf("token binding %+v, %v", rb.RoleRef, err)
	}
	sa := &corev1.ServiceAccount{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: "cell-a"}, sa); err != nil ||
		sa.Labels[LabelCellUID] != "c2" || sa.OwnerReferences[0].UID != "c2" {
		t.Fatalf("principal %+v, %v", sa.ObjectMeta, err)
	}
	// A second pass finds everything in place.
	if err := ensure(ctx, c, Objects(cc)); err != nil {
		t.Fatal(err)
	}
}
