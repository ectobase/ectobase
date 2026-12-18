// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cell is the CellReconciler (cell-controllers spec §3, §4): per
// ComputeCell, the cell's Kubernetes objects, its finalizer and retirement,
// and the conditions central writes.
package cell

import (
	"context"
	"fmt"
	"reflect"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

const (
	// LabelCell names the cell a per-cell object belongs to.
	LabelCell = "compute.ectobase.dev/cell"
	// managedBy is the app.kubernetes.io/managed-by of every per-cell object.
	managedBy = "ectobase-cell"
)

// HeartbeatRoleName and TokenRoleName name the cell's Roles (and their
// RoleBindings) in computev1alpha1.CellNamespace; ClusterRoleBindingName
// its binding to the cells' shared ClusterRole.
func HeartbeatRoleName(cell string) string      { return "cell-" + cell + "-heartbeat" }
func TokenRoleName(cell string) string          { return "cell-" + cell + "-token" }
func ClusterRoleBindingName(cell string) string { return "ectobase-cell-" + cell }

// Objects are the Kubernetes objects of cell (plan A D-A4), in the order
// they are created: its principal (ServiceAccount ectobase-cells/<cell>),
// its credential agent's ServiceAccount (ectobase-cell-agents/<cell>), its
// heartbeat Lease (ectobase-cells/cell-<cell>, no holder), the Role and
// RoleBinding that let the principal renew that Lease only, the Role and
// RoleBinding that let the agent mint the principal's tokens only, and the
// principal's ClusterRoleBinding to clusterRole, the cells' shared one.
func Objects(cell, clusterRole string) []client.Object {
	ns, agents := computev1alpha1.CellNamespace, computev1alpha1.CellAgentNamespace
	meta := func(namespace, name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: map[string]string{
			LabelCell: cell, "app.kubernetes.io/managed-by": managedBy,
		}}
	}
	principal := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: ns, Name: cell}
	agent := rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: agents, Name: cell}
	lease := computev1alpha1.CellLeaseName(cell)
	return []client.Object{
		&corev1.ServiceAccount{ObjectMeta: meta(ns, cell)},
		&corev1.ServiceAccount{ObjectMeta: meta(agents, cell)},
		&coordinationv1.Lease{ObjectMeta: meta(ns, lease)},
		&rbacv1.Role{ObjectMeta: meta(ns, HeartbeatRoleName(cell)), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{coordinationv1.GroupName}, Resources: []string{"leases"}, ResourceNames: []string{lease},
			Verbs: []string{"get", "update", "patch"},
		}}},
		&rbacv1.RoleBinding{
			ObjectMeta: meta(ns, HeartbeatRoleName(cell)),
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: HeartbeatRoleName(cell)},
			Subjects:   []rbacv1.Subject{principal},
		},
		&rbacv1.Role{ObjectMeta: meta(ns, TokenRoleName(cell)), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"serviceaccounts/token"}, ResourceNames: []string{cell},
			Verbs: []string{"create"},
		}}},
		&rbacv1.RoleBinding{
			ObjectMeta: meta(ns, TokenRoleName(cell)),
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: TokenRoleName(cell)},
			Subjects:   []rbacv1.Subject{agent},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: meta("", ClusterRoleBindingName(cell)),
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: clusterRole},
			Subjects:   []rbacv1.Subject{principal},
		},
	}
}

// ensure creates the objects that are missing and puts the rules and
// subjects of the RBAC objects back where they drifted (a binding that
// names another role is recreated: its roleRef is immutable). It reads
// through c (the manager's cache), so a pass that finds everything in
// place writes nothing. It never updates an existing ServiceAccount or
// Lease: a recreated principal is a new principal, and the Lease's holder
// and renewals are the cell's.
func ensure(ctx context.Context, c client.Client, objs []client.Object) error {
	for _, want := range objs {
		key := client.ObjectKeyFromObject(want)
		have := want.DeepCopyObject().(client.Object)
		if err := c.Get(ctx, key, have); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("reading %T %s: %w", want, key, err)
			}
			if err := c.Create(ctx, want.DeepCopyObject().(client.Object)); err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("creating %T %s: %w", want, key, err)
			}
			continue
		}
		switch restore(have, want) {
		case unchanged:
		case updated:
			if err := c.Update(ctx, have); err != nil {
				return fmt.Errorf("restoring %T %s: %w", want, key, err)
			}
		case replaced:
			uid := have.GetUID()
			if err := c.Delete(ctx, have, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("replacing %T %s: %w", want, key, err)
			}
			if err := c.Create(ctx, want.DeepCopyObject().(client.Object)); err != nil {
				return fmt.Errorf("replacing %T %s: %w", want, key, err)
			}
		}
	}
	return nil
}

// drift is what restore did to an existing object.
type drift int

const (
	unchanged drift = iota
	updated         // have carries want's rules or subjects now
	replaced        // a binding names another role: it must be recreated
)

// restore copies want's rules and subjects onto have. ServiceAccounts and
// Leases are kept as they are.
func restore(have, want client.Object) drift {
	switch h := have.(type) {
	case *rbacv1.Role:
		w := want.(*rbacv1.Role)
		if reflect.DeepEqual(h.Rules, w.Rules) {
			return unchanged
		}
		h.Rules = w.Rules
	case *rbacv1.RoleBinding:
		w := want.(*rbacv1.RoleBinding)
		switch {
		case h.RoleRef != w.RoleRef:
			return replaced
		case reflect.DeepEqual(h.Subjects, w.Subjects):
			return unchanged
		}
		h.Subjects = w.Subjects
	case *rbacv1.ClusterRoleBinding:
		w := want.(*rbacv1.ClusterRoleBinding)
		switch {
		case h.RoleRef != w.RoleRef:
			return replaced
		case reflect.DeepEqual(h.Subjects, w.Subjects):
			return unchanged
		}
		h.Subjects = w.Subjects
	default:
		return unchanged
	}
	return updated
}

// remove deletes every object of cell (Objects); those already gone are
// skipped.
func remove(ctx context.Context, c client.Client, cell string) error {
	for _, obj := range Objects(cell, "") {
		if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("deleting %T %s: %w", obj, client.ObjectKeyFromObject(obj), err)
		}
	}
	return nil
}
