// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// principalPrefix is the user name prefix of every cell principal: the
// ServiceAccounts of the cells' namespace.
const principalPrefix = "system:serviceaccount:" + computev1alpha1.CellNamespace + ":"

// PrincipalGroup is the group of the cells' namespace's ServiceAccounts,
// which the cells' coarse ClusterRole is bound to (plan A D-A3).
const PrincipalGroup = "system:serviceaccounts:" + computev1alpha1.CellNamespace

// CellOf returns the cell whose principal u is, and whether u is a cell
// principal at all. Any ServiceAccount of the cells' namespace is the
// principal of the cell named after it (spec §3.2); a name no cell has (or
// no cell may have, such as default) is still a principal, so it is
// denied, never passed to the delegated authorizer. So is any identity in
// PrincipalGroup, whatever its name (a certificate's O, an impersonated
// group, an OIDC group): kube-apiserver's RBAC grants that group the
// coarse rights, so it must not pass through; one whose name names no
// cell is the principal of none ("") and is denied everything.
func CellOf(u user.Info) (string, bool) {
	if u == nil {
		return "", false
	}
	if cell, ok := strings.CutPrefix(u.GetName(), principalPrefix); ok && cell != "" {
		return cell, true
	}
	return "", slices.Contains(u.GetGroups(), PrincipalGroup)
}

// UIDOf is the UID of u, the principal's ServiceAccount UID (forwarded by
// kube-apiserver as X-Remote-Uid; empty when it is not configured to).
func UIDOf(u user.Info) types.UID { return types.UID(u.GetUID()) }

// principalFrom returns the cell and UID of a cell principal's request
// (cell "": a principal of no cell, which the classification denies).
func principalFrom(ctx context.Context) (string, types.UID, bool) {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok {
		return "", "", false
	}
	cell, ok := CellOf(u)
	if !ok {
		return "", "", false
	}
	return cell, UIDOf(u), true
}
