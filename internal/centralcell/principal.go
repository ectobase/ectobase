// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"slices"

	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// CellOf returns the cell whose principal u is, and whether u is a cell
// principal at all: any user with a name of the form of a cell's
// (computev1alpha1.CellUserName), also if no cell has it now, so that it is
// denied, never passed to the delegated authorizer. So is any identity in
// computev1alpha1.CellsGroup, whatever its name (an impersonated group, an
// OIDC group): kube-apiserver's RBAC grants that group the coarse rights, so
// it must not pass through; one whose name names no cell is the principal of
// none ("") and is denied everything.
func CellOf(u user.Info) (string, bool) {
	if u == nil {
		return "", false
	}
	if cell, ok := computev1alpha1.CellOfUser(u.GetName()); ok {
		return cell, true
	}
	return "", slices.Contains(u.GetGroups(), computev1alpha1.CellsGroup)
}

// principalFrom returns the cell and the user name of a cell principal's
// request (cell "": a principal of no cell, which the classification denies).
func principalFrom(ctx context.Context) (cell, name string, ok bool) {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok {
		return "", "", false
	}
	if cell, ok = CellOf(u); !ok {
		return "", "", false
	}
	return cell, u.GetName(), true
}
