// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// principalPrefix is the user name prefix of every cell principal: the
// ServiceAccounts of the cells' namespace.
const principalPrefix = "system:serviceaccount:" + computev1alpha1.CellNamespace + ":"

// CellOf returns the cell whose principal u is: any ServiceAccount of the
// cells' namespace is the principal of the cell named after it (spec §3.2).
// A name no cell has (or no cell may have, such as default) is still a
// principal, so it is denied, never passed to the delegated authorizer.
func CellOf(u user.Info) (string, bool) {
	if u == nil {
		return "", false
	}
	cell, ok := strings.CutPrefix(u.GetName(), principalPrefix)
	if !ok || cell == "" {
		return "", false
	}
	return cell, true
}

// UIDOf is the UID of u, the principal's ServiceAccount UID (forwarded by
// kube-apiserver as X-Remote-Uid; empty when it is not configured to).
func UIDOf(u user.Info) types.UID { return types.UID(u.GetUID()) }

// principalFrom returns the cell and UID of a cell principal's request.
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
