// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package policy is the cell-apiserver's compiled group policy (cell-apiserver
// spec §4.3, without the Host authorizer, which plan B adds ahead of it).
package policy

import (
	"context"
	"slices"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// The cell's identity groups (spec §4.1).
const (
	GroupHypervisors     = "ectobase:hypervisors"
	GroupCellControllers = "ectobase:cell-controllers"
	GroupCellAdmins      = "ectobase:cell-admins"
)

// healthPaths are the only paths anonymous requests reach (spec §3.5).
var healthPaths = []string{"/livez", "/readyz", "/healthz"}

// HealthPaths returns a copy of the paths anonymous requests reach.
func HealthPaths() []string { return slices.Clone(healthPaths) }

// Authorizer returns the group policy. A hypervisor gets nothing from it:
// its rules are the Host authorizer's, and a certificate that is both a
// hypervisor and anything else is no cell admin or controller.
func Authorizer() authorizer.Authorizer { return authorizer.AuthorizerFunc(authorize) }

func authorize(_ context.Context, a authorizer.Attributes) (authorizer.Decision, string, error) {
	u := a.GetUser()
	if u == nil {
		return authorizer.DecisionNoOpinion, "", nil
	}
	groups := u.GetGroups()
	switch {
	case strings.HasPrefix(a.GetVerb(), "impersonate"):
		// No impersonation in the cell, admins included (spec §4.3): it would
		// bypass the kit's reserved-identity guard and the §4.1 rejections,
		// which see only the authenticated identity. Covers impersonate,
		// impersonate:<mode> and impersonate-on:<mode>:<verb>.
		return authorizer.DecisionDeny, "impersonation is not allowed in a cell", nil
	case u.GetName() == user.Anonymous:
		if !a.IsResourceRequest() && a.GetVerb() == "get" && slices.Contains(healthPaths, a.GetPath()) {
			return authorizer.DecisionAllow, "", nil
		}
		return authorizer.DecisionNoOpinion, "", nil
	case !a.IsResourceRequest() && a.GetVerb() == "get" && slices.Contains(groups, user.AllAuthenticated) && discovery(a.GetPath()):
		return authorizer.DecisionAllow, "", nil
	case slices.Contains(groups, GroupHypervisors):
		return authorizer.DecisionNoOpinion, "", nil
	case slices.Contains(groups, GroupCellAdmins):
		return authorizer.DecisionAllow, "", nil
	case slices.Contains(groups, GroupCellControllers) && a.IsResourceRequest() &&
		(a.GetAPIGroup() == runtimev1alpha1.SchemeGroupVersion.Group ||
			(a.GetAPIGroup() == coordinationv1.GroupName && a.GetResource() == "leases")):
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionNoOpinion, "", nil
}

// discovery reports whether p is a discovery, version or OpenAPI path.
func discovery(p string) bool {
	return p == "/api" || p == "/apis" || p == "/version" || strings.HasPrefix(p, "/api/") ||
		strings.HasPrefix(p, "/apis/") || strings.HasPrefix(p, "/openapi/")
}
