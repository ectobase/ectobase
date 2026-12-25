// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package policy is the cell-apiserver's compiled authorization (cell-apiserver
// spec §4.3): the static Host authorizer ahead of the group policy.
package policy

import (
	"context"
	"slices"
	"strings"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// healthPaths are the only paths anonymous requests reach (spec §3.5).
var healthPaths = []string{"/livez", "/readyz", "/healthz"}

// HealthPaths returns a copy of the paths anonymous requests reach.
func HealthPaths() []string { return slices.Clone(healthPaths) }

// Options are the policy's settings.
type Options struct {
	// HostLeaseNamespace holds the hosts' Leases; a host reaches only its
	// own Lease, there.
	HostLeaseNamespace string
}

// Authorizer returns the cell's authorization chain (spec §4.3): the
// impersonation denial, anonymous health checks, discovery for every
// authenticated identity, the Host authorizer for hypervisors (static
// rules, hypervisor.go), the permission matrix for the three controller
// identities (cell-controllers spec §5.3, controllers.go), the static rules of
// the providers (provider.go), then the cell admins and the cell viewers;
// anything else is denied.
// A certificate that is both a hypervisor, controller or provider and
// anything else, or carries a controller group (or the retired one) or the
// providers' without being that identity, is no cell admin, controller or provider
// (authentication rejects it; the policy denies it too).
func Authorizer(o Options) authorizer.Authorizer {
	return authorizer.AuthorizerFunc(func(_ context.Context, a authorizer.Attributes) (authorizer.Decision, string, error) {
		return authorize(o, a)
	})
}

func authorize(o Options, a authorizer.Attributes) (authorizer.Decision, string, error) {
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
		host, ok := Hypervisor(u)
		if !ok || slices.ContainsFunc(groups, func(g string) bool { return g != GroupHypervisors && g != user.AllAuthenticated }) {
			return authorizer.DecisionDeny, "not a well-formed hypervisor identity", nil
		}
		return hypervisor(o, host, a)
	case claimsController(u):
		// The permission matrix (cell-controllers spec §5.3, controllers.go).
		// A user with a controller group or the retired one that is no
		// well-formed controller identity (CN its one controller group,
		// nothing else) is rejected at authentication; the policy denies it
		// too, before the admin case, so it is never taken for an admin.
		id, _ := ControllerIdentity(u)
		if id == "" {
			return authorizer.DecisionDeny, "not a well-formed controller identity", nil
		}
		return controllers(o, id, a)
	case slices.Contains(groups, GroupCellProviders):
		// As a controller: a malformed provider is never taken for an admin.
		p, ok, _ := ProviderIdentity(u)
		if !ok {
			return authorizer.DecisionDeny, "not a well-formed provider identity", nil
		}
		return provider(p, a)
	case slices.Contains(groups, GroupCellAdmins):
		return authorizer.DecisionAllow, "", nil
	case slices.Contains(groups, GroupCellViewers):
		return viewer(a)
	}
	return authorizer.DecisionNoOpinion, "", nil
}

// viewer is the policy for GroupCellViewers.
func viewer(a authorizer.Attributes) (authorizer.Decision, string, error) {
	switch {
	case !a.IsResourceRequest():
		if a.GetVerb() == "get" && (a.GetPath() == "/metrics" || slices.Contains(healthPaths, a.GetPath())) {
			return authorizer.DecisionAllow, "", nil
		}
	case !slices.Contains([]string{"get", "list", "watch"}, a.GetVerb()):
	case a.GetResource() == "volumeattachments" || a.GetResource() == "*":
		return authorizer.DecisionDeny, "a VolumeAttachment holds credentials of its volume", nil
	default:
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionNoOpinion, "", nil
}

// claimsController reports whether u carries a controller group or the
// retired one (ControllerIdentity).
func claimsController(u user.Info) bool {
	_, claims := ControllerIdentity(u)
	return claims
}

// discovery reports whether p is a discovery, version or OpenAPI path.
func discovery(p string) bool {
	return p == "/api" || p == "/apis" || p == "/version" || strings.HasPrefix(p, "/api/") ||
		strings.HasPrefix(p, "/apis/") || strings.HasPrefix(p, "/openapi/")
}
