// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apiserver/pkg/authorization/authorizer"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// NewAuthorizer is the cell principals' authorizer, put ahead of central's
// delegated authorizer (spec §3.4; plan A D-A1): for anyone else it has no
// opinion; a cell principal it denies everything §3.4's scope table does
// not allow, by verb, resource, subresource, name and selector, decided on
// x's fenced state without the barrier (Peek). It is preliminary: it only
// ever denies earlier than the storage boundary, which decides every object
// again after the barrier.
func NewAuthorizer(x *Index) authorizer.Authorizer {
	return authorizer.AuthorizerFunc(func(_ context.Context, a authorizer.Attributes) (authorizer.Decision, string, error) {
		return authorize(x, a)
	})
}

func authorize(x *Index, a authorizer.Attributes) (authorizer.Decision, string, error) {
	cell, ok := CellOf(a.GetUser())
	if !ok {
		return authorizer.DecisionNoOpinion, "", nil
	}
	// A principal can reach this server directly, authenticated by token
	// review: no impersonation of any kind, whatever the delegated
	// authorizer would say.
	if strings.HasPrefix(a.GetVerb(), "impersonate") {
		return authorizer.DecisionDeny, fmt.Sprintf("cell %s may not impersonate", cell), nil
	}
	s, err := x.Peek(cell, a.GetUser().GetName())
	if err != nil {
		return authorizer.DecisionDeny, fmt.Sprintf("cell %s: %v", cell, err), nil
	}
	if !a.IsResourceRequest() {
		if a.GetVerb() == "get" && discovery(a.GetPath()) {
			return authorizer.DecisionAllow, "", nil
		}
	} else if scopeRule(s, a) {
		return authorizer.DecisionAllow, "", nil
	}
	return authorizer.DecisionDeny, fmt.Sprintf("cell %s may not %s %s", cell, a.GetVerb(), resourceOf(a)), nil
}

// discovery reports whether path is a discovery or OpenAPI document.
func discovery(path string) bool {
	switch path {
	case "/api", "/apis", "/version":
		return true
	}
	return strings.HasPrefix(path, "/api/") || strings.HasPrefix(path, "/apis/") || path == "/openapi" || strings.HasPrefix(path, "/openapi/")
}

// scopeRule is §3.4's scope table on the request's attributes: before a
// registration only the cell's own ComputeCell (read, and its status
// written by update, the compare-and-swap of a registration); with one the
// MachineClasses too, and the runtime objects selected by its cell label. Which instance or grant a get or a write reaches is
// the storage boundary's decision.
func scopeRule(s Scope, a authorizer.Attributes) bool {
	verb, sub, name := a.GetVerb(), a.GetSubresource(), a.GetName()
	read := verb == "get"
	collection := verb == "list" || verb == "watch"
	write := verb == "update" || verb == "patch"
	switch a.GetAPIGroup() {
	case computev1alpha1.SchemeGroupVersion.Group:
		switch a.GetResource() {
		case "computecells":
			switch {
			case (sub == "" || sub == "status") && read:
				return name == s.Cell
			case sub == "" && collection:
				return fieldallow.FieldSelects(a, "metadata.name", s.Cell)
			case sub == "status" && verb == "update": // a compare-and-swap; a patch carries no resourceVersion of its own
				return name == s.Cell
			}
		case "machineclasses":
			return s.Registered && sub == "" && (read || collection)
		}
	case runtimev1alpha1.SchemeGroupVersion.Group:
		if !s.Registered {
			return false
		}
		switch a.GetResource() {
		case "machineinstances": // the assigned desired state, read; the execution status, written
			switch {
			case sub == "" && read, sub == "status" && (read || write):
				return true
			case sub == "" && collection:
				return fieldallow.LabelSelects(a, runtimev1alpha1.LabelCell, s.Cell)
			}
		case "networkattachments":
			switch {
			case (sub == "" || sub == "status") && (read || write): // main-resource writes: the broker's finalizer only (admission)
				return true
			case sub == "" && collection:
				return fieldallow.LabelSelects(a, runtimev1alpha1.LabelCell, s.Cell)
			}
		case "hostproviderstatuses": // central's reports of the cell's hosts, read only (design §4.26)
			switch {
			case sub == "" && read:
				return true
			case sub == "" && collection:
				return fieldallow.LabelSelects(a, runtimev1alpha1.LabelCell, s.Cell)
			}
		case "volumeattachments": // get, list and watch of the main resource return the status, which the cell needs; the status path only applies status.hostBinding
			switch {
			case sub == "" && (read || write), sub == "status" && verb == "patch":
				return true
			case sub == "" && collection:
				return fieldallow.LabelSelects(a, runtimev1alpha1.LabelCell, s.Cell)
			}
		}
	}
	return false
}

func resourceOf(a authorizer.Attributes) string {
	if !a.IsResourceRequest() {
		return a.GetPath()
	}
	r := a.GetResource()
	if a.GetSubresource() != "" {
		r += "/" + a.GetSubresource()
	}
	return r + " in " + a.GetAPIGroup()
}
