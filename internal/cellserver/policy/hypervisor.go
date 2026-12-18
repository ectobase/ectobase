// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"fmt"
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// hypervisor is the Host authorizer (cell-apiserver spec §4.5, §10a.1):
// static rules on a host's identity, the verb, resource, subresource, name,
// namespace and selector. It reads no object: the resource boundary decides
// on the object a request returns or changes, and the hypervisor admission
// on the fields it changes. Whatever a rule does not allow is denied.
func hypervisor(o Options, host string, a authorizer.Attributes) (authorizer.Decision, string, error) {
	if a.IsResourceRequest() {
		var ok bool
		switch a.GetAPIGroup() {
		case runtimev1alpha1.SchemeGroupVersion.Group:
			ok = runtimeRule(host, a)
		case coordinationv1.GroupName:
			ok = leaseRule(o, host, a)
		}
		if ok {
			return authorizer.DecisionAllow, "", nil
		}
	}
	return authorizer.DecisionDeny, fmt.Sprintf("host %s may not %s %s", host, a.GetVerb(), resourceOf(a)), nil
}

func runtimeRule(host string, a authorizer.Attributes) bool {
	verb, sub, name := a.GetVerb(), a.GetSubresource(), a.GetName()
	write := verb == "update" || verb == "patch"
	switch a.GetResource() {
	case "hosts":
		switch {
		case sub == "" && verb == "create": // the name is in the body: storage and admission check it
			return name == "" || name == host
		case (sub == "" || sub == "status") && (verb == "get" || write):
			return name == host
		case sub == "" && (verb == "list" || verb == "watch"):
			return fieldSelects(a, "metadata.name", host)
		}
	case "machineinstances", "networkattachments":
		switch {
		case sub == "" && (verb == "get" || write): // main-resource writes: finalizers only (admission)
			return true
		case sub == "status" && (verb == "get" || write):
			return true
		case sub == "" && (verb == "list" || verb == "watch"):
			return labelSelects(a, runtimev1alpha1.LabelHost, host)
		}
	case "volumeattachments": // no status writes: the status carries credentials
		switch {
		case sub == "" && (verb == "get" || write):
			return true
		case sub == "" && (verb == "list" || verb == "watch"):
			return labelSelects(a, runtimev1alpha1.LabelHost, host)
		}
	}
	return false
}

// leaseRule: a host reads and renews its own Lease, named after it, in the
// host Lease namespace; it never lists or watches Leases. A create's name is
// in the body, which admission checks.
func leaseRule(o Options, host string, a authorizer.Attributes) bool {
	if a.GetResource() != "leases" || a.GetSubresource() != "" || a.GetNamespace() != o.HostLeaseNamespace {
		return false
	}
	switch a.GetVerb() {
	case "create":
		return a.GetName() == "" || a.GetName() == host
	case "get", "update", "patch":
		return a.GetName() == host
	}
	return false
}

// labelSelects reports whether the request's label selector requires
// key=value (= or ==, that one value). Further requirements only narrow
// it; a set, negation or existence requirement on key never satisfies it.
func labelSelects(a authorizer.Attributes, key, value string) bool {
	reqs, err := a.GetLabelSelector()
	if err != nil {
		return false
	}
	return slices.ContainsFunc(reqs, func(r labels.Requirement) bool {
		return r.Key() == key && (r.Operator() == selection.Equals || r.Operator() == selection.DoubleEquals) &&
			slices.Equal(r.ValuesUnsorted(), []string{value})
	})
}

// fieldSelects is labelSelects for a field selector.
func fieldSelects(a authorizer.Attributes, field, value string) bool {
	reqs, err := a.GetFieldSelector()
	if err != nil {
		return false
	}
	return slices.ContainsFunc(reqs, func(r fields.Requirement) bool {
		return r.Field == field && (r.Operator == selection.Equals || r.Operator == selection.DoubleEquals) && r.Value == value
	})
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
