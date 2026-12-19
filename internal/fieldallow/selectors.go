// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fieldallow

import (
	"slices"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// LabelSelects reports whether the request's label selector requires
// key=value (= or ==, that one value). Further requirements only narrow
// it; a set, negation or existence requirement on key never satisfies it.
func LabelSelects(a authorizer.Attributes, key, value string) bool {
	reqs, err := a.GetLabelSelector()
	if err != nil {
		return false
	}
	return slices.ContainsFunc(reqs, func(r labels.Requirement) bool {
		return r.Key() == key && (r.Operator() == selection.Equals || r.Operator() == selection.DoubleEquals) &&
			slices.Equal(r.ValuesUnsorted(), []string{value})
	})
}

// FieldSelects is LabelSelects for a field selector.
func FieldSelects(a authorizer.Attributes, field, value string) bool {
	reqs, err := a.GetFieldSelector()
	if err != nil {
		return false
	}
	return slices.ContainsFunc(reqs, func(r fields.Requirement) bool {
		return r.Field == field && (r.Operator == selection.Equals || r.Operator == selection.DoubleEquals) && r.Value == value
	})
}
