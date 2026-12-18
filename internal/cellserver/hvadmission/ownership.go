// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"bytes"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"
	"sigs.k8s.io/structured-merge-diff/v6/value"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// ownership admits a hypervisor write's managed fields (cell-apiserver spec
// §4.2, field ownership): every field whose ownership the write changes, in
// any manager's entry (taken, dropped, or moved by a changed API version),
// must lie on one of the paths the rule lets the host write, or be one of
// their parents. Ownership of anything else stays as stored: a host can
// neither co-own a cell-owned field (spec.hostRef, the host label), whose
// owner would then remove it by apply omission in vain, nor drop another
// manager's ownership. old is nil for a create.
func ownership(old, cur metav1.Object, allowed []fieldpath.Path) error {
	var was []metav1.ManagedFieldsEntry
	if old != nil {
		was = old.GetManagedFields()
	}
	before, err := entries(was, false)
	if err != nil {
		return err
	}
	after, err := entries(cur.GetManagedFields(), true)
	if err != nil {
		return err
	}
	changed := &fieldpath.Set{}
	for k, b := range before {
		a, ok := after[k]
		switch {
		case !ok:
			changed = changed.Union(b.set)
		case a.apiVersion != b.apiVersion:
			changed = changed.Union(b.set).Union(a.set)
		default:
			changed = changed.Union(b.set.Difference(a.set)).Union(a.set.Difference(b.set))
		}
	}
	for k, a := range after {
		if _, ok := before[k]; !ok {
			changed = changed.Union(a.set)
		}
	}
	// Set.All does not stop when its loop body does: Iterate, keeping the first.
	var outside fieldpath.Path
	changed.Iterate(func(p fieldpath.Path) {
		if outside == nil && !slices.ContainsFunc(allowed, func(q fieldpath.Path) bool { return prefix(p, q) || prefix(q, p) }) {
			outside = p.Copy()
		}
	})
	if outside != nil {
		return fmt.Errorf("a host changes the ownership of %s", outside)
	}
	return nil
}

type entry struct {
	apiVersion string
	set        *fieldpath.Set
}

// entries decodes managed fields by manager, operation and subresource.
// Duplicates are refused in a request (strict) and merged in a stored object.
func entries(mf []metav1.ManagedFieldsEntry, strict bool) (map[string]entry, error) {
	out := make(map[string]entry, len(mf))
	for _, e := range mf {
		k := e.Manager + "\x00" + string(e.Operation) + "\x00" + e.Subresource
		set := &fieldpath.Set{}
		if e.FieldsV1 != nil {
			if err := set.FromJSON(bytes.NewReader(e.FieldsV1.GetRawBytes())); err != nil {
				return nil, fmt.Errorf("managed fields of %s: %w", e.Manager, err)
			}
		}
		if prev, ok := out[k]; ok {
			if strict {
				return nil, fmt.Errorf("managed fields name manager %s (%s) twice", e.Manager, e.Operation)
			}
			set = set.Union(prev.set)
		}
		out[k] = entry{apiVersion: e.APIVersion, set: set}
	}
	return out, nil
}

// prefix reports whether p starts with q.
func prefix(p, q fieldpath.Path) bool {
	return len(q) <= len(p) && q.Equals(p[:len(q)])
}

// path is a field path of field names.
func path(fields ...string) fieldpath.Path {
	p := make(fieldpath.Path, 0, len(fields))
	for _, f := range fields {
		p = append(p, fieldpath.FieldNameElement(f))
	}
	return p
}

// conditionPaths are the paths of the conditions of types.
func conditionPaths(types ...string) []fieldpath.Path {
	out := make([]fieldpath.Path, 0, len(types))
	for _, t := range types {
		out = append(out, append(path("status", "conditions"), fieldpath.KeyElementByFields("type", t)))
	}
	return out
}

// finalizerPath is the computelet's finalizer, the one entry of
// metadata.finalizers a host may own.
var finalizerPath = append(path("metadata", "finalizers"), fieldpath.ValueElement(value.NewValueInterface(runtimev1alpha1.FinalizerComputelet)))
