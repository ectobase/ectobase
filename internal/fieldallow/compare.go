// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fieldallow

import (
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/ectobase/ectobase/api/compute"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// Scrub returns a copy of obj without what the server sets on every write
// (resourceVersion, generation, managed fields, which ownership judges) and
// without its type meta, with its conditions in type order: two objects
// then compare by what a client asked for.
func Scrub(obj runtime.Object) runtime.Object {
	obj = obj.DeepCopyObject()
	// The type is no field of the object: a Lease, whose internal type is
	// its v1 type, may carry it on one side only.
	obj.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{})
	if m, err := meta.Accessor(obj); err == nil {
		m.SetResourceVersion("")
		m.SetGeneration(0)
		m.SetManagedFields(nil)
	}
	byType := func(cs []metav1.Condition) {
		slices.SortFunc(cs, func(a, b metav1.Condition) int { return strings.Compare(a.Type, b.Type) })
	}
	switch o := obj.(type) {
	case *runtimeapi.Host:
		byType(o.Status.Conditions)
	case *runtimeapi.MachineInstance:
		byType(o.Status.Conditions)
	case *runtimeapi.NetworkAttachment:
		byType(o.Status.Conditions)
	case *compute.ComputeCell:
		byType(o.Status.Conditions)
	case *compute.MachinePool:
		byType(o.Status.Conditions)
	case *runtimeapi.VolumeAttachment:
		byType(o.Status.Conditions)
	}
	return obj
}

// SameAfter reports whether cur equals want once both are scrubbed. want is
// the stored object with the allowed fields taken from cur.
func SameAfter(want, cur runtime.Object) bool {
	return apiequality.Semantic.DeepEqual(Scrub(want), Scrub(cur))
}

// WithConditions returns base's conditions with those of types taken from
// from: added, changed or removed as from has them.
func WithConditions(base, from []metav1.Condition, types ...string) []metav1.Condition {
	out := slices.DeleteFunc(slices.Clone(base), func(c metav1.Condition) bool { return slices.Contains(types, c.Type) })
	for _, c := range from {
		if slices.Contains(types, c.Type) {
			out = append(out, c)
		}
	}
	return out
}

// CreatedMeta is the baseline of a create: an empty object with cur's
// identity and the metadata the server set on it.
func CreatedMeta(cur metav1.Object) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: cur.GetName(), Namespace: cur.GetNamespace(), UID: cur.GetUID(), CreationTimestamp: cur.GetCreationTimestamp()}
}

// OnlyFinalizer reports how cur's finalizers differ from old's: only by
// finalizer (ok), and whether cur adds it.
func OnlyFinalizer(old, cur []string, finalizer string) (added, ok bool) {
	without := func(fs []string) []string {
		return slices.DeleteFunc(slices.Clone(fs), func(f string) bool { return f == finalizer })
	}
	o, c := without(old), without(cur)
	slices.Sort(o)
	slices.Sort(c)
	if !slices.Equal(o, c) {
		return false, false
	}
	return !slices.Contains(old, finalizer) && slices.Contains(cur, finalizer), true
}

// Twice returns a value xs holds more than once.
func Twice(xs []string) (string, bool) {
	seen := make(map[string]bool, len(xs))
	for _, x := range xs {
		if seen[x] {
			return x, true
		}
		seen[x] = true
	}
	return "", false
}

// UniqueConditions refuses a condition type given twice: the comparisons
// and readers take a type's first entry only.
func UniqueConditions(cs []metav1.Condition) error {
	types := make([]string, 0, len(cs))
	for _, c := range cs {
		types = append(types, c.Type)
	}
	if t, ok := Twice(types); ok {
		return fmt.Errorf("condition %s given twice", t)
	}
	return nil
}
