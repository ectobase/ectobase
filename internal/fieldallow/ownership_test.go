// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fieldallow_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/ectobase/ectobase/internal/fieldallow"
)

func entry(manager, sub, fields string) metav1.ManagedFieldsEntry {
	return metav1.ManagedFieldsEntry{Manager: manager, Operation: metav1.ManagedFieldsOperationApply, Subresource: sub,
		APIVersion: "runtime.ectobase.dev/v1alpha1", FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
}

func TestOwnership(t *testing.T) {
	const (
		host  = `{"f:status":{"f:host":{}}}`
		ready = `{"f:status":{"f:conditions":{"k:{\"type\":\"Ready\"}":{".":{},"f:status":{}}}}}`
		sched = `{"f:status":{"f:conditions":{"k:{\"type\":\"Scheduled\"}":{".":{},"f:status":{}}}}}`
		final = `{"f:metadata":{"f:finalizers":{"v:\"example.dev/mine\"":{}}}}`
		other = `{"f:metadata":{"f:finalizers":{"v:\"example.dev/other\"":{}}}}`
	)
	allowed := append(fieldallow.ConditionPaths("Ready"), fieldallow.Path("status", "host"), fieldallow.FinalizerPath("example.dev/mine"))
	stored := &metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{entry("controller", "status", sched)}}
	for _, tc := range []struct {
		name  string
		mf    []metav1.ManagedFieldsEntry
		admit bool
	}{
		{"unchanged", stored.ManagedFields, true},
		{"takes an allowed field", append(stored.ManagedFields, entry("cell", "status", host)), true},
		{"takes an allowed condition", append(stored.ManagedFields, entry("cell", "status", ready)), true},
		{"takes its finalizer", append(stored.ManagedFields, entry("cell", "", final)), true},
		{"co-owns another condition", append(stored.ManagedFields, entry("cell", "status", sched)), false},
		{"takes another finalizer", append(stored.ManagedFields, entry("cell", "", other)), false},
		{"drops another manager's entry", nil, false},
		{"names a manager twice", append(stored.ManagedFields, entry("cell", "status", host), entry("cell", "status", ready)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur := &metav1.ObjectMeta{ManagedFields: tc.mf}
			err := fieldallow.Ownership(stored, cur, allowed)
			if (err == nil) != tc.admit {
				t.Fatalf("err %v, admit %v", err, tc.admit)
			}
		})
	}
	if err := fieldallow.Ownership(nil, &metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{entry("cell", "status", host)}}, allowed); err != nil {
		t.Fatalf("a create owning an allowed field: %v", err)
	}
	if err := fieldallow.Ownership(nil, &metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{entry("cell", "status", sched)}}, allowed); err == nil {
		t.Fatal("a create owning a field outside the allowlist is admitted")
	}
	if !fieldallow.FinalizerPath("x").Equals(append(fieldallow.Path("metadata", "finalizers"), fieldallow.FinalizerPath("x")[2])) || len(fieldallow.Path("a", "b")) != 2 {
		t.Fatal("paths")
	}
	var _ []fieldpath.Path = allowed
}
