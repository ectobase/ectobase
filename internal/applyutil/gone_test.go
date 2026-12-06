// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"errors"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestIsGone(t *testing.T) {
	resource := schema.GroupResource{Group: "storage.ectobase.dev", Resource: "volumes"}
	kind := schema.GroupKind{Group: "storage.ectobase.dev", Kind: "Volume"}
	// The errors the apiserver answers an apply guarded by a UID with, as an
	// envtest probe recorded them.
	deleted := apierrors.NewConflict(resource, "data",
		errors.New("uid mismatch: the provided object specified uid v-uid, and no existing object was found"))
	recreated := apierrors.NewInvalid(kind, "data", field.ErrorList{
		field.Invalid(field.NewPath("metadata", "uid"), "v-uid", "field is immutable"),
	})
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"not found", apierrors.NewNotFound(resource, "data"), true},
		{"deleted", deleted, true},
		{"deleted, wrapped", fmt.Errorf("applying: %w", deleted), true},
		{"re-created", recreated, true},
		{"re-created, wrapped", fmt.Errorf("applying: %w", recreated), true},
		{"a stale resourceVersion", apierrors.NewConflict(resource, "data",
			errors.New("the object has been modified; please apply your changes to the latest version and try again")), false},
		{"another conflict", apierrors.NewConflict(resource, "data", errors.New("Apply failed with 1 conflict")), false},
		{"another invalid field", apierrors.NewInvalid(kind, "data", field.ErrorList{
			field.Invalid(field.NewPath("status", "phase"), "Lost", "unsupported value"),
		}), false},
		{"an invalid uid besides another invalid field", apierrors.NewInvalid(kind, "data", field.ErrorList{
			field.Invalid(field.NewPath("metadata", "uid"), "v-uid", "field is immutable"),
			field.Invalid(field.NewPath("status", "phase"), "Lost", "unsupported value"),
		}), false},
		{"another error", errors.New("connection refused"), false},
	} {
		if got := IsGone(tc.err); got != tc.want {
			t.Errorf("IsGone(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
