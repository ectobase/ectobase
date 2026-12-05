// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumescheduler

import (
	"errors"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestIsGone(t *testing.T) {
	volumes := schema.GroupResource{Group: "storage.ectobase.dev", Resource: "volumes"}
	kind := schema.GroupKind{Group: "storage.ectobase.dev", Kind: "Volume"}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"deleted", apierrors.NewNotFound(volumes, "data"), true},
		{"deleted, by the UID precondition of an apply", apierrors.NewConflict(volumes, "data",
			errors.New("uid mismatch: the provided object specified uid 1234, and no existing object was found")), true},
		{"deleted, by a UID precondition", apierrors.NewConflict(volumes, "data",
			errors.New("Precondition failed: UID in precondition: 1234, UID in object meta: 5678")), true},
		{"re-created under its name", apierrors.NewInvalid(kind, "data", field.ErrorList{
			field.Invalid(field.NewPath("metadata", "uid"), "1234", "field is immutable"),
		}), true},
		{"wrapped", fmt.Errorf("placing volume: %w", apierrors.NewNotFound(volumes, "data")), true},
		{"a stale resourceVersion", apierrors.NewConflict(volumes, "data",
			errors.New("the object has been modified; please apply your changes to the latest version and try again")), false},
		{"invalid for another field", apierrors.NewInvalid(kind, "data", field.ErrorList{
			field.Invalid(field.NewPath("status", "volumePoolRef", "name"), "Pool_A", "a lowercase RFC 1123 label"),
		}), false},
		{"another error", apierrors.NewServiceUnavailable("down"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isGone(tt.err); got != tt.want {
				t.Fatalf("isGone(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
