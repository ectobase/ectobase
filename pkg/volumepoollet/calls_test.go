// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"errors"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

var (
	volumesResource = schema.GroupResource{Group: storagev1alpha1.GroupName, Resource: "volumes"}
	volumeKind      = schema.GroupKind{Group: storagev1alpha1.GroupName, Kind: "Volume"}
)

// The errors the apiserver answers an apply guarded by a UID with, as an
// envtest probe recorded them.
var (
	// errDeleted: no object of the name exists.
	errDeleted = apierrors.NewConflict(volumesResource, "data",
		errors.New("uid mismatch: the provided object specified uid v-uid, and no existing object was found"))
	// errRecreated: an object of the name exists with another UID.
	errRecreated = apierrors.NewInvalid(volumeKind, "data", field.ErrorList{
		field.Invalid(field.NewPath("metadata", "uid"), "v-uid", "field is immutable"),
	})
)

func TestIsGone(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"not found", apierrors.NewNotFound(volumesResource, "data"), true},
		{"deleted", errDeleted, true},
		{"deleted, wrapped", fmt.Errorf("applying: %w", errDeleted), true},
		{"re-created", errRecreated, true},
		{"re-created, wrapped", fmt.Errorf("applying: %w", errRecreated), true},
		{"a stale resourceVersion", apierrors.NewConflict(volumesResource, "data",
			errors.New("the object has been modified; please apply your changes to the latest version and try again")), false},
		{"another conflict", apierrors.NewConflict(volumesResource, "data", errors.New("Apply failed with 1 conflict")), false},
		{"another invalid field", apierrors.NewInvalid(volumeKind, "data", field.ErrorList{
			field.Invalid(field.NewPath("status", "phase"), "Lost", "unsupported value"),
		}), false},
		{"an invalid uid besides another invalid field", apierrors.NewInvalid(volumeKind, "data", field.ErrorList{
			field.Invalid(field.NewPath("metadata", "uid"), "v-uid", "field is immutable"),
			field.Invalid(field.NewPath("status", "phase"), "Lost", "unsupported value"),
		}), false},
		{"another error", errors.New("connection refused"), false},
	} {
		if got := isGone(tc.err); got != tc.want {
			t.Errorf("isGone(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
