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
	// errChanged: the object changed since the resourceVersion the apply carries.
	errChanged = apierrors.NewConflict(volumesResource, "data",
		errors.New("the object has been modified; please apply your changes to the latest version and try again"))
)

func TestIsStale(t *testing.T) {
	if !isStale(fmt.Errorf("applying: %w", errChanged)) {
		t.Fatal("a stale resourceVersion was not recognized")
	}
	for _, err := range []error{errDeleted, errRecreated, apierrors.NewConflict(volumesResource, "data", errors.New("Apply failed with 1 conflict"))} {
		if isStale(err) {
			t.Errorf("isStale(%v), want only a stale resourceVersion", err)
		}
	}
}
