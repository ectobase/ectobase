// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

// jsonPatchAsServer answers a JSON patch that does not apply as the
// apiserver does, 422 Invalid; the fake returns json-patch's own error.
func jsonPatchAsServer(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	err := c.Patch(ctx, obj, patch, opts...)
	var status apierrors.APIStatus
	if err != nil && !errors.As(err, &status) {
		return apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "patch", volumesResource, obj.GetName(), err.Error(), 0, false)
	}
	return err
}

func TestDroppingTheFinalizerIsGuardedByTheResourceVersionRead(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := storagev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	vol := placedVolume()
	vol.Finalizers = []string{"example.ectobase.dev/other", storagev1alpha1.FinalizerVolumeProvider}
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(vol).
		WithInterceptorFuncs(interceptor.Funcs{Patch: jsonPatchAsServer}).Build()
	ctx := t.Context()
	read := func() *storagev1alpha1.Volume {
		got := &storagev1alpha1.Volume{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(vol), got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	stale := read()
	changed := read()
	changed.Labels["changed"] = "yes"
	if err := c.Update(ctx, changed); err != nil {
		t.Fatal(err)
	}
	if err := setFinalizer(ctx, c, c, stale, false); !errors.Is(err, errStale) {
		t.Fatalf("dropping from a Volume changed since it was read = %v, want errStale", err)
	}
	if got := read().Finalizers; len(got) != 2 {
		t.Fatalf("finalizers = %v: a drop from a stale read landed", got)
	}

	current := read()
	if err := setFinalizer(ctx, c, c, current, false); err != nil {
		t.Fatalf("dropping from the current Volume: %v", err)
	}
	live := read()
	if len(live.Finalizers) != 1 || live.Finalizers[0] != "example.ectobase.dev/other" {
		t.Fatalf("finalizers = %v, want only the other party's", live.Finalizers)
	}
	if current.ResourceVersion != live.ResourceVersion {
		t.Fatalf("the Volume records resourceVersion %s, want the drop's %s", current.ResourceVersion, live.ResourceVersion)
	}
}
