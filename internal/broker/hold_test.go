// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// TestHoldIsGuardedByTheResourceVersionRead pins that the broker never puts
// its finalizer on a grant that started being deleted after its cache read
// it (recovery spec §8): the hold carries the resourceVersion it read, the
// apiserver refuses it, and the grant is not delivered. The apiserver also
// refuses a new finalizer on a terminating object outright (see
// terminating_test.go); the guard is defence in depth. Its release is
// unconditional for the grant's UID.
func TestHoldIsGuardedByTheResourceVersionRead(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cached := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1.data", UID: "va-uid", ResourceVersion: "7"},
	}
	var applied []*runtimeac.VolumeAttachmentApplyConfiguration
	centralClient := crfake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			ac := obj.(*runtimeac.VolumeAttachmentApplyConfiguration)
			applied = append(applied, ac)
			// The live grant is being deleted: its resourceVersion moved on.
			if ac.ResourceVersion == nil || *ac.ResourceVersion != "8" {
				return apierrors.NewConflict(runtimev1alpha1.Resource("volumeattachments"), *ac.Name,
					errors.New("the object has been modified; please apply your changes to the latest version and try again"))
			}
			return nil
		},
	}).Build()
	r := &Reconciler{Central: centralClient}

	held, err := r.holdCentralGrant(context.Background(), cached)
	if err != nil {
		t.Fatal(err)
	}
	if held {
		t.Fatal("the broker held a grant that changed since it was read")
	}
	if len(applied) != 1 || applied[0].ResourceVersion == nil || *applied[0].ResourceVersion != "7" {
		t.Fatalf("applies = %+v, want one guarded by the resourceVersion read, 7", applied)
	}
	if len(applied[0].Finalizers) != 1 || applied[0].Finalizers[0] != runtimev1alpha1.FinalizerBroker {
		t.Fatalf("finalizers = %v, want the broker's", applied[0].Finalizers)
	}
	if controllerutil.ContainsFinalizer(cached, runtimev1alpha1.FinalizerBroker) {
		t.Fatal("a hold that did not land was recorded")
	}

	release, err := centralGrantFinalizer(cached, false)
	if err != nil {
		t.Fatal(err)
	}
	if rv := release.(*runtimeac.VolumeAttachmentApplyConfiguration).ResourceVersion; rv != nil {
		t.Fatalf("the release is guarded by resourceVersion %s; it must only need the UID", *rv)
	}
}
