// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

const testReference = "registry.example.com/disks/ubuntu:24.04"

var createMethod = volumeruntimev1alpha1.VolumeRuntime_CreateVolume_FullMethodName

// sourcedVolume is placedVolume, imported from testReference with the pull
// Secret regcred.
func sourcedVolume() *storagev1alpha1.Volume {
	vol := placedVolume()
	vol.Spec.Source = &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{
		Reference:     testReference,
		PullSecretRef: &storagev1alpha1.LocalObjectReference{Name: "regcred"},
	}}
	return vol
}

// pullSecret is the pull Secret regcred, holding alice's credentials for
// registry.example.com.
func pullSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "regcred"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(
			`{"auths":{"registry.example.com":{"username":"alice","password":"pw"}}}`)},
	}
}

// lastVolumeStatus returns the phase, and Ready's reason and message, the
// last Volume status apply wrote.
func (h *harness) lastVolumeStatus(t *testing.T) (storagev1alpha1.VolumePhase, string, string) {
	t.Helper()
	var last *storageac.VolumeApplyConfiguration
	for _, a := range h.applies() {
		if v, ok := a.(*storageac.VolumeApplyConfiguration); ok && v.Status != nil {
			last = v
		}
	}
	if last == nil {
		t.Fatal("no Volume status was applied")
	}
	c := last.Status.Conditions[0]
	return *last.Status.Phase, *c.Reason, *c.Message
}

func TestSourcedVolumeOnAPoolWithoutTheCapabilityIsRefused(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.volumes.eps.setCapabilities(nil)

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res.RequeueAfter != DefaultResyncInterval {
		t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
	}
	if n := h.calls.count(createMethod); n != 0 {
		t.Fatalf("%d CreateVolume calls on a pool that does not import OCI disks", n)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhasePending || reason != storagev1alpha1.ReasonSourceInvalid || message != SourceRefused(testPool) {
		t.Fatalf("status %s, %s %q; want Pending, SourceInvalid %q", phase, reason, message, SourceRefused(testPool))
	}
}

func TestSourcedVolumeIsImportedWithItsPullSecretAndPolled(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.backend.SetImportDelay(time.Hour)

	for range 2 {
		res, err := h.volumes.Reconcile(t.Context(), volumeKey)
		if err != nil || res.RequeueAfter != DefaultResyncInterval {
			t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval: the import is polled", res, err)
		}
	}
	if n := h.calls.count(createMethod); n != 2 {
		t.Fatalf("%d CreateVolume calls, want 2: each pass polls the import", n)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseProvisioning || reason != storagev1alpha1.ReasonImporting || !strings.Contains(message, testReference) {
		t.Fatalf("status %s, %s %q; want Provisioning, Importing from %s", phase, reason, message, testReference)
	}
	oci := h.backend.Source("v-uid").GetOci()
	if oci.GetReference() != testReference || oci.GetRegistryAuth().GetUsername() != "alice" || oci.GetRegistryAuth().GetPassword() != "pw" {
		t.Fatalf("the backend got %v, want %s with alice's credentials", oci, testReference)
	}
}

func TestSourcedVolumeWithoutItsPullSecretWaits(t *testing.T) {
	opaque := pullSecret()
	opaque.Type = corev1.SecretTypeOpaque
	for name, objs := range map[string][]client.Object{
		"missing":         nil,
		"of another type": {opaque},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, append([]client.Object{sourcedVolume(), standardClass()}, objs...)...)
			res, err := h.volumes.Reconcile(t.Context(), volumeKey)
			if err != nil || res.RequeueAfter != DefaultResyncInterval {
				t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
			}
			if n := h.calls.count(createMethod); n != 0 {
				t.Fatalf("%d CreateVolume calls without the pull Secret's credentials", n)
			}
			phase, reason, message := h.lastVolumeStatus(t)
			if phase != storagev1alpha1.VolumePhasePending || reason != storagev1alpha1.ReasonSourcePullFailed || !strings.Contains(message, "ns/regcred") {
				t.Fatalf("status %s, %s %q; want Pending, SourcePullFailed naming ns/regcred", phase, reason, message)
			}
		})
	}
}

func TestFailedImportFailsTheVolume(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.backend.FailImport(testReference, eristatus.ReasonSourceTooLarge, "the disk is 2 TiB")

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res != (ctrl.Result{}) {
		t.Fatalf("Reconcile = %+v, %v; want no requeue: a Failed import is held", res, err)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourceTooLarge || message != "the disk is 2 TiB" {
		t.Fatalf("status %s, %s %q; want Failed, SourceTooLarge", phase, reason, message)
	}
}

func TestSourceTooLargeAtCreateFailsTheVolume(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.backend.SetSourceSize(testReference, 100*gi)

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res != (ctrl.Result{}) {
		t.Fatalf("Reconcile = %+v, %v; want no requeue: an Invalid outcome is held", res, err)
	}
	phase, reason, _ := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourceTooLarge {
		t.Fatalf("status %s, %s; want Failed, SourceTooLarge", phase, reason)
	}
}
