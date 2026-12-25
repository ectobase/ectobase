// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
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
	h.volumes.eps.record(true, nil)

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

// A source the backend rejects as no acceptable disk (SOURCE_INVALID) fails
// the Volume with SourceRejected, held: unlike the backstop's SourceInvalid,
// it is not retried.
func TestRejectedSourceFailsTheVolume(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.backend.FailImport(testReference, eristatus.ReasonSourceInvalid, "the disk has a backing file")

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res != (ctrl.Result{}) {
		t.Fatalf("Reconcile = %+v, %v; want no requeue: a rejected source is held", res, err)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourceRejected || message != "the disk has a backing file" {
		t.Fatalf("status %s, %s %q; want Failed, SourceRejected", phase, reason, message)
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

// importingVolume is sourcedVolume once the backend accepted its import: its
// finalizer set, Provisioning and Importing, with the backend's handle, and
// the 10Gi it is created with as its capacity.
func importingVolume() *storagev1alpha1.Volume {
	vol := sourcedVolume()
	vol.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	capacity := resource.MustParse("10Gi")
	vol.Status.Phase, vol.Status.Handle, vol.Status.Capacity = storagev1alpha1.VolumePhaseProvisioning, "v-uid", &capacity
	vol.Status.Conditions = []metav1.Condition{{
		Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: storagev1alpha1.ReasonImporting,
		Message: "the volume is being imported from " + testReference, ObservedGeneration: 1,
	}}
	return vol
}

// startImport creates v-uid on h's backend, 10Gi, from testReference, with
// alice's credentials, as the volumeprovider's first CreateVolume did.
func (h *harness) startImport(t *testing.T) {
	t.Helper()
	create, err := CreateVolumeRequest(sourcedVolume(), standardClass())
	if err != nil {
		t.Fatal(err)
	}
	create.GetSource().GetOci().RegistryAuth = &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "pw"}
	if _, err := h.backend.CreateVolume(t.Context(), create); err != nil {
		t.Fatal(err)
	}
}

func TestAcceptedImportIsPolledWithoutAnUnusablePullSecret(t *testing.T) {
	opaque := pullSecret()
	opaque.Type = corev1.SecretTypeOpaque
	for name, objs := range map[string][]client.Object{
		"missing":         nil,
		"of another type": {opaque},
	} {
		t.Run("ready/"+name, func(t *testing.T) {
			h := newHarness(t, append([]client.Object{importingVolume(), standardClass()}, objs...)...)
			h.startImport(t)

			if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
				t.Fatal(err)
			}
			if n := h.calls.count(createMethod); n != 1 {
				t.Fatalf("%d CreateVolume calls, want 1: the import is polled without credentials", n)
			}
			if auth := h.backend.Source("v-uid").GetOci().GetRegistryAuth(); auth.GetUsername() != "alice" {
				t.Fatalf("the backend holds %v, want the first call's credentials: a poll carries none", auth)
			}
			phase, reason, message := h.lastVolumeStatus(t)
			if phase != storagev1alpha1.VolumePhaseAvailable || reason != storagev1alpha1.ReasonReady || message != available().Message {
				t.Fatalf("status %s, %s %q; want Available: the backend needed no credentials", phase, reason, message)
			}
		})
	}

	t.Run("still importing", func(t *testing.T) {
		h := newHarness(t, importingVolume(), standardClass())
		h.backend.SetImportDelay(time.Hour)
		h.startImport(t)

		res, err := h.volumes.Reconcile(t.Context(), volumeKey)
		if err != nil || res.RequeueAfter != DefaultResyncInterval {
			t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
		}
		phase, reason, message := h.lastVolumeStatus(t)
		if phase != storagev1alpha1.VolumePhaseProvisioning || reason != storagev1alpha1.ReasonImporting ||
			!strings.Contains(message, testReference) || !strings.Contains(message, "ns/regcred") {
			t.Fatalf("status %s, %s %q; want Provisioning, Importing, naming the source and ns/regcred", phase, reason, message)
		}
	})

	t.Run("failed", func(t *testing.T) {
		h := newHarness(t, importingVolume(), standardClass())
		h.backend.FailImport(testReference, "", "401 unauthorized")
		h.startImport(t)

		if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
			t.Fatal(err)
		}
		phase, reason, message := h.lastVolumeStatus(t)
		if phase != storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourcePullFailed ||
			!strings.Contains(message, "401 unauthorized") || !strings.Contains(message, "ns/regcred") {
			t.Fatalf("status %s, %s %q; want Failed, SourcePullFailed, with the backend's message and ns/regcred", phase, reason, message)
		}
	})
}

func TestImportGrownWhileItRunsIsPolledWithItsCreationSize(t *testing.T) {
	grown := importingVolume()
	grown.Generation = 2
	grown.Spec.Size = resource.MustParse("20Gi")
	h := newHarness(t, grown, standardClass(), pullSecret())
	h.backend.SetImportDelay(time.Hour)
	h.startImport(t)

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res.RequeueAfter != DefaultResyncInterval {
		t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseProvisioning || reason != storagev1alpha1.ReasonImporting {
		t.Fatalf("status %s, %s %q; want Provisioning, Importing: the poll carries the creation size", phase, reason, message)
	}
	if got := h.lastVolumeCapacity(t); got.Cmp(resource.MustParse("10Gi")) != 0 {
		t.Fatalf("capacity %s while importing, want the creation size 10Gi", got.String())
	}
}

func TestProvisioningRecordsTheCreationSizeAsCapacity(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.backend.SetImportDelay(time.Hour)

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	var first *storageac.VolumeApplyConfiguration
	for _, a := range h.applies() {
		if v, ok := a.(*storageac.VolumeApplyConfiguration); ok && v.Status != nil {
			first = v
			break
		}
	}
	if first == nil || *first.Status.Phase != storagev1alpha1.VolumePhaseProvisioning ||
		first.Status.Capacity == nil || first.Status.Capacity.Cmp(resource.MustParse("10Gi")) != 0 {
		t.Fatalf("the first status write is %+v; want Provisioning with the creation size 10Gi, before CreateVolume", first)
	}
}

// lastVolumeCapacity returns the capacity the last Volume status apply wrote.
func (h *harness) lastVolumeCapacity(t *testing.T) resource.Quantity {
	t.Helper()
	var last *storageac.VolumeApplyConfiguration
	for _, a := range h.applies() {
		if v, ok := a.(*storageac.VolumeApplyConfiguration); ok && v.Status != nil {
			last = v
		}
	}
	if last == nil || last.Status.Capacity == nil {
		t.Fatal("no Volume capacity was applied")
	}
	return *last.Status.Capacity
}

func TestBackendMessagesAreRedacted(t *testing.T) {
	// leaky holds hunter22 as regcred's credentials.
	leaky := func(entry string) *corev1.Secret {
		s := pullSecret()
		s.Data[corev1.DockerConfigJsonKey] = []byte(`{"auths":{"registry.example.com":` + entry + `}}`)
		return s
	}
	for name, secret := range map[string]*corev1.Secret{
		"password":       leaky(`{"username":"alice","password":"hunter22"}`),
		"identity token": leaky(`{"identitytoken":"hunter22"}`),
	} {
		t.Run(name+"/conflict", func(t *testing.T) {
			h := newHarness(t, sourcedVolume(), standardClass(), secret)
			h.calls.failWith(createMethod, eristatus.Conflict("registry refused hunter22"))

			if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
				t.Fatal(err)
			}
			_, reason, message := h.lastVolumeStatus(t)
			if reason != storagev1alpha1.ReasonConflict || strings.Contains(message, "hunter22") || !strings.Contains(message, "***") {
				t.Fatalf("Ready %s %q; want Conflict with the credential redacted", reason, message)
			}
		})
		t.Run(name+"/transient", func(t *testing.T) {
			h := newHarness(t, sourcedVolume(), standardClass(), secret)
			h.calls.failWith(createMethod, status.Error(codes.Unavailable, "registry refused hunter22"))

			_, err := h.volumes.Reconcile(t.Context(), volumeKey)
			if err == nil || strings.Contains(err.Error(), "hunter22") || !strings.Contains(err.Error(), "***") {
				t.Fatalf("Reconcile = %v; want the error with the credential redacted", err)
			}
		})
		t.Run(name+"/failed", func(t *testing.T) {
			h := newHarness(t, sourcedVolume(), standardClass(), secret)
			h.backend.FailImport(testReference, "", "401: hunter22 rejected")

			for range 2 { // the first starts the import, the second finds it FAILED
				if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
					t.Fatal(err)
				}
			}
			_, reason, message := h.lastVolumeStatus(t)
			if reason != storagev1alpha1.ReasonSourcePullFailed || strings.Contains(message, "hunter22") || !strings.Contains(message, "***") {
				t.Fatalf("Ready %s %q; want SourcePullFailed with the credential redacted", reason, message)
			}
		})
	}
}

func TestAcceptedImportIsNotRefusedByTheBackstop(t *testing.T) {
	h := newHarness(t, importingVolume(), standardClass(), pullSecret())
	h.volumes.eps.record(true, nil)
	h.startImport(t)

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	if n := h.calls.count(createMethod); n != 1 {
		t.Fatalf("%d CreateVolume calls, want 1: the backend accepted the import, so it is polled", n)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseAvailable || reason != storagev1alpha1.ReasonReady {
		t.Fatalf("status %s, %s %q; want Available, not SourceInvalid", phase, reason, message)
	}
}

// TestEndpointsRecordReadinessAndCapabilitiesTogether: a failed check takes the
// readiness and nothing else. Whether the backend delegates is the word of the last
// check that passed: a cell asks an endpoint that is not ready about its hosts.
func TestEndpointsRecordReadinessAndCapabilitiesTogether(t *testing.T) {
	eps := &endpoints{}
	for range 2 {
		if s := eps.load(); s.ready || s.capabilities != nil || s.delegates() {
			t.Fatalf("before a check passed: %+v, want not ready and no capabilities", s)
		}
		eps.record(false, nil)
	}
	want := []string{storagev1alpha1.VolumePoolCapabilityOCIDisk, storagev1alpha1.VolumePoolCapabilityDelegation}
	caps := slices.Clone(want)
	eps.record(true, caps)
	before := eps.load()
	caps[0] = "changed"
	for range 2 {
		eps.record(false, nil)
		if s := eps.load(); s.ready || eps.Ready() || !slices.Equal(s.capabilities, want) || !s.delegates() {
			t.Fatalf("after a failed check: %+v, want not ready, and the capabilities of the last one that passed", s)
		}
	}
	if !before.ready || !slices.Equal(before.capabilities, want) {
		t.Fatalf("a state read before is %+v; want it unchanged by the caller's slice or a later record", before)
	}
	eps.record(true, want[:1])
	if s := eps.load(); !s.ready || s.delegates() {
		t.Fatalf("after a check that passed without delegation: %+v, want ready, and no delegation", s)
	}
}

// forbidSecrets makes the API server refuse h's reads of Secrets while *forbidden.
func (h *harness) forbidSecrets(forbidden *bool) {
	h.getErr = func(obj client.Object) error {
		if _, ok := obj.(*corev1.Secret); ok && *forbidden {
			return apierrors.NewForbidden(corev1.Resource("secrets"), "regcred", errors.New("RBAC: the-account has no get"))
		}
		return nil
	}
}

// A Volume whose pull Secret the provider may not read says so, and goes on once the right
// is there. Until then the backend is not called, also for an accepted import: a poll
// without credentials would resume one that was interrupted, and end it for good.
func TestForbiddenPullSecretWaitsAndRecovers(t *testing.T) {
	refused := failedVolume(storagev1alpha1.ReasonSourceTooLarge)
	refused.Status.Handle = ""
	for name, c := range map[string]struct {
		vol   *storagev1alpha1.Volume
		phase storagev1alpha1.VolumePhase
	}{
		"before the import":               {sourcedVolume(), storagev1alpha1.VolumePhasePending},
		"accepted import":                 {importingVolume(), storagev1alpha1.VolumePhaseProvisioning},
		"refused as too large, and grown": {refused, storagev1alpha1.VolumePhasePending},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, c.vol, standardClass(), pullSecret())
			forbidden := true
			h.forbidSecrets(&forbidden)

			res, err := h.volumes.Reconcile(t.Context(), volumeKey)
			if err != nil || res.RequeueAfter != DefaultResyncInterval {
				t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
			}
			if n := h.calls.count(createMethod); n != 0 {
				t.Fatalf("%d CreateVolume calls while the pull Secret cannot be read", n)
			}
			phase, reason, message := h.lastVolumeStatus(t)
			if phase != c.phase || reason != storagev1alpha1.ReasonSourcePullFailed || message != "pull secret ns/regcred: the provider may not read it" {
				t.Fatalf("status %s, %s %q; want %s, SourcePullFailed, in our own words", phase, reason, message, c.phase)
			}
			waiting := c.vol.DeepCopy()
			waiting.Status.Phase = phase
			waiting.Status.Conditions = []metav1.Condition{{Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message, ObservedGeneration: waiting.Generation}}
			if HeldVolume(waiting) {
				t.Fatal("the Volume is held, and not looked at again")
			}

			// The backend forgot the import, as after a restart: the poll that begins it
			// again has the credentials, and the one after it finds the volume ready.
			forbidden = false
			for range 2 {
				if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
					t.Fatal(err)
				}
			}
			if auth := h.backend.Source("v-uid").GetOci().GetRegistryAuth(); auth.GetUsername() != "alice" {
				t.Fatalf("the backend holds %v, want alice's credentials", auth)
			}
			if phase, reason, message := h.lastVolumeStatus(t); phase != storagev1alpha1.VolumePhaseAvailable {
				t.Fatalf("status %s, %s %q; want Available", phase, reason, message)
			}
		})
	}
}

// A Volume that the backend Failed keeps its reason: nothing is left to wait for.
func TestForbiddenPullSecretKeepsAFailedImport(t *testing.T) {
	h := newHarness(t, failedVolume(storagev1alpha1.ReasonSourceTooLarge), standardClass(), pullSecret())
	h.backend.FailImport(testReference, "", "the disk is 2 TiB")
	h.startImport(t)
	forbidden := true
	h.forbidSecrets(&forbidden)
	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	if phase, reason, message := h.lastVolumeStatus(t); phase != storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourceTooLarge {
		t.Fatalf("status %s, %s %q; want Failed, SourceTooLarge as before", phase, reason, message)
	}
}

// A missing pull Secret does not hold a Volume that was refused as too large and grown since.
func TestMissingPullSecretDoesNotHoldAGrownVolume(t *testing.T) {
	vol := failedVolume(storagev1alpha1.ReasonSourceTooLarge)
	vol.Status.Handle = ""
	h := newHarness(t, vol, standardClass())
	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	if phase, reason, message := h.lastVolumeStatus(t); phase != storagev1alpha1.VolumePhasePending || reason != storagev1alpha1.ReasonSourcePullFailed {
		t.Fatalf("status %s, %s %q; want Pending, SourcePullFailed", phase, reason, message)
	}
}

func TestImportOnABackendThatRoundsUpKeepsTheCreationSize(t *testing.T) {
	grown := importingVolume()
	grown.Generation = 2
	h := newHarness(t, grown, standardClass(), pullSecret())
	h.backend.SetImportDelay(time.Hour)
	h.startImport(t)
	// The backend reports the volume a MiB larger than it was asked for.
	h.calls.answer = func(method string, reply any) {
		if r, ok := reply.(*volumeruntimev1alpha1.CreateVolumeResponse); ok {
			r.GetVolume().SizeBytes += 1 << 20
		}
	}

	if _, err := h.volumes.Reconcile(t.Context(), volumeKey); err != nil {
		t.Fatal(err)
	}
	if got := h.lastVolumeCapacity(t); got.Cmp(resource.MustParse("10Gi")) != 0 {
		t.Fatalf("capacity %s while importing, want the creation size 10Gi: the next poll repeats it", got.String())
	}
}

// A backend that refuses a source it does not import (UNSUPPORTED), though
// its pool advertised the capability, is treated as the backstop treats a
// pool without it: SourceInvalid, the phase kept, retried after the resync
// interval, never Failed.
func TestUnsupportedSourceIsRetriedAsSourceInvalid(t *testing.T) {
	h := newHarness(t, sourcedVolume(), standardClass(), pullSecret())
	h.calls.failWith(createMethod, eristatus.Unsupported("this backend imports no oci sources"))

	for range 2 {
		res, err := h.volumes.Reconcile(t.Context(), volumeKey)
		if err != nil || res.RequeueAfter != DefaultResyncInterval {
			t.Fatalf("Reconcile = %+v, %v; want a requeue after the resync interval", res, err)
		}
	}
	if n := h.calls.count(createMethod); n != 2 {
		t.Fatalf("%d CreateVolume calls, want 2: an UNSUPPORTED source is retried", n)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase == storagev1alpha1.VolumePhaseFailed || reason != storagev1alpha1.ReasonSourceInvalid || !strings.Contains(message, "imports no oci sources") {
		t.Fatalf("status %s, %s %q; want SourceInvalid with the backend's message, not Failed", phase, reason, message)
	}
}

// failedVolume is sourcedVolume Failed with reason at generation 1, its
// handle recorded, grown since to 20Gi (generation 2).
func failedVolume(reason string) *storagev1alpha1.Volume {
	vol := importingVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseFailed
	vol.Status.Conditions[0].Reason, vol.Status.Conditions[0].Message = reason, "the disk is 2 TiB"
	vol.Generation = 2
	vol.Spec.Size = resource.MustParse("20Gi")
	return vol
}

// A Volume whose import FAILED for its source, grown since, meets the
// backend's size CONFLICT: it stays Failed with its source reason, and says
// it must be re-created, rather than going back to Provisioning for good.
func TestGrowingAFailedImportKeepsItFailed(t *testing.T) {
	for _, reason := range []string{storagev1alpha1.ReasonSourceTooLarge, storagev1alpha1.ReasonSourceRejected, storagev1alpha1.ReasonSourcePullFailed} {
		t.Run(reason, func(t *testing.T) {
			h := newHarness(t, failedVolume(reason), standardClass(), pullSecret())
			h.backend.FailImport(testReference, "", "the disk is 2 TiB")
			h.startImport(t)

			res, err := h.volumes.Reconcile(t.Context(), volumeKey)
			if err != nil || res != (ctrl.Result{}) {
				t.Fatalf("Reconcile = %+v, %v; want no requeue: the Volume is held", res, err)
			}
			for _, a := range h.applies() {
				if v, ok := a.(*storageac.VolumeApplyConfiguration); ok && v.Status != nil && *v.Status.Phase != storagev1alpha1.VolumePhaseFailed {
					t.Fatalf("the Volume went %s; want it Failed throughout", *v.Status.Phase)
				}
			}
			phase, got, message := h.lastVolumeStatus(t)
			if phase != storagev1alpha1.VolumePhaseFailed || got != reason || !strings.Contains(message, "re-created") {
				t.Fatalf("status %s, %s %q; want Failed, %s, saying it must be re-created", phase, got, message, reason)
			}
			held := failedVolume(reason)
			held.Status.Conditions[0].Message, held.Status.Conditions[0].ObservedGeneration = message, held.Generation
			if !HeldVolume(held) {
				t.Fatal("a Volume Failed for its source at its generation is not held")
			}
		})
	}
}

// A Volume refused at create as too large, grown since, may fit now: the
// backend has no volume, so the grown size is a first CreateVolume.
func TestGrowingAVolumeRefusedAsTooLargeAtCreateImportsIt(t *testing.T) {
	vol := failedVolume(storagev1alpha1.ReasonSourceTooLarge)
	vol.Status.Handle = ""
	h := newHarness(t, vol, standardClass(), pullSecret())
	h.backend.SetSourceSize(testReference, 15*gi)
	h.backend.SetImportDelay(time.Hour)

	res, err := h.volumes.Reconcile(t.Context(), volumeKey)
	if err != nil || res.RequeueAfter != DefaultResyncInterval {
		t.Fatalf("Reconcile = %+v, %v; want the import polled", res, err)
	}
	phase, reason, message := h.lastVolumeStatus(t)
	if phase != storagev1alpha1.VolumePhaseProvisioning || reason != storagev1alpha1.ReasonImporting {
		t.Fatalf("status %s, %s %q; want Provisioning, Importing", phase, reason, message)
	}
	if got := h.lastVolumeCapacity(t); got.Cmp(resource.MustParse("20Gi")) != 0 {
		t.Fatalf("capacity %s, want the grown creation size 20Gi", got.String())
	}
}
