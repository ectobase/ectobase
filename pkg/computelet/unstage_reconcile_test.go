// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// staged makes the fake VolumePlugin hold, journaled, what
// realize staged for inst: one staging per volume grant copy in vas. It returns their devices.
func (h *harness) staged(t *testing.T, inst *runtimev1alpha1.MachineInstance, vas ...*runtimev1alpha1.VolumeAttachment) (devices []*corev1alpha1.VolumeDevice) {
	t.Helper()
	for _, va := range vas {
		req, err := StageRequest(inst, va)
		if err != nil {
			t.Fatal(err)
		}
		req.Host = &corev1alpha1.HostIncarnation{Name: testHost, Uid: testHostUID, Generation: testGeneration}
		if a := va.Status.Authorization; a != nil {
			req.Connection.Credential = a.Credential
		}
		staged, err := h.volumePluginC.Stage(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		devices = append(devices, staged.GetDevice())
	}
	return devices
}

// deletedWithRoot is a deleting boundInstance with the volume root, staged
// on the harness's VolumePlugin, running on its host with root plugged.
func deletedWithRoot(t *testing.T) *harness {
	t.Helper()
	inst := boundInstance(deleting, withVolumes("root"))
	root := volumeGrant("root", connected)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.running(t, "root")
	h.staged(t, inst, root)
	return h
}

func TestReleaseUnstagesOnlyOnceTheMachineIsDeleted(t *testing.T) {
	h := deletedWithRoot(t)
	failing := &failingMachines{MachineRuntimeClient: h.machineC, del: status.Error(codes.Unavailable, "the hypervisor is busy")}
	h.r.machines = failing

	if _, err := h.reconcile(t); err == nil {
		t.Fatal("reconcile succeeded although DeleteMachine failed")
	}
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls while the machine may still use the disk", n)
	}
	if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
		t.Fatal("web.root was let go before the machine was deleted")
	}

	failing.del = nil
	h.reconcileOK(t)
	unstage, ok := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest)
	if !ok || unstage.GetAttachmentId() != "cv-web-root.1" || unstage.GetVolumeId() != "vu-root" || unstage.GetEpoch() != 1 {
		t.Fatalf("Unstage %v, want cv-web-root, vu-root, epoch 1", unstage)
	}
	if ids := h.volumePlugin.AttachmentIDs(); len(ids) != 0 {
		t.Fatalf("the VolumePlugin still stages %v", ids)
	}
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

func TestReleaseHoldsACopyWhileUnstageFails(t *testing.T) {
	h := deletedWithRoot(t)
	h.calls.failWith(unstageMethod, status.Error(codes.Unavailable, "injected"))

	if _, err := h.reconcile(t); status.Code(err) != codes.Unavailable {
		t.Fatalf("reconcile: %v, want the Unavailable Unstage", err)
	}
	if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
		t.Fatal("web.root was let go although it is still staged")
	}

	h.calls.failWith(unstageMethod, nil)
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

// NotFound counts for a volume that the journal has no OK Stage of. For one that it has,
// the plugin has lost its state: see TestAForgottenVolumeStaysHeld.
func TestReleaseCountsUnstageNotFoundAsDone(t *testing.T) {
	h := neverRealized(t, connected, boundAt(1))
	h.calls.failWith(unstageMethod, status.Error(codes.NotFound, "injected"))

	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

// runningWithData is boundInstance running with root and data plugged and
// staged, data since removed from the instance.
func runningWithData(t *testing.T) *harness {
	t.Helper()
	root, data := volumeGrant("root", connected), volumeGrant("data", connected)
	h := newHarness(t, boundInstance(withVolumes("root")), boundGrant(withFinalizer), root, data)
	h.running(t, "root", "data")
	h.staged(t, boundInstance(withVolumes("root", "data")), root, data)
	return h
}

func TestRemovedVolumeIsUnstagedOnceItIsUnplugged(t *testing.T) {
	h := runningWithData(t)
	failing := &failingMachines{MachineRuntimeClient: h.machineC, detach: status.Error(codes.Unavailable, "the hypervisor is busy")}
	h.r.machines = failing

	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls while data is still plugged", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonVolumeDetachFailed {
		t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonVolumeDetachFailed)
	}

	failing.detach = nil
	h.reconcileOK(t)
	if unstage := h.calls.lastRequest(unstageMethod).(*volumepluginv1alpha1.UnstageRequest); unstage.GetAttachmentId() != "cv-web-data.1" {
		t.Fatalf("Unstage %v, want cv-web-data", unstage)
	}
	if ids := h.volumePlugin.AttachmentIDs(); !slices.Equal(ids, []string{"cv-web-root.1"}) {
		t.Fatalf("the VolumePlugin stages %v, want only cv-web-root", ids)
	}
	if got := h.plugged(t); !slices.Equal(got, []string{"root"}) {
		t.Fatalf("the machine has %v plugged, want only root", got)
	}
	if applied, set := h.volumeFinalizerApplied("web.data"); !applied || set {
		t.Fatalf("web.data's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

func TestRemovedVolumeStaysHeldWhileUnstageFails(t *testing.T) {
	h := runningWithData(t)
	h.calls.failWith(unstageMethod, status.Error(codes.Unavailable, "injected"))

	h.reconcileOK(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonVolumeDetachFailed {
		t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonVolumeDetachFailed)
	}
	if applied, _ := h.volumeFinalizerApplied("web.data"); applied {
		t.Fatal("web.data was let go although it is still staged")
	}

	h.calls.failWith(unstageMethod, nil)
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.data"); !applied || set {
		t.Fatalf("web.data's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}

func TestBootVolumeIsNeverUnstagedWhileTheMachineRuns(t *testing.T) {
	root, data := volumeGrant("root", connected), volumeGrant("data", connected)
	h := newHarness(t, boundInstance(withVolumes("data")), boundGrant(withFinalizer), root, data)
	h.running(t, "root", "data")
	h.staged(t, boundInstance(withVolumes("root", "data")), root, data)

	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls for the boot volume of a running machine", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonBootVolumeInUse {
		t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonBootVolumeInUse)
	}
}

// A live migration holds every volume of its source, a removed one too: the
// hypervisor still transfers the source's disks, so none is unstaged under
// it, and the removed volume keeps its copy.
func TestNothingIsUnstagedWhileAMigrationHoldsTheSource(t *testing.T) {
	root, data := volumeGrant("root", connected), volumeGrant("data", connected)
	h := newHarness(t, boundInstance(withVolumes("root"), migratingTo(testEndpoint)), boundGrant(withFinalizer), root, data)
	h.running(t, "root", "data")
	h.staged(t, boundInstance(withVolumes("root", "data")), root, data)
	h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)

	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls while the migration holds the source", n)
	}
	if applied, _ := h.volumeFinalizerApplied("web.data"); applied {
		t.Fatal("web.data was let go while the migration holds the source")
	}
	if ids := h.volumePlugin.AttachmentIDs(); !slices.Equal(ids, []string{"cv-web-data.1", "cv-web-root.1"}) {
		t.Fatalf("the VolumePlugin stages %v, want both volumes still", ids)
	}
}

// A volume grant copy without its ids was never staged under them: release
// has nothing to unstage for it, and lets it go rather than hold it, and
// with it the Volume, forever.
func TestReleaseLetsACopyWithoutIDsGo(t *testing.T) {
	inst := boundInstance(deleting, withVolumes("root"))
	root := volumeGrant("root", connected, withoutVolumeUID)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.running(t, "root")

	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls for a copy without ids", n)
	}
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}
