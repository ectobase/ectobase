// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Live-migration plan LM5: the holder records its release of a volume
// grant copy (AnnotationHolderReleased) in the write that drops its
// finalizer, only once its host deleted the machine and its VolumePlugin
// answered Unstage, and only for a copy no holder takes again.

func TestReleaseRecordsTheHolderRelease(t *testing.T) {
	h := deletedWithRoot(t)
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
	if !h.holderReleaseRecorded("web.root") {
		t.Fatal("the release of a deleted instance's copy after Unstage records nothing")
	}
}

func TestReleaseRecordsAnUnstageNotFound(t *testing.T) {
	h := deletedWithRoot(t)
	h.calls.failWith(unstageMethod, status.Error(codes.NotFound, "injected"))
	h.reconcileOK(t)
	if !h.holderReleaseRecorded("web.root") {
		t.Fatal("Unstage answered NotFound (nothing staged): the release records nothing")
	}
}

// Without a VolumePlugin nothing answered Unstage: no evidence.
func TestReleaseWithoutAVolumePluginRecordsNothing(t *testing.T) {
	inst := boundInstance(deleting, withVolumes("root"))
	root := volumeGrant("root", connected, withVolumeUID)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.running(t, "root")
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
	if h.holderReleaseRecorded("web.root") {
		t.Fatal("a release without a VolumePlugin's Unstage recorded the holder's release")
	}
}

// A rejected instance's copies go with it to its next host: their release
// records nothing, and they are taken again there.
func TestRejectedReleaseRecordsNothing(t *testing.T) {
	rejected := func(inst *runtimev1alpha1.MachineInstance) {
		inst.Status.Host = testHost
		inst.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady,
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, LastTransitionTime: metav1.NewTime(time.Unix(1, 0))})
	}
	inst := boundInstance(rejected, withVolumes("root"))
	root := volumeGrant("root", connected, withVolumeUID)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.withVolumePlugin(t)
	h.running(t, "root")
	h.staged(t, inst, root)
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || set {
		t.Fatalf("web.root's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
	if h.holderReleaseRecorded("web.root") {
		t.Fatal("a rejected instance's copy, which its next host takes, recorded the holder's release")
	}
}

// A hot-unplugged volume whose copy is not being deleted may be named
// again: its release records nothing. One being deleted records it.
func TestRemovedVolumeRecordsOnlyACopyBeingDeleted(t *testing.T) {
	h := runningWithData(t)
	h.reconcileOK(t)
	if applied, set := h.volumeFinalizerApplied("web.data"); !applied || set {
		t.Fatalf("web.data's finalizer applied=%v set=%v, want it dropped", applied, set)
	}
	if h.holderReleaseRecorded("web.data") {
		t.Fatal("a removed volume whose copy lives recorded the holder's release")
	}

	root, data := volumeGrant("root", connected, withVolumeUID), volumeGrant("data", connected, withVolumeUID, terminatingVolume)
	h = newHarness(t, boundInstance(withVolumes("root", "data")), boundGrant(withFinalizer), root, data)
	h.withVolumePlugin(t)
	h.running(t, "root", "data")
	h.staged(t, boundInstance(withVolumes("root", "data")), root, data)
	h.reconcileOK(t)
	if !h.holderReleaseRecorded("web.data") {
		t.Fatal("a removed volume whose copy is being deleted recorded nothing")
	}
}

// A copy its holder released is never taken again.
func TestAReleasedCopyIsNotReady(t *testing.T) {
	inst := boundInstance(withVolumes("root"))
	va := volumeGrant("root", connected, withVolumeUID)
	va.OwnerReferences[0].UID = inst.UID
	if !volumeReadyFor(va, inst) {
		t.Fatal("the fixture's copy is not ready")
	}
	va.Annotations = map[string]string{runtimev1alpha1.AnnotationHolderReleased: "true"}
	if volumeReadyFor(va, inst) {
		t.Fatal("a released copy is ready")
	}
}
