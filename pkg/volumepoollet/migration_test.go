// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

func TestPromoteNeeded(t *testing.T) {
	va := placedGrant()
	ready := func(reason string) []metav1.Condition {
		return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: reason}}
	}
	if PromoteNeeded(va) {
		t.Error("an Active grant never published")
	}
	va.Status.Conditions = ready(runtimev1alpha1.ReasonMigrationTarget)
	if !PromoteNeeded(va) {
		t.Error("a grant published as a target whose mode turned Active")
	}
	va.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	if PromoteNeeded(va) {
		t.Error("a target still")
	}
	va.Spec.Mode, va.Status.Conditions = runtimev1alpha1.GrantModeActive, ready(runtimev1alpha1.ReasonReady)
	if PromoteNeeded(va) {
		t.Error("a grant published Active")
	}
}

// TestGrantPublishedAsATargetIsPromotedOnceItTurnsActive drives the dual
// hold of migration spec §3.3 and the promote of §3.7.4 on the fake backend.
func TestGrantPublishedAsATargetIsPromotedOnceItTurnsActive(t *testing.T) {
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	class := standardClass()
	class.Spec.LiveMigration = true
	target := placedGrant()
	target.Name, target.UID, target.Spec.InstanceName = "web.e2.root", "va-2", "web.e2"
	target.Spec.Epoch, target.Spec.Mode = 2, runtimev1alpha1.GrantModeMigrationTarget
	target.Finalizers = []string{storagev1alpha1.FinalizerVolumePoollet}
	h := newHarness(t, vol, class, target)
	ctx := t.Context()
	if _, err := h.backend.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	source := &volumeruntimev1alpha1.PublishRequest{AttachmentId: "va-1", VolumeId: "v-uid", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}
	if _, err := h.backend.Publish(ctx, source); err != nil {
		t.Fatal(err)
	}
	lastStatus := func() *runtimeac.VolumeAttachmentApplyConfiguration {
		applies := h.applies()
		for i := len(applies) - 1; i >= 0; i-- {
			if va, ok := applies[i].(*runtimeac.VolumeAttachmentApplyConfiguration); ok && va.Status != nil {
				return va
			}
		}
		return nil
	}
	key := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web.e2.root"}}

	if _, err := h.grants.Reconcile(ctx, key); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := lastStatus()
	if got == nil || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonMigrationTarget || got.Status.LiveMigration == nil || !*got.Status.LiveMigration {
		t.Fatalf("a target publication: %+v", got)
	}
	if !h.backend.Usable("va-1") || !h.backend.Usable("va-2") {
		t.Fatal("source and target both hold the volume: the dual hold")
	}

	// Turn the grant Active, as the instance controller does once the epoch reaches it.
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(ctx, key.NamespacedName, va); err != nil {
		t.Fatal(err)
	}
	va.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := h.grants.Update(ctx, va); err != nil {
		t.Fatal(err)
	}
	va.Status.Phase, va.Status.Context = runtimev1alpha1.GrantPhaseReady, []byte("ctx")
	va.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonMigrationTarget, ObservedGeneration: va.Generation, LastTransitionTime: metav1.Now()}}
	if err := h.grants.Status().Update(ctx, va); err != nil {
		t.Fatal(err)
	}
	if _, err := h.grants.Reconcile(ctx, key); err != nil {
		t.Fatalf("Reconcile after the flip: %v", err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName); n != 1 {
		t.Fatalf("%d Promote calls, want one", n)
	}
	got = lastStatus()
	if got == nil || got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 2 || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonReady {
		t.Fatalf("after the promote: %+v", got)
	}
	if _, err := h.backend.Publish(ctx, source); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("a Publish at the old epoch after the promote: %v, want STALE_EPOCH", err)
	}
}
