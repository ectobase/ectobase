// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

func TestPromoteOnConflict(t *testing.T) {
	va := placedGrant()
	va.Spec.Epoch = 2
	conflict, modeConflict := eristatus.Conflict("taken"), eristatus.ModeConflict("no target")
	if !PromoteOnConflict(va, conflict) || !PromoteOnConflict(va, modeConflict) {
		t.Error("an Active grant not promoted at its epoch whose Publish conflicted")
	}
	if PromoteOnConflict(va, nil) {
		t.Error("a Publish that went through")
	}
	if PromoteOnConflict(va, eristatus.StaleEpoch("stale")) || PromoteOnConflict(va, status.Error(codes.Unavailable, "down")) {
		t.Error("a Publish that failed otherwise")
	}
	va.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
	if PromoteOnConflict(va, conflict) {
		t.Error("a target still")
	}
	va.Spec.Mode, va.Status.PromotedEpoch = runtimev1alpha1.GrantModeActive, 2
	if PromoteOnConflict(va, conflict) {
		t.Error("a grant promoted at its epoch already")
	}
	va.Status.PromotedEpoch = 1
	if !PromoteOnConflict(va, conflict) {
		t.Error("a grant promoted at an earlier epoch only")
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
	target.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	target.Status.HostBinding = targetBinding
	h := newHarness(t, vol, class, sourceGrant(), target, targetReport())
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
	asTarget := got.Status.Authorization
	if asTarget == nil || *asTarget.BindingRevision != 1 || h.backend.Authorization("va-2").GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Fatalf("the target's authorization %+v, want one of its binding, held as a target", asTarget)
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
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName); n != 2 {
		t.Fatalf("%d Promote calls, want one beside the source and one after its release", n)
	}
	got = lastStatus()
	if got == nil || got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 2 || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonReady {
		t.Fatalf("after the promote: %+v", got)
	}
	if a := got.Status.Authorization; a == nil || *a.BindingRevision != 1 || string(a.Credential) != string(asTarget.Credential) {
		t.Fatalf("the promote changed the authorization: %+v, want %+v", a, asTarget)
	}
	if _, err := h.backend.Publish(ctx, source); eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("a Publish at the old epoch after the promote: %v, want STALE_EPOCH", err)
	}
}

// targetBinding is the binding of the target's grant in these tests, and
// targetReport the pool's report of its host.
var targetBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: "h2", UID: "h2-uid", Generation: "x"}, InstanceUID: "test-instance-uid", MachineEpoch: 5}

func targetReport() *runtimev1alpha1.HostProviderStatus {
	return &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-a-uid", "h2-uid", runtimev1alpha1.ProviderVolumePool, "")},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: targetBinding.HostRef, Addresses: []string{"192.0.2.2"}}}
}

// publishedTarget is a harness holding web.e2.root, a grant published as the
// live migration target of web.e1.root's volume at epoch 2, with the source
// va-1 active at epoch 1. It returns the harness and the target's key.
func publishedTarget(t *testing.T) (*harness, ctrl.Request) {
	t.Helper()
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	class := standardClass()
	class.Spec.LiveMigration = true
	target := placedGrant()
	target.Name, target.UID, target.Spec.InstanceName = "web.e2.root", "va-2", "web.e2"
	target.Spec.Epoch, target.Spec.Mode = 2, runtimev1alpha1.GrantModeMigrationTarget
	target.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	target.Status.HostBinding = targetBinding
	h := newHarness(t, vol, class, sourceGrant(), target, targetReport())
	ctx := t.Context()
	if _, err := h.backend.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.backend.Publish(ctx, sourcePublish); err != nil {
		t.Fatal(err)
	}
	key := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web.e2.root"}}
	if _, err := h.grants.Reconcile(ctx, key); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := h.lastGrantStatus(); got == nil || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonMigrationTarget {
		t.Fatalf("a target publication: %+v", got)
	}
	return h, key
}

// sourceGrant is the grant sourcePublish is of.
func sourceGrant() *runtimev1alpha1.VolumeAttachment {
	va := placedGrant()
	va.UID = "va-1"
	return va
}

// sourcePublish is the source's publication in publishedTarget.
var sourcePublish = &volumeruntimev1alpha1.PublishRequest{AttachmentId: "va-1", VolumeId: "v-uid", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}

// lastGrantStatus returns the last VolumeAttachment status apply.
func (h *harness) lastGrantStatus() *runtimeac.VolumeAttachmentApplyConfiguration {
	applies := h.applies()
	for i := len(applies) - 1; i >= 0; i-- {
		if va, ok := applies[i].(*runtimeac.VolumeAttachmentApplyConfiguration); ok && va.Status != nil {
			return va
		}
	}
	return nil
}

// flip turns the grant at key Active, as the instance controller does once
// the epoch reaches it, and stores ready as its Ready condition, as an
// earlier pass may have left it.
func (h *harness) flip(t *testing.T, key ctrl.Request, ready metav1.Condition) {
	t.Helper()
	ctx := t.Context()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(ctx, key.NamespacedName, va); err != nil {
		t.Fatal(err)
	}
	va.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := h.grants.Update(ctx, va); err != nil {
		t.Fatal(err)
	}
	va.Status.Phase, va.Status.Context, va.Status.LiveMigration = runtimev1alpha1.GrantPhaseReady, []byte("ctx"), true
	ready.Type, ready.ObservedGeneration, ready.LastTransitionTime = runtimev1alpha1.ConditionReady, va.Generation, metav1.Now()
	va.Status.Conditions = []metav1.Condition{ready}
	if err := h.grants.Status().Update(ctx, va); err != nil {
		t.Fatal(err)
	}
}

// TestFlippedTargetIsPromotedWhateverItsReadyShows is the reviewer's
// experiment: a failed pass overwrote Ready's MigrationTarget reason, yet the
// flipped target is promoted and turns Ready, as the backend's CONFLICT to
// its ACTIVE Publish says it still holds the target.
func TestFlippedTargetIsPromotedWhateverItsReadyShows(t *testing.T) {
	h, key := publishedTarget(t)
	h.flip(t, key, notReady(runtimev1alpha1.ReasonConflict, "publishing: taken"))
	if _, err := h.grants.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("Reconcile after the flip: %v", err)
	}
	if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName); n != 2 {
		t.Fatalf("%d Promote calls, want one beside the source and one after its release", n)
	}
	got := h.lastGrantStatus()
	if got == nil || got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 2 ||
		*got.Status.Conditions[0].Status != metav1.ConditionTrue || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonReady {
		t.Fatalf("after the flip: %+v, want Ready=True/Ready, promotedEpoch 2", got)
	}
}

// promoteThenFail is a client connection whose Publish calls fail with err
// once a Promote went through.
type promoteThenFail struct {
	*countingConn
	err      error
	promoted bool
}

func (c *promoteThenFail) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if method == volumeruntimev1alpha1.VolumeRuntime_Publish_FullMethodName && c.promoted {
		return c.err
	}
	err := c.countingConn.Invoke(ctx, method, args, reply, opts...)
	if method == volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName && err == nil {
		c.promoted = true
	}
	return err
}

// TestPromotedEpochSurvivesAFailedPublish: a Publish that fails after the
// Promote went through keeps the promote in the status it writes, or writes
// it alone when the failure is transient.
func TestPromotedEpochSurvivesAFailedPublish(t *testing.T) {
	for name, tc := range map[string]struct {
		err    error
		reason string
	}{
		"invalid":   {status.Error(codes.InvalidArgument, "bad"), runtimev1alpha1.ReasonInvalid},
		"conflict":  {eristatus.Conflict("taken"), runtimev1alpha1.ReasonConflict},
		"transient": {status.Error(codes.Unavailable, "down"), runtimev1alpha1.ReasonMigrationTarget},
	} {
		t.Run(name, func(t *testing.T) {
			h, key := publishedTarget(t)
			h.flip(t, key, grantedAsTarget())
			h.grants.volumes = volumeruntimev1alpha1.NewVolumeRuntimeClient(&promoteThenFail{countingConn: h.calls, err: tc.err})
			_, _ = h.grants.Reconcile(t.Context(), key)
			if n := h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Promote_FullMethodName); n != 2 {
				t.Fatalf("%d Promote calls, want one beside the source and one after its release", n)
			}
			got := h.lastGrantStatus()
			if got == nil || got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 2 || *got.Status.Conditions[0].Reason != tc.reason {
				t.Fatalf("after the failed Publish: %+v, want Ready reason %s and promotedEpoch 2", got, tc.reason)
			}
			if got.Status.LiveMigration == nil || !*got.Status.LiveMigration {
				t.Fatalf("the failed pass dropped liveMigration: %+v", got.Status)
			}
		})
	}
}

// TestConflictOfAGrantHoldingNoTargetIsReportedAsSuch: an ACTIVE Publish
// that conflicts because another holder is the target at the grant's epoch
// tries a Promote, which finds nothing of the grant's to promote: the grant
// reports the Publish's Conflict, not the Promote's NotFound as a lost
// volume, and claims no promote.
func TestConflictOfAGrantHoldingNoTargetIsReportedAsSuch(t *testing.T) {
	h, _ := publishedTarget(t)
	other := placedGrant()
	other.Name, other.UID, other.Spec.InstanceName, other.Spec.Epoch = "web.e3.root", "va-3", "web.e3", 2
	other.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	if err := h.grants.Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	other.Status.HostBinding = targetBinding
	if err := h.grants.Status().Update(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	key := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(other)}
	if _, err := h.grants.Reconcile(t.Context(), key); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := h.lastGrantStatus()
	if got == nil || *got.Name != "web.e3.root" || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonConflict || got.Status.PromotedEpoch != nil {
		t.Fatalf("got %+v, want Ready=False/Conflict and no promotedEpoch", got)
	}
	if !h.backend.Usable("va-1") || !h.backend.Usable("va-2") {
		t.Fatal("the source and the target still hold the volume")
	}
}

// activeGrant is a harness holding placedGrant, Active at epoch 1 and
// showing liveMigration shown, of a created Volume of a class whose
// liveMigration is class.
func activeGrant(t *testing.T, class, shown bool) *harness {
	t.Helper()
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	sc := standardClass()
	sc.Spec.LiveMigration = class
	va := placedGrant()
	va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	va.Status.LiveMigration = shown
	h := newHarness(t, vol, sc, va)
	if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestGrantLiveMigrationIsItsClass(t *testing.T) {
	h := activeGrant(t, false, true)
	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := h.lastGrantStatus(); got == nil || got.Status.LiveMigration != nil {
		t.Fatalf("got %+v, want liveMigration removed: the class does not allow it", got)
	}

	h = activeGrant(t, true, false)
	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := h.lastGrantStatus(); got == nil || got.Status.LiveMigration == nil || !*got.Status.LiveMigration {
		t.Fatalf("got %+v, want liveMigration: the class allows it", got)
	}
}

// TestFailedGrantWritesItsClassLiveMigration: a failed Publish writes the
// liveMigration its class says, not the one the grant shows.
func TestFailedGrantWritesItsClassLiveMigration(t *testing.T) {
	h := activeGrant(t, true, false)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Publish_FullMethodName, status.Error(codes.InvalidArgument, "bad"))
	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := h.lastGrantStatus()
	if got == nil || *got.Status.Conditions[0].Reason != runtimev1alpha1.ReasonInvalid || got.Status.LiveMigration == nil || !*got.Status.LiveMigration {
		t.Fatalf("got %+v, want Ready=False/Invalid with the class's liveMigration", got)
	}
}

// TestGrantKeepsLiveMigrationWhileItsClassCannotBeRead: a class read that
// fails other than NotFound keeps the liveMigration the grant shows, and
// the pass is retried; a class that is gone does not allow it.
func TestGrantKeepsLiveMigrationWhileItsClassCannotBeRead(t *testing.T) {
	h := activeGrant(t, false, true)
	h.getErr = func(obj client.Object) error {
		if _, ok := obj.(*storagev1alpha1.VolumeClass); ok {
			return apierrors.NewServerTimeout(storagev1alpha1.Resource("volumeclasses"), "get", 1)
		}
		return nil
	}
	if _, err := h.grants.Reconcile(t.Context(), grantKey); err == nil {
		t.Fatal("a pass that could not read the class is not retried")
	}
	if got := h.lastGrantStatus(); got == nil || got.Status.LiveMigration == nil || !*got.Status.LiveMigration {
		t.Fatalf("got %+v, want the grant published with the liveMigration it shows", got)
	}

	h = activeGrant(t, false, true)
	h.getErr = func(obj client.Object) error {
		if _, ok := obj.(*storagev1alpha1.VolumeClass); ok {
			return apierrors.NewNotFound(storagev1alpha1.Resource("volumeclasses"), "standard")
		}
		return nil
	}
	if _, err := h.grants.Reconcile(t.Context(), grantKey); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := h.lastGrantStatus(); got == nil || got.Status.LiveMigration != nil {
		t.Fatalf("got %+v, want liveMigration removed: the class is gone", got)
	}
}

// TestSetStatusRecordsTheFacts: setStatus records the facts it wrote on the
// grant, so a later write of the same pass compares against them.
func TestSetStatusRecordsTheFacts(t *testing.T) {
	va := placedGrant()
	h := newHarness(t, va)
	facts := grantFacts{liveMigration: true, promotedEpoch: 1, authorization: authorization{
		granted:   &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: targetBinding.HostRef, Credential: []byte("k")},
		condition: authorized(va, metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized, "yes")}}
	if err := h.grants.setStatus(t.Context(), va, runtimev1alpha1.GrantPhaseReady, []byte("ctx"), granted(), facts); err != nil {
		t.Fatal(err)
	}
	if got := factsOf(va); !got.equal(facts) {
		t.Fatalf("the grant shows %+v, want the facts written, %+v", got, facts)
	}
	if err := h.grants.setStatus(t.Context(), va, runtimev1alpha1.GrantPhaseReady, []byte("ctx"), granted(), facts); err != nil {
		t.Fatal(err)
	}
	if n := len(h.applies()); n != 1 {
		t.Fatalf("%d status applies, want one: the second wrote what the first had", n)
	}
}

// TestGrantLiveMigrationNeedsTheWriterHandoff (design §4.24, LG.2): a class
// that allows live migration makes a grant live only on a pool that reports
// writer-handoff; without it, or with the pool unknown, the grant is not
// live and says why, and a class read that fails keeps nothing the pool
// takes away.
func TestGrantLiveMigrationNeedsTheWriterHandoff(t *testing.T) {
	for name, tc := range map[string]struct {
		pool   *storagev1alpha1.VolumePool
		getErr bool
		why    runtimev1alpha1.LiveMigrationRefusal
	}{
		"no capability": {pool: &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: testPool},
			Status: storagev1alpha1.VolumePoolStatus{Capabilities: []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}}},
			why: runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff},
		"no capability, the class unreadable": {pool: &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: testPool}}, getErr: true,
			why: runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff},
		"the pool unknown": {pool: &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "another-pool"}},
			why: runtimev1alpha1.LiveMigrationRefusalPoolUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			vol := placedVolume()
			vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
			sc := standardClass()
			sc.Spec.LiveMigration = true
			va := placedGrant()
			va.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
			va.Status.LiveMigration = true // what the class alone used to make it
			h := newHarness(t, vol, sc, va, tc.pool)
			if _, err := h.backend.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
				t.Fatal(err)
			}
			if tc.getErr {
				h.getErr = func(obj client.Object) error {
					if _, ok := obj.(*storagev1alpha1.VolumeClass); ok {
						return apierrors.NewServerTimeout(storagev1alpha1.Resource("volumeclasses"), "get", 1)
					}
					return nil
				}
			}
			_, _ = h.grants.Reconcile(t.Context(), grantKey)
			got := h.lastGrantStatus()
			if got == nil || got.Status.LiveMigration != nil || got.Status.LiveMigrationRefusal == nil || *got.Status.LiveMigrationRefusal != tc.why {
				t.Fatalf("got %+v, want liveMigration removed with refusal %s", got, tc.why)
			}
		})
	}
}

// TestCellAuthorizesOnlyAHeldGrant: in a cell the binding is recorded before the
// host scheduler labels the grant. No host is authorized before it holds the
// grant for that binding, as only then it says that it let go.
func TestCellAuthorizesOnlyAHeldGrant(t *testing.T) {
	va := placedGrant()
	va.Status.HostBinding = targetBinding
	h := newHarness(t, va, targetReport())
	h.grants.inCell = true
	va.Spec.StorageProviderRef = &runtimev1alpha1.StorageProviderReference{Name: h.grants.pool} // a cell has no VolumePool
	calls := func() int { return h.calls.count(volumeruntimev1alpha1.VolumeRuntime_AuthorizeHost_FullMethodName) }
	host := targetBinding.HostRef
	label := func(name string, uid types.UID, finalizers ...string) {
		va.Labels[runtimev1alpha1.LabelHost] = name
		va.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: string(uid)}
		va.Finalizers = finalizers
	}
	for name, set := range map[string]func(){
		"not labelled":                    func() {},
		"labelled, not held":              func() { label(host.Name, host.UID) },
		"held for an earlier incarnation": func() { label(host.Name, "earlier", runtimev1alpha1.FinalizerComputelet) },
	} {
		set()
		if got, err := h.grants.authorize(t.Context(), va); err != nil || got.granted != nil || got.condition != nil || calls() != 0 {
			t.Fatalf("%s: %+v, %v after %d calls, want nothing asked", name, got, err, calls())
		}
	}
	label(host.Name, host.UID, runtimev1alpha1.FinalizerComputelet)
	if got, err := h.grants.authorize(t.Context(), va); calls() != 1 {
		t.Fatalf("held: %+v, %v after %d calls, want one", got.condition, err, calls())
	}
}

// TestAuthorizeWithoutACell: reports are named after the cell of the grant, so
// one without a cell has none. It is refused as one whose host has no report
// yet, which every pass tries again, and granted once it names the cell.
func TestAuthorizeWithoutACell(t *testing.T) {
	va := placedGrant()
	va.Status.HostBinding = targetBinding
	h := newHarness(t, va, targetReport())
	cell := va.Spec.CellRef
	va.Spec.CellRef = nil
	got, err := h.grants.authorize(t.Context(), va)
	if err != nil || got.granted != nil || got.condition == nil || got.condition.Reason != runtimev1alpha1.ReasonProviderNotReady {
		t.Fatalf("without a cell: %+v, %v, want %s", got, err, runtimev1alpha1.ReasonProviderNotReady)
	}
	va.Status.Conditions = []metav1.Condition{*got.condition}
	if refusedForGood(va) {
		t.Fatal("the refusal is taken as final")
	}
	va.Spec.CellRef = cell
	if addresses, err := h.grants.hostAddresses(t.Context(), va); err != nil || len(addresses) != 1 {
		t.Fatalf("with its cell: %v, %v", addresses, err)
	}
}
