// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
)

const (
	flushed = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	unsure  = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// handover is a live migration that central committed, on a backend that needs
// the source host's word: the source h1 (web.e1.root, epoch 1) is connected, the
// target's grant (web.e2.root, epoch 2) just turned Active.
type handover struct {
	*harness
	key    ctrl.Request
	signer *statement.Signer
	clock  time.Time
}

const sourceClient = "client-of-h1"

func newHandover(t *testing.T) *handover {
	t.Helper()
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	class := standardClass()
	class.Spec.LiveMigration = true
	source := sourceGrant()
	source.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	source.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid"}, InstanceUID: "test-instance-uid", MachineEpoch: 4}
	target := placedGrant()
	target.Name, target.UID, target.Spec.InstanceName = "web.e2.root", "va-2", "web.e2"
	target.Spec.Epoch, target.Spec.Mode = 2, runtimev1alpha1.GrantModeMigrationTarget
	target.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider}
	target.Status.HostBinding = targetBinding

	h := &handover{harness: newHarness(t, vol, class, source, target, targetReport()), clock: time.Unix(1000, 0),
		key: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(target)}}
	cas := fake.NewCellCAs()
	h.backend.NeedStatements(cas.Roots)
	h.signer = cas.Signer("cell-a-uid", "h1")
	h.grants.handovers.now = func() time.Time { return h.clock }
	ctx := t.Context()
	if _, err := h.backend.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "v-uid", SizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.backend.Publish(ctx, sourcePublish); err != nil {
		t.Fatal(err)
	}
	authorize, err := AuthorizeHostRequest(source, []string{"192.0.2.1"})
	if err != nil {
		t.Fatal(err)
	}
	authorized, err := h.backend.AuthorizeHost(ctx, authorize)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.backend.Connect("va-1", sourceClient, authorized.GetCredential()); err != nil {
		t.Fatal(err)
	}
	h.pass(t)
	h.flip(t, h.key, metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonMigrationTarget})
	return h
}

func (h *handover) pass(t *testing.T) ctrl.Result {
	t.Helper()
	result, err := h.grants.Reconcile(t.Context(), h.key)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return result
}

// say is the source host's statement on the source's grant.
func (h *handover) say(t *testing.T, outcome corev1alpha1.ReleaseOutcome) {
	t.Helper()
	signed, err := h.signer.Sign(&corev1alpha1.ReleaseStatement{AttachmentId: "va-1", VolumeId: "v-uid", Epoch: 1, BindingRevision: 1,
		Host: &corev1alpha1.HostIncarnation{Name: "h1", Uid: "h1-uid"}, Outcome: outcome, Clients: []string{sourceClient}, Settled: true})
	if err != nil {
		t.Fatal(err)
	}
	text, err := statement.Encode(signed)
	if err != nil {
		t.Fatal(err)
	}
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e1.root"}, va); err != nil {
		t.Fatal(err)
	}
	va.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): text}
	if err := h.grants.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// ended is how the target's grant says that the source ended, "" if not, and
// whether every write is in the volume.
func (h *handover) ended() (runtimev1alpha1.HandoverEnd, bool) {
	if got := h.lastGrantStatus(); got.Status.Handover != nil {
		return *got.Status.Handover.Source, got.Status.Handover.Complete != nil && *got.Status.Handover.Complete
	}
	return "", false
}

func (h *handover) wantPromoted(t *testing.T, end runtimev1alpha1.HandoverEnd, complete bool) {
	t.Helper()
	got := h.lastGrantStatus()
	if got.Status.PromotedEpoch == nil || *got.Status.PromotedEpoch != 2 {
		t.Fatalf("the target is not promoted: %+v", got.Status)
	}
	if e, c := h.ended(); e != end || c != complete {
		t.Fatalf("the source ended %q, complete %v; want %q, %v", e, c, end, complete)
	}
	if h.backend.CanWrite(sourceClient) {
		t.Fatal("the target is promoted, and the source's client can still write")
	}
}

func (h *handover) fences() int {
	return h.calls.count(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName)
}

// wantWaiting: the target waits for the source, for left at most, and nothing
// was done to the source.
func (h *handover) wantWaiting(t *testing.T, result ctrl.Result, left time.Duration) {
	t.Helper()
	if result.RequeueAfter != left {
		t.Fatalf("looked at again after %v, want %v", result.RequeueAfter, left)
	}
	if got := h.lastGrantStatus(); got.Status.PromotedEpoch != nil {
		t.Fatalf("promoted before the source let go: %+v", got.Status)
	}
	if end, _ := h.ended(); end != "" || h.fences() != 0 || !h.backend.CanWrite(sourceClient) {
		t.Fatalf("the source ended %q with %d fences, want it left alone", end, h.fences())
	}
}

// TestHandoverByTheSourcesWord: the target waits for the source's statement,
// and is promoted on it without any fence.
func TestHandoverByTheSourcesWord(t *testing.T) {
	h := newHandover(t)
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline)
	h.clock = h.clock.Add(2 * time.Second)
	h.wantWaiting(t, h.pass(t), DefaultHandoverDeadline-2*time.Second)
	h.say(t, flushed)
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverReleased, true)
	if n := h.fences(); n != 0 {
		t.Fatalf("%d fences of a source that let go", n)
	}
	if left := h.backend.Exclusions("v-uid"); len(left) != 0 {
		t.Fatalf("exclusions %v after a clean handover, want none", left)
	}
}

// TestHandoverFences: a source whose host cannot say that its writes are done is
// fenced at once, one that says nothing at the deadline. The word that comes
// later ends the exclusion, and says that the volume is complete after all.
func TestHandoverFences(t *testing.T) {
	t.Run("unsure", func(t *testing.T) {
		h := newHandover(t)
		h.say(t, unsure)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		if h.fences() != 1 {
			t.Fatalf("%d fences, want one", h.fences())
		}
	})
	t.Run("at the deadline", func(t *testing.T) {
		h := newHandover(t)
		h.pass(t)
		h.clock = h.clock.Add(DefaultHandoverDeadline)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
		if left := h.backend.Exclusions("v-uid"); len(left) != 1 {
			t.Fatalf("exclusions %v, want the source's client", left)
		}
		h.store(t)
		h.say(t, flushed)
		h.pass(t)
		h.wantPromoted(t, runtimev1alpha1.HandoverFenced, true)
		if left := h.backend.Exclusions("v-uid"); len(left) != 0 {
			t.Fatalf("exclusions %v after the source's word, want none", left)
		}
	})
}

// store writes what the harness only recorded: the target's status.
func (h *handover) store(t *testing.T) {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.grants.Get(t.Context(), h.key.NamespacedName, va); err != nil {
		t.Fatal(err)
	}
	if got := h.lastGrantStatus().Status; got.PromotedEpoch != nil {
		va.Status.PromotedEpoch = *got.PromotedEpoch
	}
	if end, complete := h.ended(); end != "" {
		va.Status.Handover = &runtimev1alpha1.VolumeHandover{Source: end, Complete: complete}
	}
	if err := h.grants.Status().Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

// TestHandoverIsRecordedFirst: that the source is fenced is on the target's
// grant before the Fence, and a Fence or a Promote without an answer is
// repeated: whatever a crash leaves, the grant never says less than was done.
func TestHandoverIsRecordedFirst(t *testing.T) {
	h := newHandover(t)
	h.say(t, unsure)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, status.Error(codes.Unavailable, "down"))
	if _, err := h.grants.Reconcile(t.Context(), h.key); err == nil {
		t.Fatal("a Fence without an answer counts as done")
	}
	if end, _ := h.ended(); end != runtimev1alpha1.HandoverFenced || h.lastGrantStatus().Status.PromotedEpoch != nil {
		t.Fatalf("before the Fence: ended %q, status %+v; want Fenced, not promoted", end, h.lastGrantStatus().Status)
	}
	h.store(t)

	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, nil)
	h.grants.handovers = handovers{now: h.grants.handovers.now} // a new process
	h.pass(t)
	h.wantPromoted(t, runtimev1alpha1.HandoverFenced, false)
}

// TestHandoverNeedsNoDeadlineForSafety: whatever the clock says, the target is
// not promoted while the source can write: the Fence without an answer is the
// only way past a silent source.
func TestHandoverNeedsNoDeadlineForSafety(t *testing.T) {
	h := newHandover(t)
	h.calls.failWith(volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, status.Error(codes.Unavailable, "down"))
	h.pass(t)
	h.clock = h.clock.Add(time.Hour)
	if _, err := h.grants.Reconcile(t.Context(), h.key); err == nil {
		t.Fatal("a Fence without an answer counts as done")
	}
	if got := h.lastGrantStatus(); got.Status.PromotedEpoch != nil || !h.backend.CanWrite(sourceClient) {
		t.Fatalf("promoted %+v while the source was not fenced", got.Status)
	}
}

// TestReleaseNeverFences: outside a live migration a grant waits for its host's
// word, says so with the host's name, and is not fenced, however long it takes.
func TestReleaseNeverFences(t *testing.T) {
	for name, tc := range map[string]struct {
		say    corev1alpha1.ReleaseOutcome
		reason string
	}{
		"no word": {reason: runtimev1alpha1.ReasonReleaseRequired},
		"unsure":  {say: unsure, reason: runtimev1alpha1.ReasonReleaseUnsure},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHandover(t)
			if tc.say != 0 {
				h.say(t, tc.say)
			}
			key := client.ObjectKey{Namespace: "ns", Name: "web.e1.root"}
			va := &runtimev1alpha1.VolumeAttachment{}
			if err := h.grants.Get(t.Context(), key, va); err != nil {
				t.Fatal(err)
			}
			if err := h.grants.Delete(t.Context(), va); err != nil {
				t.Fatal(err)
			}
			result, err := h.grants.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			if err != nil || result.RequeueAfter != DefaultResyncInterval {
				t.Fatalf("%v, %v; want it looked at again after the resync interval", result, err)
			}
			got := h.lastGrantStatus()
			if *got.Name != "web.e1.root" || *got.Status.Conditions[0].Reason != tc.reason {
				t.Fatalf("got %+v, want Ready=False/%s", got, tc.reason)
			}
			if h.fences() != 0 || !h.backend.CanWrite(sourceClient) {
				t.Fatal("a release fenced the host")
			}
		})
	}
}
