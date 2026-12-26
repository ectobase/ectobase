// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// These tests cover what the host says when it lets go of a volume (letgo.go).

const (
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// signs makes the harness's volume plugin one whose backend needs statements.
func (h *harness) signs() { h.volumePlugin.Signer = fake.NewCellCAs().Signer("cell-uid", testHost) }

// wantSaid checks what the host said of web.<volume> at binding revision, and
// that it dropped its finalizer (dropped) in the same write.
func (h *harness) wantSaid(t *testing.T, volume string, revision int64, want corev1alpha1.ReleaseOutcome, dropped bool) {
	t.Helper()
	st, gone := h.said(t, "web."+volume, revision)
	if st == nil || gone != dropped {
		t.Fatalf("web.%s: said %v, finalizer dropped %v; want %s, %v", volume, st, gone, want, dropped)
	}
	if st.GetOutcome() != want || st.GetAttachmentId() != "cv-web-"+volume+".1" || st.GetVolumeId() != "vu-"+volume || st.GetEpoch() != 1 ||
		st.GetBindingRevision() != revision || st.GetHost().GetName() != testHost || st.GetHost().GetUid() != testHostUID {
		t.Fatalf("web.%s: said %v, want %s of revision %d on this host", volume, st, want, revision)
	}
}

// ofNoAssignment: a grant that central made for this host.
func ofNoAssignment(va *runtimev1alpha1.VolumeAttachment) {
	va.Labels[runtimev1alpha1.LabelCentralUID], va.Spec.AssignmentRef = "cv-"+va.Name, nil
}

// unbound: no binding is recorded.
func unbound(va *runtimev1alpha1.VolumeAttachment) { va.Status.HostBinding = nil }

// boundAt makes the copy show its binding at revision to this host.
func boundAt(revision int64) func(*runtimev1alpha1.VolumeAttachment) {
	return func(va *runtimev1alpha1.VolumeAttachment) {
		here := runtimev1alpha1.HostReference{Name: testHost, UID: testHostUID, Generation: testGeneration}
		va.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: revision, HostRef: here, InstanceUID: "ci-web", MachineEpoch: 1}
		if va.Status.Authorization != nil {
			va.Status.Authorization.BindingRevision = revision
		}
	}
}

func TestReleaseSaysHowItLetGo(t *testing.T) {
	h := deletedWithRoot(t)
	h.signs()
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, flushed, true)
}

// A backend that needs no statement gets none, and holds nothing up.
func TestReleaseWithoutAStatement(t *testing.T) {
	h := deletedWithRoot(t)
	h.reconcileOK(t)
	if st, dropped := h.said(t, "web.root", 1); st != nil || !dropped {
		t.Fatalf("said %v, finalizer dropped %v; want nothing said, and dropped", st, dropped)
	}
}

// A flush that failed is said too: the host lets go, and the backend decides.
func TestReleaseSaysUnsure(t *testing.T) {
	h := deletedWithRoot(t)
	h.signs()
	h.volumePlugin.SetWriteCache("cv-web-root.1", true)
	h.volumePlugin.FailFlush("cv-web-root.1", true)
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, unsure, true)
}

// The write is lost after the plugin answered: the next pass asks it again.
func TestReleaseAsksAgainUntilItIsWritten(t *testing.T) {
	h := deletedWithRoot(t)
	h.signs()
	h.applyErr = func(obj runtime.ApplyConfiguration) error {
		if _, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok {
			return errors.New("injected")
		}
		return nil
	}
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("reconcile succeeded although the finalizer was not dropped")
	}
	h.applyErr = nil
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, flushed, true)
}

// neverRealized is an instance being deleted that this host did nothing for but
// hold: the host scheduler's finalizers, and no machine. grant is its volume's
// copy.
func neverRealized(t *testing.T, grant ...func(*runtimev1alpha1.VolumeAttachment)) *harness {
	t.Helper()
	inst, root := boundInstance(deleting, withVolumes("root")), volumeGrant("root", grant...)
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, root)
	h.signs()
	return h
}

// A grant that was authorized here, and never staged, ends with the host's word,
// whatever the copy shows of its connection.
func TestReleaseOfAVolumeNeverStaged(t *testing.T) {
	for name, grant := range map[string][]func(*runtimev1alpha1.VolumeAttachment){
		"authorized":       {connected, boundAt(1)},
		"its binding only": {connected, unauthorized, boundAt(1)},
		"no connection":    {unauthorized, boundAt(1)},
	} {
		t.Run(name, func(t *testing.T) {
			h := neverRealized(t, grant...)
			h.reconcileOK(t)
			h.wantSaid(t, "root", 1, neverStaged, true)
		})
	}
}

// The host scheduler's label, which holds a volume grant's copy, may come after the
// host let go of the instance, which something else still keeps. The host sees the
// copy, and lets go of it like any other; without one it calls nothing.
func TestReleaseOfAVolumeHeldAfterItsInstance(t *testing.T) {
	letGoOf := func(inst *runtimev1alpha1.MachineInstance) { inst.Finalizers = []string{"test.ectobase.dev/other"} }
	inst, root := boundInstance(deleting, letGoOf, withVolumes("root")), volumeGrant("root", connected, boundAt(1))
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, root)
	h.signs()
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, neverStaged, true)

	inst, root = boundInstance(deleting, letGoOf, withVolumes("root")), volumeGrant("root", connected, boundAt(1))
	root.Finalizers = nil
	h = newHarness(t, inst, root)
	h.apiserver(t, inst, root)
	h.signs()
	h.reconcileOK(t)
	if n := h.calls.count(deleteMethod) + h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d calls for an instance the host holds nothing of", n)
	}
}

// Bound here or not is not known before the broker brought the last binding: the
// copy, and with it the instance, stays held.
func TestReleaseWaitsForTheBinding(t *testing.T) {
	h := neverRealized(t, connected, unauthorized, unbound, ofNoAssignment)
	h.reconcileOK(t)
	if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
		t.Fatal("web.root was let go before its binding is known")
	}
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls without a binding", n)
	}
	h.mu.Lock()
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status == nil {
			t.Error("the instance was let go before its volume")
		}
	}
	h.mu.Unlock()

	h = neverRealized(t, connected, unauthorized, unbound, terminatingVolume)
	h.reconcileOK(t)
	if st, dropped := h.said(t, "web.root", 1); st != nil || !dropped {
		t.Fatalf("said %v, finalizer dropped %v; want a grant never bound here let go without a word", st, dropped)
	}
}

// A copy that names its driver's plugin waits for that plugin: another's word
// would not be about it.
func TestReleaseOfAVolumeNeverStagedWaitsForItsPlugin(t *testing.T) {
	h := neverRealized(t, connected, boundAt(1))
	h.r.serveVolumes()
	h.reconcileOK(t)
	if applied, _ := h.volumeFinalizerApplied("web.root"); applied {
		t.Fatal("web.root was let go without its plugin")
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable {
		t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonPluginUnavailable)
	}
}

// A rejected instance's copies go with it to its next host, each with the word of
// this one, beside those of the hosts before that the backend may still ask for.
func TestRejectedReleaseSaysItOfItsOwnBinding(t *testing.T) {
	inst := boundInstance(func(inst *runtimev1alpha1.MachineInstance) {
		inst.Status.Host = testHost
		inst.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
		meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady,
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit, LastTransitionTime: metav1.NewTime(time.Unix(1, 0))})
	}, withVolumes("root"))
	root := volumeGrant("root", connected, boundAt(2), func(va *runtimev1alpha1.VolumeAttachment) {
		va.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): "of the host before"}
	})
	h := newHarness(t, inst, root)
	h.apiserver(t, inst, boundGrant(withFinalizer), root)
	h.signs()
	h.running(t, "root")
	h.staged(t, inst, root)
	h.reconcileOK(t)
	h.wantSaid(t, "root", 2, flushed, true)
	h.mu.Lock()
	defer h.mu.Unlock()
	removed := false
	for _, obj := range h.applied {
		if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok {
			text, touched := va.Annotations[runtimev1alpha1.ReleaseStatementKey(1)]
			removed = removed || touched && text == ""
		}
	}
	if !removed {
		t.Error("the statement below the authorized revision stays for good")
	}
}

// A hot-unplugged volume is let go for good, whether or not its copy is being
// deleted yet.
func TestRemovedVolumeSaysHowItWasLetGo(t *testing.T) {
	h := runningWithData(t)
	h.signs()
	h.reconcileOK(t)
	h.wantSaid(t, "data", 1, flushed, true)
}

// A source lets go of its volumes as soon as its migration succeeded for good,
// keeps their copies, and says it once.
func TestMigratedSourceLetsGoWithoutBeingDeleted(t *testing.T) {
	migrated := func(phase runtimev1alpha1.InstanceMigrationPhase) *runtimev1alpha1.MachineInstance {
		return boundInstance(withVolumes("root"), migratingTo(testEndpoint), func(inst *runtimev1alpha1.MachineInstance) {
			inst.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
			inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: testEndpoint, AttemptID: AttemptID(inst), Phase: phase}
		})
	}
	setup := func(inst *runtimev1alpha1.MachineInstance, outcome fake.MigrationOutcome) *harness {
		root := volumeGrant("root", connected, boundAt(1))
		h := newHarness(t, inst, boundGrant(withFinalizer), root)
		h.signs()
		h.running(t, "root")
		h.staged(t, inst, root)
		h.migrate(t, testEndpoint, outcome)
		return h
	}

	h := setup(migrated(runtimev1alpha1.InstanceMigrationRunning), fake.MigrationNeverFinishes)
	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls while the migration runs", n)
	}

	h = setup(migrated(runtimev1alpha1.InstanceMigrationSucceeded), fake.MigrationSucceeds)
	// The hypervisor still closes the device.
	h.volumePlugin.SetInUse("cv-web-root.1", true)
	if _, err := h.reconcile(t); status.Code(err) != codes.Unavailable {
		t.Fatalf("reconcile: %v, want the Unavailable Unstage", err)
	}
	h.volumePlugin.SetInUse("cv-web-root.1", false)
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, flushed, false)

	st, _ := h.volumePluginC.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: "cv-web-root.1", VolumeId: "vu-root", Epoch: 1,
		BindingRevision: 1, Host: &corev1alpha1.HostIncarnation{Name: testHost, Uid: testHostUID, Generation: testGeneration}})
	root := volumeGrant("root", connected, boundAt(1), says(t, 1, st.GetStatement()))
	h = newHarness(t, migrated(runtimev1alpha1.InstanceMigrationSucceeded), boundGrant(withFinalizer), root)
	h.running(t, "root")
	h.migrate(t, testEndpoint, fake.MigrationSucceeds)
	h.reconcileOK(t)
	if n := h.calls.count(unstageMethod); n != 0 {
		t.Fatalf("%d Unstage calls for a copy that says it already", n)
	}
}

// A copy that says that this host let go of it is never taken again; one that
// says it of an earlier binding is.
func TestAReleasedCopyIsNotReady(t *testing.T) {
	inst := boundInstance(withVolumes("root"))
	va := volumeGrant("root", connected, boundAt(2))
	va.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): "x"}
	if !volumeReadyFor(va, inst) {
		t.Fatal("a copy that an earlier host released is not ready")
	}
	va.Annotations[runtimev1alpha1.ReleaseStatementKey(2)] = "x"
	if volumeReadyFor(va, inst) {
		t.Fatal("a copy that this host released is ready")
	}
}

// forgets has the volume plugin lose its state: it answers for every attachment as if it
// had never staged it, with its signed word (signed) or NotFound.
func (h *harness) forgets(t *testing.T, signed bool) {
	if !signed {
		h.calls.failWith(unstageMethod, status.Error(codes.NotFound, "no such attachment"))
		return
	}
	lost := newVolumePlugin()
	lost.Signer = h.volumePlugin.Signer
	h.volumePlugin = lost
	h.r.serveVolumes(volumesOn(h.r.journal, fakeVolumes, &countingConn{ClientConnInterface: fake.Serve(t, lost.Register), log: h.calls}))
}

// madeIn has every call on record made in boot, and the host be in present.
func (h *harness) madeIn(boot, present string) {
	for _, e := range h.r.journal.entries {
		e.Boot = boot
	}
	h.r.journal.boot = present
	if h.volumePlugin.Boot() != present {
		h.volumePlugin.SetBoot(present)
	}
}

// The plugin staged the volume in this boot, and now has no such attachment: the host
// may still have the device. The copy stays held, nothing is said, and the instance says
// what is wrong. Asked again, the answer is no better. After a restart of the host no
// device is left, and the plugin says so of the whole boot before: the copy goes with
// that word. A plugin without a word lets it go too, and the backend waits for a Fence.
func TestAForgottenVolumeStaysHeld(t *testing.T) {
	for name, signed := range map[string]bool{"NEVER_STAGED": true, "NotFound": false} {
		t.Run(name, func(t *testing.T) {
			h := deletedWithRoot(t)
			h.signs()
			h.madeIn("boot-1", "boot-1")
			h.forgets(t, signed)
			for range 2 {
				h.reconcileOK(t)
				if st, dropped := h.said(t, "web.root", 1); st != nil || dropped {
					t.Fatalf("said %v, finalizer dropped %v; want nothing said, and held", st, dropped)
				}
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable {
				t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonPluginUnavailable)
			}
			if f := h.r.journal.forgotten(); len(f) != 1 || f[0].Key.Attachment != "cv-web-root.1" {
				t.Fatalf("the Host would name %v, want cv-web-root", f)
			}

			h.madeIn("boot-1", "boot-2")
			// The write is lost after the plugin answered: its next answer counts no more.
			h.applyErr = func(obj runtime.ApplyConfiguration) error {
				if _, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok {
					return errors.New("injected")
				}
				return nil
			}
			if _, err := h.reconcile(t); err == nil {
				t.Fatal("reconcile succeeded although the finalizer was not dropped")
			}
			h.applyErr = nil
			h.reconcileOK(t)
			st, dropped := h.said(t, "web.root", 1)
			if (st != nil) != signed || !dropped {
				t.Fatalf("after a restart: said %v, finalizer dropped %v; want a word: %v, and dropped", st, dropped, signed)
			}
			if signed && (st.GetOutcome() != unsure || st.GetUnsureReason() != corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER || st.GetSettled()) {
				t.Fatalf("after a restart: said %v, want UNSURE as the generation is over", st)
			}
			if f := h.r.journal.forgotten(); len(f) != 0 {
				t.Fatalf("after a restart the Host would still name %v", f)
			}
		})
	}
}

// The plugin let go of the volume, but the write that says so was lost, and the host asks
// again only when the journal's entries have aged out. A plugin that lost its state
// meanwhile says NEVER_STAGED, which is false. As long as the copy names the attachment, a
// compaction keeps what tells so, and drops it once the copy is gone.
func TestALateReleaseIsNotTakenForNeverStaged(t *testing.T) {
	h := deletedWithRoot(t)
	h.signs()
	h.applyErr = func(obj runtime.ApplyConfiguration) error {
		if _, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok {
			return errors.New("injected")
		}
		return nil
	}
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("reconcile succeeded although the finalizer was not dropped")
	}
	h.applyErr = nil

	// The same journal, now on disk.
	j := h.r.journal
	entries, next := j.entries, j.next
	j.dir = initDir(t)
	j.reload()
	if err := j.Verify(""); err != nil {
		t.Fatal(err)
	}
	j.entries, j.next = entries, next
	j.now = func() time.Time { return time.Now().Add(journalRetention + time.Hour) }
	beat := &heartbeat{reader: h.r.reader, journal: j, opts: Options{HostName: testHost, LeaseDuration: time.Minute}}
	compact := func(reader client.Reader) (made bool, unstagedBy string) {
		t.Helper()
		beat.reader = reader
		if err := beat.compact(t.Context()); err != nil {
			t.Fatal(err)
		}
		made, _ = j.madeBy(JournalStage, "cv-web-root.1")
		return made, j.UnstagedBy("cv-web-root.1")
	}
	failing := interceptor.NewClient(crfake.NewClientBuilder().Build(), interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("injected")
		}})
	for name, reader := range map[string]client.Reader{"the copies": h.r.reader, "copies that cannot be read": failing} {
		if made, by := compact(reader); !made || by != fakeVolumes {
			t.Fatalf("after a compaction with %s: staged %v, unstaged by %q; want both remembered", name, made, by)
		}
	}

	h.forgets(t, true)
	h.reconcileOK(t)
	if st, dropped := h.said(t, "web.root", 1); st != nil || !dropped {
		t.Fatalf("said %v, finalizer dropped %v; want nothing said, and dropped", st, dropped)
	}

	h.apiserver(t)
	if made, by := compact(h.r.reader); made || by != "" {
		t.Fatalf("without a copy: staged %v, unstaged by %q; want both dropped", made, by)
	}
}

// Whether a Stage without an answer reached the plugin only the plugin knows: its word
// is passed on.
func TestAStageOfUnknownOutcomeMayNeverHaveBeen(t *testing.T) {
	h := deletedWithRoot(t)
	h.signs()
	for _, e := range h.r.journal.entries {
		if e.Op == JournalStage {
			e.State = JournalUncertain
		}
	}
	h.forgets(t, true)
	h.reconcileOK(t)
	h.wantSaid(t, "root", 1, neverStaged, true)
}

// The same for an interface: NotFound from the plugin that attached it in this boot
// releases nothing.
func TestAForgottenInterfaceStaysHeld(t *testing.T) {
	inst, na := boundInstance(deleting), boundGrant(withFinalizer)
	h := newHarness(t, inst, na)
	h.apiserver(t, inst, na)
	h.withSession(t)
	h.running(t)
	id, err := h.r.journal.Begin(JournalAttach, JournalKey{Kind: AttachmentNetwork, Attachment: na.BackendAttachmentID(), MachineUID: "test-machine-uid", Epoch: 1, Name: "eth0", Plugin: na.Spec.PluginName()})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.r.journal.End(id, JournalCompleted, ""); err != nil {
		t.Fatal(err)
	}
	h.madeIn("boot-1", "boot-1")
	h.calls.failWith(detachMethod, status.Error(codes.NotFound, "no such attachment"))
	h.reconcileOK(t)
	if applied, _ := h.finalizerApplied(na.Name); applied {
		t.Fatal("the grant copy was let go although the plugin forgot its attachment")
	}
	h.madeIn("boot-1", "boot-2")
	h.reconcileOK(t)
	if applied, set := h.finalizerApplied(na.Name); !applied || set {
		t.Fatalf("after a restart: finalizer applied=%v set=%v, want it dropped", applied, set)
	}
}
