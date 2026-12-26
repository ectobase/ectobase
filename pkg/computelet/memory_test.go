// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// setHandover writes how the source of web.root ended, as its provider did.
func setHandover(t *testing.T, h *harness, promotedEpoch int64, ended *runtimev1alpha1.VolumeHandover) {
	t.Helper()
	va := &runtimev1alpha1.VolumeAttachment{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.root"}, va); err != nil {
		t.Fatal(err)
	}
	va.Status.PromotedEpoch, va.Status.Handover = promotedEpoch, ended
	if err := h.r.Update(t.Context(), va); err != nil {
		t.Fatal(err)
	}
}

var fencedSource = &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}

// A guest whose memory may not match its volumes never runs: nothing is
// promoted, and central is asked to start the Machine from its disks. That is
// decided once, whatever a volume says later, and across a restart.
func TestMemoryThatMayNotMatchIsDropped(t *testing.T) {
	dir := initDir(t)
	h := promotableWithRoot(t)
	h.r.journal = openVerified(t, dir, "")
	setHandover(t, h, 2, fencedSource)
	h.reconcileOK(t)

	setHandover(t, h, 2, &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true})
	h.reconcileOK(t)
	ann := h.r.journal.Annotation()
	_ = h.r.journal.Close()
	h.r.journal = openVerified(t, dir, ann)
	h.reconcileOK(t)

	h.expectNoPromote(t)
	c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested)
	if c == nil || *c.Status != "True" || *c.Reason != runtimev1alpha1.ReasonMemoryDropped || !strings.Contains(*c.Message, h.r.host) {
		t.Fatalf("RecoveryRequested %+v, want True/%s", c, runtimev1alpha1.ReasonMemoryDropped)
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionPromoted); c != nil {
		t.Fatalf("Promoted %+v", c)
	}
}

// durableTarget is a promotable target with the volume root, whose source's
// runtime told its guest of no write before the backend had it.
func durableTarget(t *testing.T) *harness {
	h := newHarness(t, boundInstance(promotable, withVolumes("root"), func(i *runtimev1alpha1.MachineInstance) { i.Spec.Migration.DurableWrites = true }),
		boundGrant(atEpoch2, withFinalizer), volumeGrant("root", connected, ofPromotable))
	h.target(t, "root")
	return h
}

// A runtime that tells its guest of no write before the backend has it lets the
// memory go on, however the source ended.
func TestDurableWritesKeepTheMemory(t *testing.T) {
	h := durableTarget(t)
	setHandover(t, h, 2, fencedSource)
	h.reconcileOK(t)
	if n := h.machines.Resumes("ci-web"); n != 1 {
		t.Fatalf("resumed %d times, want once", n)
	}
}

// That runtime's word is about the source's writes. A volume whose last writer
// was another one, or is not on record, drops the memory all the same.
func TestDurableWritesExcuseNoOtherWriter(t *testing.T) {
	h := durableTarget(t)
	setHandover(t, h, 2, &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverUnknown})
	h.reconcileOK(t)
	h.expectNoPromote(t)
	c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested)
	if c == nil || *c.Status != "True" || *c.Reason != runtimev1alpha1.ReasonMemoryDropped || !strings.Contains(*c.Message, "volume root may have had another writer") {
		t.Fatalf("RecoveryRequested %+v, want True/%s", c, runtimev1alpha1.ReasonMemoryDropped)
	}
}

// A volume that does not say yet how its source ended is waited for.
func TestPromoteWaitsForTheHandoversWord(t *testing.T) {
	h := promotableWithRoot(t)
	for _, tt := range []struct {
		promotedEpoch int64
		ended         *runtimev1alpha1.VolumeHandover
	}{{0, nil}, {2, nil}, {0, fencedSource}, {1, fencedSource}} {
		setHandover(t, h, tt.promotedEpoch, tt.ended)
		if res, err := h.reconcile(t); err != nil || res.RequeueAfter == 0 {
			t.Fatalf("reconcile: %v, %v; want a requeue", res, err)
		}
		h.expectNoPromote(t)
		if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
			t.Fatalf("RecoveryRequested %+v before the volume said how its source ended", c)
		}
	}
}

// Memory that was kept is kept: a restart in the middle of the Promotes goes on
// with them, whatever the volume says by then.
func TestKeptMemoryIsKept(t *testing.T) {
	dir := initDir(t)
	h := promotableWithRoot(t)
	h.r.journal = openVerified(t, dir, "")
	h.calls.failWith(promoteVolume, status.Error(codes.Unavailable, "the plugin restarts"))
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("a reconcile whose volume Promote is UNAVAILABLE succeeded")
	}
	ann := h.r.journal.Annotation()
	_ = h.r.journal.Close()
	h.r.journal = openVerified(t, dir, ann)
	h.calls.failWith(promoteVolume, nil)
	setHandover(t, h, 2, fencedSource)
	h.reconcileOK(t)
	if n := h.machines.Resumes("ci-web"); n != 1 {
		t.Fatalf("resumed %d times, want once", n)
	}
	var kept, promotes uint64
	for _, e := range h.r.journal.Entries() {
		switch {
		case e.Op == JournalKeepMemory && kept == 0:
			kept = e.ID
		case e.Op == JournalKeepMemory:
			t.Fatalf("the decision is journalled twice: %+v", e)
		case e.Op == JournalPromote && (promotes == 0 || e.ID < promotes):
			promotes = e.ID
		}
	}
	if kept == 0 || kept > promotes {
		t.Fatalf("the decision is entry %d, the first Promote %d; want it before", kept, promotes)
	}
}

// A decision the journal cannot hold promotes nothing.
func TestNoPromoteWithoutTheRecordedDecision(t *testing.T) {
	h := promotableWithRoot(t)
	j := openVerified(t, initDir(t), "")
	h.r.journal = j
	j.fault = func(step string, _ *JournalEntry) error {
		if step == faultAppend {
			return errors.New("no space left")
		}
		return nil
	}
	_, _ = h.reconcile(t)
	h.expectNoPromote(t)
	j.fault = nil
	h.reconcileOK(t)
	if n := h.machines.Resumes("ci-web"); n != 1 {
		t.Fatalf("resumed %d times once the journal records again, want once", n)
	}
}
