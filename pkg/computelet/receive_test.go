// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// ownedGrant makes web.eth0 the target copy's own (its controller is the
// instance), as the broker creates it.
func ownedGrant(na *runtimev1alpha1.NetworkAttachment) {
	na.OwnerReferences = []metav1.OwnerReference{{APIVersion: "runtime.ectobase.dev/v1alpha1", Kind: "MachineInstance", Name: "web",
		UID: "pool-web", Controller: new(true)}}
}

// A received target executes nothing until its runtime Promote, which the
// computelet issues only after a passing gate (design §4.22.2, the model
// trace MCMigrationQuar): under an inventory quarantine at that moment the
// runtime Promote waits for the clear, the guest stays paused, and no
// UpdatePower reaches the target, whose spec asks it On; after the clear,
// one Promote resumes it once.
func TestAReceivedTargetExecutesOnlyAfterItsPromote(t *testing.T) {
	h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer))
	h.target(t)
	if h.machines.Executes("ci-web") {
		t.Fatal("the received target executes before any Promote")
	}
	h.allocation = quarantined
	_, _ = h.reconcile(t)
	if n := h.calls.count(promoteMachine); n != 0 {
		t.Fatalf("%d runtime Promote calls under an inventory quarantine, want none", n)
	}
	if h.machines.Executes("ci-web") {
		t.Fatal("the received target executes under the quarantine")
	}
	h.allocation = nil
	h.reconcileOK(t)
	if !h.machines.Executes("ci-web") || h.machines.Resumes("ci-web") != 1 {
		t.Fatalf("after the clear: executes %v, resumed %d times; want running, resumed once", h.machines.Executes("ci-web"), h.machines.Resumes("ci-web"))
	}
	if n := h.calls.count(updatePower); n != 0 {
		t.Fatalf("%d UpdatePower calls to the target, want none: only Promote resumes it", n)
	}
	if req := h.calls.lastRequest(promoteMachine).(*machinev1alpha1.PromoteRequest); req.GetAttemptId() != receivedAttempt {
		t.Fatalf("the runtime Promote names attempt %q, want %q", req.GetAttemptId(), receivedAttempt)
	}
}

// A target still in its MigrationTarget role (central has not committed)
// whose host reports its received execution state lost reports
// MigrationTargetReady=False/ExecutionStateLost, is never promoted, and asks
// for no recovery: the source's outcome decides (design §4.22.2). Prepared,
// and not lost, it reports MigrationTargetReady=True, and whether it has the guest.
func TestMigrationTargetReadyBeforeTheCommit(t *testing.T) {
	target := func(i *runtimev1alpha1.MachineInstance) {
		i.Spec.Epoch, i.Spec.Role = 2, runtimev1alpha1.RoleMigrationTarget
		i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: receivedAttempt}
	}
	h := newHarness(t, gatedInstance(target), boundGrant(atEpoch2, withFinalizer))
	h.machines.Link(fake.NewMigrationLink())
	h.reconcileOK(t)
	c := h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady)
	if c == nil || *c.Status != metav1.ConditionTrue || *c.Reason != runtimev1alpha1.ReasonTargetPrepared {
		t.Fatalf("MigrationTargetReady %+v, want True/%s (calls %v, Ready %s)", c, runtimev1alpha1.ReasonTargetPrepared, h.calls.methods(), h.readyReason())
	}
	if req := h.calls.lastRequest(prepareMethod).(*machinev1alpha1.PrepareMigrationRequest); req.GetAttemptId() != receivedAttempt {
		t.Fatalf("PrepareMigration names attempt %q, want %q", req.GetAttemptId(), receivedAttempt)
	}
	if !h.machines.Receive("ci-web", receivedAttempt) {
		t.Fatal("the target did not receive")
	}
	h.reconcileOK(t)
	c = h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady)
	if c == nil || *c.Status != metav1.ConditionTrue || *c.Reason != runtimev1alpha1.ReasonGuestReceived {
		t.Fatalf("MigrationTargetReady %+v, want True/%s", c, runtimev1alpha1.ReasonGuestReceived)
	}
	if !h.machines.SetTerminated("ci-web", true) {
		t.Fatal("the target's machine did not end")
	}
	h.reconcileOK(t)
	c = h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady)
	if c == nil || *c.Status != metav1.ConditionFalse || *c.Reason != runtimev1alpha1.ReasonExecutionStateLost {
		t.Fatalf("MigrationTargetReady %+v, want False/%s", c, runtimev1alpha1.ReasonExecutionStateLost)
	}
	if n := h.calls.count(promoteMachine) + h.calls.count(updatePower); n != 0 {
		t.Fatalf("calls %v: a target is neither promoted before the commit nor powered", h.calls.methods())
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
		t.Fatalf("RecoveryRequested %+v before the commit: the source's outcome decides", c)
	}
}

// A target whose host reports its received state LOST after central's
// commit is lost for good from that observation: no Promote of any kind is
// made, the journal records the runtime Promote Failed (ExecutionStateLost)
// so that no later pass or session makes one, and recovery is asked for
// (design §4.22.2, "The recovery path").
func TestAReceiveReportedLostIsNeverPromoted(t *testing.T) {
	h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer))
	h.target(t)
	h.machines.SetTerminated("ci-web", true)
	for range 3 {
		h.reconcileOK(t)
	}
	if n := h.promoteCalls(); n != 0 {
		t.Fatalf("%d Promote calls for a target reported lost, want none: %v", n, h.calls.methods())
	}
	key := JournalKey{Machine: "ci-web", MachineUID: "m-web", Epoch: 2, Attempt: receivedAttempt}
	if h.r.journal.PromoteBarred(key) != ReasonExecutionStateLost {
		t.Fatalf("the journal does not hold the loss: %+v", h.r.journal.Entries())
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || *c.Reason != runtimev1alpha1.ReasonTerminated {
		t.Fatalf("RecoveryRequested %+v, want True/Terminated", c)
	}
}

// An open Promote of an accounted, paused received target is a completion
// (B7.4b.16 Step 1b, [af] §4.22.3): answered UNAVAILABLE it is
// CompletionPending, absent from the unresolved operations, and repeated;
// the repeat, answered OK, completes it, with one resume.
func TestAnOpenPromoteOfAReceivedTargetIsACompletion(t *testing.T) {
	h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer, ownedGrant))
	h.target(t)
	h.calls.failWith(promoteMachine, status.Error(codes.Unavailable, "the VMM does not answer"))
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("a reconcile whose Promote is UNAVAILABLE succeeded")
	}
	var open *JournalEntry
	for _, e := range h.r.journal.Entries() {
		if e.Op == JournalPromote && e.Key.Kind == "" {
			open = &e
		}
	}
	if open == nil || open.State != JournalCompletionPending || !open.Completion || open.Key.Attempt != receivedAttempt {
		t.Fatalf("the runtime Promote is journalled %+v, want CompletionPending, keyed by its attempt", open)
	}
	if un := h.r.journal.Unresolved(); len(un) != 0 {
		t.Fatalf("unresolved %+v: a completion is no unresolved operation", un)
	}
	h.calls.failWith(promoteMachine, nil)
	h.reconcileOK(t)
	for _, e := range h.r.journal.Entries() {
		if e.ID == open.ID && e.Resolved == "" {
			t.Fatalf("the open Promote %+v is not resolved by its answered repeat", e)
		}
	}
	if n := h.machines.Resumes("ci-web"); n != 1 {
		t.Fatalf("resumed %d times, want once", n)
	}
}

// A crash after the runtime Promote was answered OK, before its outcome was
// written, reads back CompletionPending (the intent was a completion); the
// new session's repeat is answered OK by the provider, which confirms the
// promotion without a second resume, and completes it (B7.4b.16 Step 1b).
func TestAPromoteWhoseOutcomeACrashLostCompletesOnTheRepeat(t *testing.T) {
	dir := initDir(t)
	h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer, ownedGrant))
	h.target(t)
	h.r.journal = openVerified(t, dir, "")
	key := JournalKey{Machine: "ci-web", MachineUID: "m-web", Epoch: 2, Attempt: receivedAttempt}
	id, err := h.r.journal.BeginCompletion(JournalPromote, key, true, "")
	if err != nil {
		t.Fatal(err)
	}
	ref := &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-web", Epoch: 2}
	if _, err := h.machineC.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: ref, AttemptId: receivedAttempt}); err != nil {
		t.Fatal(err)
	}
	// The crash: the session ends with the outcome unwritten.
	ann := h.r.journal.Annotation()
	_ = h.r.journal.Close()
	h.r.journal = openVerified(t, dir, ann)
	var crashed JournalEntry
	for _, e := range h.r.journal.Entries() {
		if e.ID == id {
			crashed = e
		}
	}
	if crashed.State != JournalCompletionPending {
		t.Fatalf("the Promote the crash left open reads back %+v, want CompletionPending", crashed)
	}
	h.reconcileOK(t)
	if n := h.machines.Resumes("ci-web"); n != 1 {
		t.Fatalf("resumed %d times, want once", n)
	}
	for _, e := range h.r.journal.Entries() {
		if e.ID == id && e.Resolved == "" {
			t.Fatalf("the crashed Promote %+v is not resolved by the repeat", e)
		}
	}
	if un := h.r.journal.Unresolved(); len(un) != 0 {
		t.Fatalf("unresolved %+v", un)
	}
}

// A destination that turns ineligible while its target is Preparing
// (B7.4b.13 Step 3b, row 1): its PrepareMigration is gated, so it is not
// made, and the target reports MigrationTargetReady=False with the gate's
// reason, which central reads as the target refusing the attempt: no
// hand-off, and a rollback.
func TestATargetRefusedByItsGateReportsItNotReady(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*runtimev1alpha1.HostAllocation)
		reason string
	}{
		{"an inventory quarantine", quarantined, runtimev1alpha1.ReasonAllocationQuarantined},
		{"no entry", noEntry, runtimev1alpha1.ReasonAllocationMissing},
		{"Overcommitted", overcommitted, runtimev1alpha1.ReasonOvercommitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Epoch, i.Spec.Role = 2, runtimev1alpha1.RoleMigrationTarget
				i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: receivedAttempt}
			}
			h := newHarness(t, gatedInstance(target), boundGrant(atEpoch2, withFinalizer))
			h.machines.Link(fake.NewMigrationLink())
			h.allocation = tc.change
			_, _ = h.reconcile(t)
			if n := h.calls.count(prepareMethod); n != 0 {
				t.Fatalf("%d PrepareMigration calls on an ineligible destination, want none", n)
			}
			c := h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady)
			if c == nil || *c.Status != metav1.ConditionFalse || *c.Reason != tc.reason {
				t.Fatalf("MigrationTargetReady %+v, want False/%s", c, tc.reason)
			}
		})
	}
}
