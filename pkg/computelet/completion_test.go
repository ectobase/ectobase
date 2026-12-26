// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// allConditions is a set of CompletionConditions that all hold.
var allConditions = CompletionConditions{Committed: true, Attempt: true, Entry: true, Grants: true, Idempotent: true, Accounted: true}

// TestCompletionClassification (B7.4b.16 Step 1b, [af] §4.22.3): a Promote
// left open is CompletionPending only when all six conditions held at its
// intent; with any one negated it is Uncertain. CompletionPending is no
// unresolved operation; Uncertain is. Each state is persisted, and a new
// session reads it back unchanged, a Promote left Pending by a crash as
// what its intent's conditions made it.
func TestCompletionClassification(t *testing.T) {
	negated := map[string]func(*CompletionConditions){
		"central advanced the epoch to this target": func(c *CompletionConditions) { c.Committed = false },
		"the attempt, Machine UID and epoch match":  func(c *CompletionConditions) { c.Attempt = false },
		"a valid entry on the current incarnation":  func(c *CompletionConditions) { c.Entry = false },
		"the grant UIDs and epochs match":           func(c *CompletionConditions) { c.Grants = false },
		"the operation is idempotent":               func(c *CompletionConditions) { c.Idempotent = false },
		"an accounted, paused received target":      func(c *CompletionConditions) { c.Accounted = false },
	}
	rows := map[string]CompletionConditions{"all six hold": allConditions}
	for name, negate := range negated {
		c := allConditions
		negate(&c)
		rows["not: "+name] = c
	}
	for name, c := range rows {
		t.Run(name, func(t *testing.T) {
			want := JournalUncertain
			if c.Holds() {
				want = JournalCompletionPending
			}
			for _, crash := range []bool{false, true} {
				dir := initDir(t)
				j := openVerified(t, dir, "")
				id, err := j.BeginCompletion(JournalPromote, machineKey("t1", 2), c.Holds(), c.Missing())
				if err != nil {
					t.Fatal(err)
				}
				if !crash {
					// Answered UNAVAILABLE: left open, and repeated.
					if err := j.EndCall(id, journalOpen, "", "UNAVAILABLE"); err != nil {
						t.Fatal(err)
					}
				}
				k := openVerified(t, dir, j.Annotation())
				es := k.Entries()
				if len(es) != 1 || es[0].State != want {
					t.Fatalf("crash %v: entries %+v, want %s", crash, es, want)
				}
				if got := len(k.Unresolved()) == 1; got != (want == JournalUncertain) {
					t.Fatalf("crash %v: unresolved %+v: only an Uncertain Promote is an unresolved operation", crash, k.Unresolved())
				}
			}
		})
	}
}

// TestCompletionIsResolvedByItsRepeat: a Promote left open, Uncertain or
// CompletionPending, is resolved by a repeat of the same key answered OK
// (the provider confirms without a second resume), in the same session or
// a later one; another key's answer resolves nothing. A runtime Promote
// answered OK also resolves its machine's open PrepareMigration.
func TestCompletionIsResolvedByItsRepeat(t *testing.T) {
	dir := initDir(t)
	j := openVerified(t, dir, "")
	prep, _ := j.Begin(JournalPrepareMigration, machineKey("t1", 2))
	_ = j.EndCall(prep, JournalUncertain, "", "not answered")
	// A crash after the provider answered OK, before the outcome.
	if _, err := j.BeginCompletion(JournalPromote, machineKey("t1", 2), true, ""); err != nil {
		t.Fatal(err)
	}
	other, _ := j.BeginCompletion(JournalPromote, machineKey("t2", 2), false, "")
	_ = j.EndCall(other, journalOpen, "", "UNAVAILABLE")
	k := openVerified(t, dir, j.Annotation())
	repeat, _ := k.BeginCompletion(JournalPromote, machineKey("t1", 2), true, "")
	if err := k.EndCall(repeat, JournalCompleted, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, e := range k.Entries() {
		switch {
		case e.Key.Machine == "t1" && e.ID != repeat && e.Resolved != resolvedAnswered:
			t.Errorf("%s %d: %+v, want resolved by the repeat", e.Op, e.ID, e)
		case e.Key.Machine == "t2" && e.Resolved != "":
			t.Errorf("another key's Promote %+v was resolved", e)
		}
	}
	if un := k.Unresolved(); len(un) != 1 || un[0].Key.Machine != "t2" {
		t.Fatalf("unresolved %+v, want only t2's Promote", un)
	}
}

// TestCompletionConditions checks each condition against its evidence: a
// target that became the execution and is not promoted; its attempt received, paused, by
// its machine; its entry on the current incarnation; its grants its own at
// its epoch.
func TestCompletionConditions(t *testing.T) {
	target := func(mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		inst := boundInstance(promotable, withVolumes(), func(i *runtimev1alpha1.MachineInstance) {
			i.Labels[runtimev1alpha1.LabelMachineUID] = "m-web"
			i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
		})
		for _, m := range mutate {
			m(inst)
		}
		return inst
	}
	own := func(na *runtimev1alpha1.NetworkAttachment) {
		na.Spec.Epoch = 2
		na.OwnerReferences = []metav1.OwnerReference{{APIVersion: "runtime.ectobase.dev/v1alpha1", Kind: "MachineInstance", Name: "web",
			UID: "ci-web", Controller: new(true)}}
	}
	record := func(uid types.UID, entries ...runtimev1alpha1.AllocationEntry) *runtimev1alpha1.HostAllocation {
		return &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: uid, Entries: entries}}
	}
	entry := runtimev1alpha1.AllocationEntry{InstanceUID: "ci-web", Epoch: 2, MachineUID: "m-web", State: runtimev1alpha1.AllocationBound,
		Resources: boundInstance().Spec.Class.Resources}
	replaced := generated()
	replaced.UID = "new"
	good := allocation{hostUID: "host-uid", host: generated(), record: record("host-uid", entry)}
	for _, tc := range []struct {
		name     string
		inst     *runtimev1alpha1.MachineInstance
		grant    func(*runtimev1alpha1.NetworkAttachment)
		alloc    allocation
		received string
		want     func(CompletionConditions) bool
	}{
		{"all hold", target(), own, good, "a1", CompletionConditions.Holds},
		{"still a target: not committed", target(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget }),
			own, good, "a1", func(c CompletionConditions) bool { return !c.Committed }},
		{"no paused receive reported (a host without paused receive)", target(), own, good, "",
			func(c CompletionConditions) bool { return !c.Attempt && !c.Accounted && c.Entry }},
		{"another attempt received", target(), own, good, "a2", func(c CompletionConditions) bool { return !c.Attempt }},
		{"the target names no attempt", target(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Migration = nil }), own, good, "a1",
			func(c CompletionConditions) bool { return !c.Attempt }},
		{"no record", target(), own, allocation{hostUID: "host-uid", host: generated()}, "a1", func(c CompletionConditions) bool { return !c.Entry && !c.Accounted }},
		{"the record of another incarnation", target(), own, allocation{hostUID: "host-uid", host: generated(), record: record("old", entry)}, "a1",
			func(c CompletionConditions) bool { return !c.Entry }},
		{"the host replaced", target(), own, allocation{hostUID: "new", host: replaced, record: record("new", entry)}, "a1",
			func(c CompletionConditions) bool { return !c.Entry }},
		{"no entry at the target's epoch", target(), own, allocation{hostUID: "host-uid", host: generated(), record: record("host-uid")}, "a1",
			func(c CompletionConditions) bool { return !c.Entry }},
		{"a grant of another epoch", target(), func(na *runtimev1alpha1.NetworkAttachment) { own(na); na.Spec.Epoch = 1 }, good, "a1",
			func(c CompletionConditions) bool { return !c.Grants }},
		{"a grant not its own", target(), func(*runtimev1alpha1.NetworkAttachment) {}, good, "a1",
			func(c CompletionConditions) bool { return !c.Grants }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nets := map[string]*runtimev1alpha1.NetworkAttachment{"web.eth0": boundGrant(tc.grant)}
			got := completionConditions(tc.inst, nets, nil, tc.alloc, tc.received)
			if !tc.want(got) {
				t.Fatalf("conditions %+v (missing: %s)", got, got.Missing())
			}
		})
	}
}

// promoteCalls counts the reconciler's Promote calls of every kind.
func (h *harness) promoteCalls() int {
	return h.calls.count(promoteMachine) + h.calls.count(networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName)
}

// A target whose runtime Promote found its execution state lost is never
// promoted again (B7.4b.16 Step 1b, [af] §4.22.2): the Promote is Failed
// for good (ExecutionStateLost), never CompletionPending, and no Promote of
// any kind is made for its epoch on any later pass, nor by a later session
// once the journal is read back; recovery is asked for each time.
func TestLostExecutionStateIsNeverPromotedAgain(t *testing.T) {
	dir := initDir(t)
	h := newHarness(t, boundInstance(promotable), boundGrant(atEpoch2, withFinalizer))
	h.target(t)
	h.r.journal = openVerified(t, dir, "")
	h.machines.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return fake.PromoteLostBefore })
	h.reconcileOK(t)
	if got := h.calls.count(promoteMachine); got != 1 {
		t.Fatalf("%d runtime Promote calls, want 1", got)
	}
	var lost *JournalEntry
	for _, e := range h.r.journal.Entries() {
		if e.Op == JournalPromote && e.Key.Kind == "" {
			lost = &e
		}
	}
	if lost == nil || lost.State != JournalFailed || lost.Reason != ReasonExecutionStateLost {
		t.Fatalf("the runtime Promote is journalled %+v, want Failed, %s", lost, ReasonExecutionStateLost)
	}
	calls := h.promoteCalls()
	for range 3 {
		h.reconcileOK(t)
	}
	ann := h.r.journal.Annotation()
	_ = h.r.journal.Close()
	h.r.journal = openVerified(t, dir, ann)
	h.reconcileOK(t)
	if got := h.promoteCalls() - calls; got != 0 {
		t.Fatalf("%d Promote calls after the loss, want none: %v", got, h.calls.methods())
	}
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || *c.Reason != runtimev1alpha1.ReasonTerminated {
		t.Fatalf("RecoveryRequested %+v, want True/Terminated", c)
	}
}

// Every Promote is journalled: the network and the runtime Promote of a
// target, each Completed once answered; one answered UNAVAILABLE is left
// open (Uncertain here: the ERI reports no paused receive, so no Promote
// is a completion), and its repeat, answered OK, resolves it.
func TestPromoteIsJournalled(t *testing.T) {
	h := newHarness(t, boundInstance(promotable), boundGrant(atEpoch2, withFinalizer))
	h.target(t)
	h.calls.failWith(promoteMachine, status.Error(codes.Unavailable, "the VMM does not answer"))
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("a reconcile whose Promote is UNAVAILABLE succeeded")
	}
	un := h.r.journal.Unresolved()
	if len(un) != 1 || un[0].Op != JournalPromote || un[0].Key.Kind != "" || un[0].Completion {
		t.Fatalf("unresolved %+v, want the runtime Promote, not a completion", un)
	}
	h.calls.failWith(promoteMachine, nil)
	h.reconcileOK(t)
	if un := h.r.journal.Unresolved(); len(un) != 0 {
		t.Fatalf("unresolved %+v after the Promote was repeated and answered", un)
	}
	kinds := map[string]JournalState{}
	for _, e := range h.r.journal.Entries() {
		if e.Op == JournalPromote {
			kinds[e.Key.Kind] = e.State
		}
	}
	if kinds[""] != JournalCompleted || kinds[AttachmentNetwork] != JournalCompleted {
		t.Fatalf("the last Promotes are journalled %v, want the runtime and the network Promote Completed", kinds)
	}
}

// PrepareMigration is journalled: Completed when answered, Uncertain when
// not, Failed when refused for good; an uncertain one is resolved by its
// machine's deletion (Forget).
func TestPrepareMigrationIsJournalled(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want JournalState
	}{
		{"answered", nil, JournalCompleted},
		{"not answered", status.Error(codes.Unavailable, "connection lost"), JournalUncertain},
		{"refused", eristatus.ModeConflict("not a migration target"), JournalFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, boundInstance(aTarget), boundGrant(atEpoch2))
			h.calls.failWith(prepareMethod, tc.err)
			_, _ = h.reconcile(t)
			var got *JournalEntry
			for _, e := range h.r.journal.Entries() {
				if e.Op == JournalPrepareMigration {
					got = &e
				}
			}
			if got == nil || got.State != tc.want || got.Key.Machine != "ci-web" {
				t.Fatalf("PrepareMigration journalled %+v, want %s", got, tc.want)
			}
			if err := h.r.journal.Forget("ci-web"); err != nil {
				t.Fatal(err)
			}
			if un := h.r.journal.Unresolved(); len(un) != 0 {
				t.Fatalf("unresolved %+v after the machine was deleted", un)
			}
		})
	}
}

// A Promote that found its execution state lost is kept by every
// compaction until its machine is deleted, however old: it keeps its key
// from being promoted again.
func TestLostPromoteOutlivesCompaction(t *testing.T) {
	j := openVerified(t, initDir(t), "")
	j.now = func() time.Time { return time.Now().Add(-30 * 24 * time.Hour) }
	id, _ := j.BeginCompletion(JournalPromote, machineKey("t1", 2), false, "")
	_ = j.EndCall(id, JournalFailed, ReasonExecutionStateLost, "EXECUTION_STATE_LOST")
	j.now = time.Now
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if j.PromoteBarred(machineKey("t1", 2)) != ReasonExecutionStateLost {
		t.Fatal("a compaction dropped the lost Promote of a machine not deleted")
	}
	if err := j.Forget("t1"); err != nil {
		t.Fatal(err)
	}
	if err := j.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if len(j.Entries()) != 0 {
		t.Fatalf("entries %+v: a retired lost Promote older than 7 days is dropped", j.Entries())
	}
}
