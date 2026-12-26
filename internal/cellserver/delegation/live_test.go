// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package delegation

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// A live migration of web.e6 to web.e7, the attempt a1 to the endpoint tcp:b.

// migrating is the record of web.e6 meanwhile.
func migrating(handedOff, rollingBack string) *runtimeapi.InstanceExecution {
	e := at(1)
	e.LastEpoch = 7
	e.Migration = &runtimeapi.ExecutionMigrationStatus{AttemptID: "a1", StartedAt: metav1.Unix(1, 0), HandedOff: handedOff, RollingBack: rollingBack}
	return e
}

// durablyAt is execution k's record after a live migration whose source said that every
// write of the guest is at the storage.
func durablyAt(k int64) *runtimeapi.InstanceExecution {
	e := at(k)
	e.Previous = &runtimeapi.ExecutionEnd{Reason: runtimeapi.ExecutionMigration, DurableWrites: true}
	return e
}

// target is web.e7, held for host b.
func target() *runtimeapi.MachineInstance {
	x := reserved()
	x.Spec.Role, x.Spec.Migration, x.Spec.MigrationGroup = runtimeapi.RoleMigrationTarget, &runtimeapi.InstanceMigration{ReceiveAttemptID: "a1"}, "g"
	x.Spec.HostRef = &runtimeapi.HostReference{Name: "b", UID: "b-uid"}
	return x
}

func started(x *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
	x.Spec.Reservation = nil
	return x
}

func reached(x *runtimeapi.MachineInstance) *runtimeapi.MachineInstance {
	x.Spec.Role = runtimeapi.RoleExecution
	return x
}

func targetVolume() *runtimeapi.VolumeAttachment {
	g := volume()
	g.Name, g.OwnerReferences, g.Labels[runtimev1alpha1.LabelEpoch] = "web.e7.disk", controlledBy("web.e7", "r-uid"), "7"
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Mode = "web.e7", "r-uid", 9, runtimeapi.GrantModeMigrationTarget
	return g
}

func targetNetwork() *runtimeapi.NetworkAttachment {
	g := network()
	g.Name, g.OwnerReferences, g.Labels[runtimev1alpha1.LabelEpoch] = "web.e7.eth0", controlledBy("web.e7", "r-uid"), "7"
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Epoch, g.Spec.Mode = "web.e7", "r-uid", 7, runtimeapi.GrantModeMigrationTarget
	return g
}

func TestLiveTarget(t *testing.T) {
	revoking := func(w *world) *world { w.instances["web.e5"].Status.Delegation.Phase = "Revoking"; return w }
	expect(t, "a target that holds a place", judge(runningWorld(at(1)), nil, target()), "")
	expect(t, "a target beside another migration", judge(runningWorld(migrating("", "")), nil, target()), "not the next one")
	expect(t, "a target that holds no place", judge(runningWorld(at(1)), nil, started(target())), "created holding a place")

	expect(t, "it starts before the record names it", judge(runningWorld(at(1)), target(), started(target())), "no live migration")
	expect(t, "it starts", judge(runningWorld(migrating("", "")), target(), started(target())), "")
	expect(t, "it starts once that is given up", judge(runningWorld(migrating("", "why")), target(), started(target())), "is given up")
	expect(t, "it starts while central revokes", judge(revoking(runningWorld(migrating("", ""))), target(), started(target())), "not Active")
	expect(t, "it becomes the execution too early", judge(runningWorld(migrating("tcp:b", "")), started(target()), reached(started(target()))), "not the current execution")
	expect(t, "it becomes the execution", judge(runningWorld(at(2)), started(target()), reached(started(target()))), "")
	durably := reached(started(target()))
	durably.Spec.Migration.DurableWrites = true
	const unproven = "does not say durableWrites"
	expect(t, "it hears that the guest's writes are at the storage", judge(runningWorld(durablyAt(2)), started(target()), durably), "")
	expect(t, "it hears that, and the record does not say it", judge(runningWorld(at(2)), started(target()), durably), unproven)
	expect(t, "it does not hear that, and the record says it", judge(runningWorld(durablyAt(2)), started(target()), reached(started(target()))), unproven)

	if err := runningWorld(at(1)).plugin().Evidence(context.Background(), target()); err != nil {
		t.Errorf("placed while it holds a place: %v", err)
	}
	if err := runningWorld(migrating("", "")).plugin().Evidence(context.Background(), started(target())); err == nil || !strings.Contains(err.Error(), "only holds a place") {
		t.Errorf("placed after that: %v", err)
	}
}

func TestLiveSource(t *testing.T) {
	sends := func(endpoint, attempt string, withdrawn bool) *runtimeapi.MachineInstance {
		x := execution()
		x.Spec.Migration = &runtimeapi.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attempt, Withdrawn: withdrawn}
		return x
	}
	const refused = "no live migration to this endpoint"
	expect(t, "told", judge(runningWorld(migrating("tcp:b", "")), execution(), sends("tcp:b", "a1", false)), "")
	expect(t, "told before the record says so", judge(runningWorld(migrating("", "")), execution(), sends("tcp:b", "a1", false)), refused)
	expect(t, "told without a migration", judge(runningWorld(at(1)), execution(), sends("tcp:b", "a1", false)), refused)
	expect(t, "told another endpoint", judge(runningWorld(migrating("tcp:b", "")), execution(), sends("tcp:c", "a1", false)), refused)
	expect(t, "told another attempt", judge(runningWorld(migrating("tcp:b", "")), execution(), sends("tcp:b", "a2", false)), refused)
	expect(t, "told again after a withdrawal", judge(runningWorld(at(1)), sends("tcp:b", "a1", true), sends("tcp:b", "a1", false)), refused)
	expect(t, "withdrawn", judge(runningWorld(migrating("tcp:b", "why")), sends("tcp:b", "a1", false), sends("tcp:b", "a1", true)), "")
}

// TestLiveGrants: a target's grants are made while the record names it, in the mode with
// which nothing is written, and become Active once its epoch is the current one.
func TestLiveGrants(t *testing.T) {
	during := func(change ...func(*world)) *world {
		w := runningWorld(migrating("", ""))
		w.instances["web.e7"] = started(target())
		for _, f := range change {
			f(w)
		}
		return w
	}
	expect(t, "a volume", judge(during(), nil, targetVolume()), "")
	expect(t, "an interface", judge(during(), nil, targetNetwork()), "")
	expect(t, "the source's own, meanwhile", judge(during(), nil, volume()), "")
	held := func(w *world) { w.instances["web.e7"] = target() }
	expect(t, "while the target holds a place", judge(during(held), nil, targetVolume()), "only holds a place yet")
	back := func(w *world) { w.instances["web.e5"].Status.Execution = migrating("", "why") }
	expect(t, "once it is given up", judge(during(back), nil, targetVolume()), "is given up")
	before := func(w *world) { w.instances["web.e5"].Status.Execution = at(1) }
	expect(t, "before the record names the target", judge(during(before), nil, targetVolume()), "recorded before its grant")
	unrecorded := func(w *world) { w.instances["web.e5"].Status.Execution.Subjects.Volumes = nil }
	expect(t, "a volume that is not recorded", judge(during(unrecorded), nil, targetVolume()), "recorded before its grant")
	active := targetVolume()
	active.Spec.Mode = runtimeapi.GrantModeActive
	expect(t, "one that may write", judge(during(), nil, active), "is of mode Active")
	low := targetVolume()
	low.Spec.Epoch = 8
	expect(t, "at the source's epoch", judge(during(), nil, low), "recorded before its grant")
	source := volume()
	source.Spec.Mode = runtimeapi.GrantModeMigrationTarget
	expect(t, "a target's for the source", judge(during(), nil, source), "is of mode MigrationTarget")

	arrived := func(w *world) { w.instances["web.e5"].Status.Execution = at(2) }
	expect(t, "Active too early", judge(during(), targetVolume(), active), "epoch 6 runs")
	expect(t, "Active", judge(during(arrived), targetVolume(), active), "")
	net := targetNetwork()
	net.Spec.Mode = runtimeapi.GrantModeActive
	expect(t, "an interface Active", judge(during(arrived), targetNetwork(), net), "")
	expect(t, "Active once the epoch is frozen", judge(during(func(w *world) { w.instances["web.e5"].Status.Execution = frozen(2) }), targetVolume(), active), "is frozen")
	given := func(w *world) { w.instances["web.e5"].Status.Execution = released(1) }
	expect(t, "Active once the source's epoch is released", judge(during(given), targetVolume(), active), "epoch 6 runs")
	anew := func(w *world) { w.instances["web.e5"].Status.Execution = at(3) }
	expect(t, "Active once the Machine runs anew", judge(during(anew), targetVolume(), active), "epoch 8 runs")
}

// TestTheGuestIsLost: a cell gives up a guest on its way to another cell only without a word
// of its host to wait for. A host that asks for the recovery as the machine ended, and says
// nothing of the guest, has none to give.
func TestTheGuestIsLost(t *testing.T) {
	record := func(state runtimeapi.HandoverState) *runtimeapi.MachineInstance {
		e := at(1)
		if state != runtimeapi.HandoverSending {
			e = released(1)
		}
		e.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a1", State: state, Endpoint: "tcp:b"}
		return assignment(e)
	}
	says := func(phase runtimeapi.InstanceMigrationPhase, durable, began bool) func(*runtimeapi.MachineInstance) {
		return func(x *runtimeapi.MachineInstance) {
			x.Status.Migration = &runtimeapi.InstanceMigrationStatus{TargetEndpoint: "tcp:b", AttemptID: "a1", Phase: phase, Durable: durable, TransferStarted: began}
		}
	}
	asks := func(status metav1.ConditionStatus, reason string) func(*runtimeapi.MachineInstance) {
		return func(x *runtimeapi.MachineInstance) {
			x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: status, Reason: reason}}
		}
	}
	ended := asks(metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated)
	const refused = "is there to say what became of the guest"
	for name, tt := range map[string]struct {
		host    []func(*runtimeapi.MachineInstance)
		refusal string
	}{
		"it runs":                            {[]func(*runtimeapi.MachineInstance){says(runtimeapi.InstanceMigrationRunning, false, false)}, refused},
		"it ended, and nothing is said":      {[]func(*runtimeapi.MachineInstance){ended}, ""},
		"it ended on its way":                {[]func(*runtimeapi.MachineInstance){ended, says(runtimeapi.InstanceMigrationRunning, false, false)}, ""},
		"it ended after the transfer failed": {[]func(*runtimeapi.MachineInstance){ended, says(runtimeapi.InstanceMigrationFailed, true, true)}, ""},
		"it ended, and had left":             {[]func(*runtimeapi.MachineInstance){ended, says(runtimeapi.InstanceMigrationSucceeded, true, true)}, refused},
		"it ended, and never left":           {[]func(*runtimeapi.MachineInstance){ended, says(runtimeapi.InstanceMigrationCancelled, true, false)}, refused},
		"its host was lost and is back":      {[]func(*runtimeapi.MachineInstance){asks(metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost)}, refused},
		"the request is over":                {[]func(*runtimeapi.MachineInstance){asks(metav1.ConditionFalse, runtimev1alpha1.ReasonTerminated)}, refused},
	} {
		w := runningWorld(at(1))
		for _, say := range tt.host {
			say(w.instances["web.e6"])
		}
		expect(t, name, judge(w, record(runtimeapi.HandoverSending), record(runtimeapi.HandoverLost)), tt.refusal)
	}
}

// TestTheGuestStayedUntold: a cell takes a Machine back without a word of the source's host
// only if the machine ended there and that host was never told of the attempt.
func TestTheGuestStayedUntold(t *testing.T) {
	record := func(state runtimeapi.HandoverState) *runtimeapi.MachineInstance {
		e := at(1)
		e.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a1", State: state, Endpoint: "tcp:b"}
		return assignment(e)
	}
	ended := func(x *runtimeapi.MachineInstance) {
		x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated}}
	}
	told := func(attempt string, withdrawn bool) func(*runtimeapi.MachineInstance) {
		return func(x *runtimeapi.MachineInstance) {
			x.Spec.Migration = &runtimeapi.InstanceMigration{TargetEndpoint: "tcp:b", AttemptID: attempt, Withdrawn: withdrawn}
		}
	}
	for name, tt := range map[string]struct {
		host    []func(*runtimeapi.MachineInstance)
		refusal string
	}{
		"it ended":                               {[]func(*runtimeapi.MachineInstance){ended}, ""},
		"it ended, told of another attempt":      {[]func(*runtimeapi.MachineInstance){ended, told("a0", true)}, ""},
		"it ended, and was told":                 {[]func(*runtimeapi.MachineInstance){ended, told("a1", false)}, "has not said"},
		"it ended, and the order was taken back": {[]func(*runtimeapi.MachineInstance){ended, told("a1", true)}, "has not said"},
		"it runs":                                {nil, "has not said"},
	} {
		w := runningWorld(at(1))
		for _, change := range tt.host {
			change(w.instances["web.e6"])
		}
		expect(t, name, judge(w, record(runtimeapi.HandoverSending), record(runtimeapi.HandoverStayed)), tt.refusal)
	}
	gone := runningWorld(at(1))
	delete(gone.instances, "web.e6")
	expect(t, "it is gone", judge(gone, record(runtimeapi.HandoverSending), record(runtimeapi.HandoverStayed)), "is gone")
}

// TestLiveEnd: only the word of the source's host ends a migration whose endpoint may
// have been handed to it.
// TestTheCellTakesOver: the Machine is this cell's once the backend promoted its first disk
// here, and by nothing else. Without a disk nobody takes it over.
func TestTheCellTakesOver(t *testing.T) {
	record := func(state runtimeapi.HandoverState) *runtimeapi.MachineInstance {
		e := at(1)
		e.Handover = &runtimeapi.ExecutionHandover{AttemptID: "a1", State: state, Endpoint: "tcp:b"}
		return assignment(e)
	}
	disk := func(promoted int64) *runtimeapi.VolumeAttachment {
		g := volume()
		g.Status.PromotedEpoch = promoted
		return g
	}
	nic := network()
	nic.Status.PromotedEpoch = nic.Spec.Epoch
	for name, tt := range map[string]struct {
		disk    *runtimeapi.VolumeAttachment
		without bool // a disk in the assignment
		refusal string
	}{
		"by its first disk":               {disk: disk(volume().Spec.Epoch)},
		"which is not promoted yet":       {disk: disk(volume().Spec.Epoch - 1), refusal: "web.e6.disk is not promoted"},
		"whose grant is gone":             {refusal: "web.e6.disk is not promoted"},
		"by an interface, without a disk": {without: true, refusal: "has no disk"},
	} {
		w := runningWorld(nil)
		w.networks["web.e6.eth0"] = nic
		delete(w.volumes, "web.e6.disk")
		if tt.disk != nil {
			w.volumes["web.e6.disk"] = tt.disk
		}
		was, now := record(runtimeapi.HandoverReceiving), record(runtimeapi.HandoverTookOver)
		if tt.without {
			was.Spec.Volumes, now.Spec.Volumes = nil, nil
		}
		expect(t, name, judge(w, was, now), tt.refusal)
	}
}

func TestLiveEnd(t *testing.T) {
	burned := func() *runtimeapi.InstanceExecution {
		e := at(1)
		e.LastEpoch = 7
		return e
	}
	said := func(phase runtimeapi.InstanceMigrationPhase, change ...func(*runtimeapi.InstanceMigrationStatus)) *runtimeapi.InstanceMigrationStatus {
		s := &runtimeapi.InstanceMigrationStatus{TargetEndpoint: "tcp:b", AttemptID: "a1", Phase: phase, Durable: true}
		for _, f := range change {
			f(s)
		}
		return s
	}
	another := func(s *runtimeapi.InstanceMigrationStatus) { s.AttemptID = "a0" }
	elsewhere := func(s *runtimeapi.InstanceMigrationStatus) { s.TargetEndpoint = "tcp:c" }
	volatile := func(s *runtimeapi.InstanceMigrationStatus) { s.Durable = false }
	began := func(s *runtimeapi.InstanceMigrationStatus) { s.TransferStarted = true }
	flushed := func(s *runtimeapi.InstanceMigrationStatus) { s.DurableWrites = true }
	const unsaid, notLeft, notStayed = "has not said", "does not say that the guest left", "does not say for good that the guest stayed"
	for name, tt := range map[string]struct {
		was, now *runtimeapi.InstanceExecution
		said     *runtimeapi.InstanceMigrationStatus
		refusal  string
	}{
		"it left":                      {migrating("tcp:b", ""), at(2), said(runtimeapi.InstanceMigrationSucceeded), ""},
		"it left all the same":         {migrating("tcp:b", "why"), at(2), said(runtimeapi.InstanceMigrationSucceeded), ""},
		"it left, all written":         {migrating("tcp:b", ""), durablyAt(2), said(runtimeapi.InstanceMigrationSucceeded, flushed), ""},
		"all written, not said":        {migrating("tcp:b", ""), durablyAt(2), said(runtimeapi.InstanceMigrationSucceeded), "says durableWrites=false"},
		"all written, not recorded":    {migrating("tcp:b", ""), at(2), said(runtimeapi.InstanceMigrationSucceeded, flushed), "says durableWrites=true"},
		"no word":                      {migrating("tcp:b", ""), at(2), nil, unsaid},
		"the word of another attempt":  {migrating("tcp:b", ""), at(2), said(runtimeapi.InstanceMigrationSucceeded, another), unsaid},
		"the word of another endpoint": {migrating("tcp:b", ""), at(2), said(runtimeapi.InstanceMigrationSucceeded, elsewhere), unsaid},
		"on its way":                   {migrating("tcp:b", ""), at(2), said(runtimeapi.InstanceMigrationRunning), notLeft},
		"it stayed":                    {migrating("tcp:b", "why"), at(2), said(runtimeapi.InstanceMigrationCancelled), notLeft},

		"given up, never told":            {migrating("", "why"), burned(), nil, ""},
		"given up, cancelled":             {migrating("tcp:b", "why"), burned(), said(runtimeapi.InstanceMigrationCancelled), ""},
		"given up, failed before it went": {migrating("tcp:b", "why"), burned(), said(runtimeapi.InstanceMigrationFailed), ""},
		"given up, failed on the way":     {migrating("tcp:b", "why"), burned(), said(runtimeapi.InstanceMigrationFailed, began), notStayed},
		"given up, cancelled for now":     {migrating("tcp:b", "why"), burned(), said(runtimeapi.InstanceMigrationCancelled, volatile), notStayed},
		"given up, but it left":           {migrating("tcp:b", "why"), burned(), said(runtimeapi.InstanceMigrationSucceeded), notStayed},
		"given up without a word":         {migrating("tcp:b", "why"), burned(), nil, unsaid},
	} {
		w := runningWorld(nil)
		w.instances["web.e6"].Status.Migration = tt.said
		expect(t, name, judge(w, assignment(tt.was), assignment(tt.now)), tt.refusal)
	}

	// The end of the epoch, or of the assignment, waits for no word.
	lost, ended := frozen(1), released(1)
	lost.LastEpoch, ended.LastEpoch = 7, 7
	expect(t, "the source's host is lost", judge(runningWorld(nil), assignment(migrating("tcp:b", "")), assignment(lost)), "")
	expect(t, "the source's epoch is released", judge(runningWorld(nil), assignment(migrating("tcp:b", "")), assignment(ended)), "")
	was, now := assignment(migrating("tcp:b", "")), assignment(burned())
	was.Status.Delegation.Phase, now.Status.Delegation.Phase = "Revoking", "Revoking"
	expect(t, "the assignment ends", judge(runningWorld(nil), was, now), "")
	gone := runningWorld(nil)
	delete(gone.instances, "web.e6")
	expect(t, "the source is gone", judge(gone, assignment(migrating("tcp:b", "")), assignment(at(2))), "has not said")
}
