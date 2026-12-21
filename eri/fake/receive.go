// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The receive states, short.
const (
	receivePreparing = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PREPARING
	receiveReceiving = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVING
	receivePaused    = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED
	receivePromoting = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING
	receivePromoted  = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTED
	receiveLost      = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_LOST
)

// MigrationLink connects fake MachineRuntimes as one migration network, so
// that a migration between two of them is received (ERI
// eri.ectobase.dev/migration-paused-receive): a source's transfer reaches
// the target behind its endpoint, which receives it paused. A fake joins
// it with Link. It holds each target's receive, as the target's provider
// persists it: a Restart of either fake keeps it.
//
// A transfer to a target on the link starts only when the target is
// prepared for its attempt (its receive is PREPARING for it); otherwise it
// fails before it started. A transfer to an endpoint no target on the link
// serves (one outside the test) ends as MigrationHook says, as without a
// link. A transfer that succeeds makes the target RECEIVED_PAUSED before
// the source reports SUCCEEDED, as the provider persists the paused
// completion before the reception is acknowledged. A failed or cancelled
// transfer leaves the target PREPARING; one that failed after its transfer
// started leaves it RECEIVING.
//
// Its lock is taken under a fake's, never the other way round.
type MigrationLink struct {
	mu sync.Mutex
	// receives are the targets' receives, by the target's endpoint.
	receives map[string]*receiveRecord
	// acks are the attempts whose acknowledgement is held (HoldAck).
	acks map[string]*ackHold
}

// NewMigrationLink returns a link no fake has joined yet.
func NewMigrationLink() *MigrationLink {
	return &MigrationLink{receives: map[string]*receiveRecord{}, acks: map[string]*ackHold{}}
}

// receiveRecord is a target's receive.
type receiveRecord struct {
	// target is the machine that receives: an endpoint names one machine
	// of one fake, and a record of another is none of this one's.
	target  *machineEntry
	attempt string
	state   machinev1alpha1.MigrationReceiveState
}

// get returns a copy of endpoint's receive, and whether it has one.
func (l *MigrationLink) get(endpoint string) (receiveRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.receives[endpoint]
	if !ok {
		return receiveRecord{}, false
	}
	return *r, true
}

// set stores endpoint's receive.
func (l *MigrationLink) set(endpoint string, r receiveRecord) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.receives[endpoint] = &r
}

// serves reports whether a target on l is behind endpoint.
func (l *MigrationLink) serves(endpoint string) bool {
	_, ok := l.get(endpoint)
	return ok
}

// drop discards endpoint's receive by target: the endpoint stays known to
// the link, served by no machine, so a transfer to it fails.
func (l *MigrationLink) drop(endpoint string, target *machineEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r, ok := l.receives[endpoint]; ok && r.target == target {
		l.receives[endpoint] = &receiveRecord{}
	}
}

// move sets endpoint's receive of attempt to state when it is in one of
// from, and reports whether it did.
func (l *MigrationLink) move(endpoint, attempt string, state machinev1alpha1.MigrationReceiveState, from ...machinev1alpha1.MigrationReceiveState) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.receives[endpoint]
	if !ok || r.attempt != attempt {
		return false
	}
	for _, s := range from {
		if r.state == s {
			r.state = state
			return true
		}
	}
	return false
}

// Link joins f to l: f receives the migrations of the fakes on l paused,
// and its own reach the targets on l (see MigrationLink). f then advertises
// eri.ectobase.dev/migration-paused-receive. A fake that joined no link
// receives nothing, and its Promote takes no attempt: it models a runtime
// without paused receive. Link it before it serves.
func (f *MachineRuntime) Link(l *MigrationLink) {
	f.mu.Lock()
	f.link = l
	f.mu.Unlock()
	f.SetCapability(capability.MigrationPausedReceive, "true")
}

// promotion is the durable evidence that a machine reached PROMOTED: its
// machine_id, epoch and attempt.
type promotion struct {
	machineID string
	epoch     int64
	attempt   string
}

// receiveOf returns e's receive on f's link, and whether it has one. The
// caller holds f.mu.
func (f *MachineRuntime) receiveOf(e *machineEntry) (receiveRecord, bool) {
	if f.link == nil {
		return receiveRecord{}, false
	}
	r, ok := f.link.get(migrationEndpoint(e.ref.GetId()))
	if !ok || r.target != e {
		return receiveRecord{}, false
	}
	return r, true
}

// received reports whether e is a received target that only Promote (or
// DeleteMachine) leaves: RECEIVED_PAUSED or PROMOTING. The caller holds
// f.mu.
func (f *MachineRuntime) received(e *machineEntry) bool {
	r, ok := f.receiveOf(e)
	return ok && (r.state == receivePaused || r.state == receivePromoting)
}

// observeReceive sets m's receive and its state from e's, and records the
// loss of a received state whose VMM ended. The caller holds f.mu.
func (f *MachineRuntime) observeReceive(e *machineEntry, m *machinev1alpha1.Machine) {
	r, ok := f.receiveOf(e)
	if !ok {
		return
	}
	endpoint := migrationEndpoint(e.ref.GetId())
	if e.terminated && r.state != receivePromoted && r.state != receiveLost {
		f.link.move(endpoint, r.attempt, receiveLost, r.state)
		r.state = receiveLost
	}
	m.Receive = &machinev1alpha1.MigrationReceive{State: r.state, AttemptId: r.attempt}
	switch r.state {
	case receivePaused:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_PAUSED
	case receivePromoting:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_PAUSED
		if e.resumed {
			m.State = machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
		}
	}
}

// prepare binds e's receive to attempt (PrepareMigration of a fake on a
// link): a target that has received nothing (PREPARING) is bound anew,
// one a transfer reached is CONFLICT for another attempt. The caller
// holds f.mu.
func (f *MachineRuntime) prepare(e *machineEntry, attempt string) error {
	if err := validAttempt(attempt); err != nil {
		return err
	}
	r, ok := f.receiveOf(e)
	switch {
	case !ok || r.state == receivePreparing:
		f.link.set(migrationEndpoint(e.ref.GetId()), receiveRecord{target: e, attempt: attempt, state: receivePreparing})
	case r.attempt != attempt:
		return eristatus.Conflict("machine %s received attempt %s (%v), not %s", e.ref.GetId(), r.attempt, r.state, attempt)
	}
	return nil
}

// startTransfer starts the transfer of attempt to endpoint on f's link,
// and reports whether the target receives it: it is PREPARING for the
// attempt. The caller holds f.mu.
func (f *MachineRuntime) startTransfer(endpoint, attempt string) bool {
	return f.link.move(endpoint, attempt, receiveReceiving, receivePreparing)
}

// endTransfer settles the target's receive once the transfer of attempt to
// endpoint ended as phase (see MigrationLink). The caller holds f.mu.
func (l *MigrationLink) endTransfer(endpoint, attempt string, phase machinev1alpha1.MigrationPhase, transferStarted bool) {
	switch {
	case phase == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
		l.move(endpoint, attempt, receivePaused, receiveReceiving)
	case !transferStarted:
		l.move(endpoint, attempt, receivePreparing, receiveReceiving)
	}
}

// promotePaused is Promote of a fake on a link (see the ERI's
// MachineRuntime.Promote, paused receive), under f.mu: the promotion state
// machine RECEIVED_PAUSED → PROMOTING (before the resume) → resume →
// PROMOTED.
func (f *MachineRuntime) promotePaused(req *machinev1alpha1.PromoteRequest) (*machinev1alpha1.PromoteResponse, error) {
	ref, attempt := req.GetRef(), req.GetAttemptId()
	if err := validAttempt(attempt); err != nil {
		return nil, err
	}
	e, ok := f.machines[ref.GetId()]
	if !ok {
		// No record: OK only with the evidence that this machine, epoch
		// and attempt reached PROMOTED.
		if p, ok := f.promoted[ref.GetId()]; ok && p == (promotion{machineID: ref.GetMachineId(), epoch: ref.GetEpoch(), attempt: attempt}) {
			return &machinev1alpha1.PromoteResponse{}, nil
		}
		return nil, eristatus.ExecutionStateLost("machine %s: the host has no record of it, and no evidence it was promoted", ref.GetId())
	}
	if e.ref.GetMachineId() != ref.GetMachineId() || e.ref.GetEpoch() != ref.GetEpoch() {
		return nil, eristatus.Conflict("machine %s is %s at epoch %d", ref.GetId(), e.ref.GetMachineId(), e.ref.GetEpoch())
	}
	if err := f.tracker.Use(ref.GetMachineId(), ref.GetId(), ref.GetEpoch()); err != nil {
		// A promoted machine stays promoted when a newer epoch of its
		// Machine is created here since.
		if p, ok := f.promoted[ref.GetId()]; !ok || p != (promotion{machineID: ref.GetMachineId(), epoch: ref.GetEpoch(), attempt: attempt}) {
			return nil, err
		}
	}
	endpoint := migrationEndpoint(ref.GetId())
	r, ok := f.receiveOf(e)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s has received no migration", ref.GetId())
	}
	if r.attempt != attempt {
		return nil, eristatus.Conflict("machine %s received attempt %s, not %s", ref.GetId(), r.attempt, attempt)
	}
	if e.unreadable {
		return nil, status.Errorf(codes.Unavailable, "machine %s: its VMM does not answer", ref.GetId())
	}
	fault := PromoteNormally
	if f.PromoteHook != nil && r.state != receivePromoted {
		fault = f.PromoteHook(proto.CloneOf(ref))
	}
	if fault == PromoteLostBefore {
		e.terminated = true
	}
	lost := func() error {
		f.link.move(endpoint, attempt, receiveLost, r.state)
		return eristatus.ExecutionStateLost("machine %s: its VMM ended, and its received state with it", ref.GetId())
	}
	switch r.state {
	case receivePreparing, receiveReceiving:
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s has not received attempt %s (%v)", ref.GetId(), attempt, r.state)
	case receiveLost:
		return nil, lost()
	case receivePromoted:
		if e.terminated {
			return nil, eristatus.ExecutionStateLost("machine %s: its VMM ended, and its execution state with it", ref.GetId())
		}
		// Promoted: OK, without a call to the VMM.
		return answer(f, "Promote", &machinev1alpha1.PromoteResponse{Machine: f.snapshot(e, time.Now())}, nil)
	}
	if e.terminated {
		return nil, lost()
	}
	// PROMOTING is persisted before the resume.
	f.link.move(endpoint, attempt, receivePromoting, receivePaused)
	if fault == PromoteCrashBeforeResume {
		return nil, status.Errorf(codes.Unavailable, "the fake's provider crashed before it resumed machine %s", ref.GetId())
	}
	if !e.resumed {
		// The one authorized resume.
		e.resumed = true
		e.resumes++
	}
	if fault == PromoteCrashAfterResume {
		return nil, status.Errorf(codes.Unavailable, "the fake's provider crashed after it resumed machine %s", ref.GetId())
	}
	if err := f.tracker.Promote(ref.GetMachineId(), ref.GetEpoch()); err != nil {
		return nil, err
	}
	now := time.Now()
	e.mode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	// The guest runs on from its received state: it is observed on at once.
	e.power, e.observed, e.settle = machinev1alpha1.Power_POWER_ON, machinev1alpha1.Power_POWER_ON, now
	f.link.move(endpoint, attempt, receivePromoted, receivePromoting)
	f.promoted[ref.GetId()] = promotion{machineID: ref.GetMachineId(), epoch: ref.GetEpoch(), attempt: attempt}
	resp := &machinev1alpha1.PromoteResponse{Machine: f.snapshot(e, now)}
	if fault == PromoteLostAfter {
		e.terminated = true
	}
	return answer(f, "Promote", resp, nil)
}

// Executes reports whether the guest of machine id executes: an ACTIVE
// machine observed on, or a received target a Promote resumed, whose VMM
// lives. A received target executes nothing before its Promote. It is safe
// while the fake serves.
func (f *MachineRuntime) Executes(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if !ok || e.terminated {
		return false
	}
	if e.resumed {
		return true
	}
	e.refresh(time.Now())
	return e.mode == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && e.observed == machinev1alpha1.Power_POWER_ON
}

// Resumes is how often a Promote resumed machine id's received guest: one
// for a promoted target, however often it was promoted. It is safe while
// the fake serves.
func (f *MachineRuntime) Resumes(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.machines[id]; ok {
		return e.resumes
	}
	return 0
}

// SetUnreadable makes the VMM of machine id stop answering (a Promote is
// UNAVAILABLE), or, false, answer again. It reports whether the fake has
// the machine. It is safe while the fake serves.
func (f *MachineRuntime) SetUnreadable(id string, unreadable bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if ok {
		e.unreadable = unreadable
	}
	return ok
}

// Receive makes machine id, a target on f's link prepared for attempt
// (PREPARING), RECEIVED_PAUSED, as a successful transfer of the attempt
// from a source on the link does. It reports whether it did. It is safe
// while the fake serves.
func (f *MachineRuntime) Receive(id, attempt string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if f.link == nil || !ok {
		return false
	}
	if _, ok := f.receiveOf(e); !ok {
		return false
	}
	endpoint := migrationEndpoint(id)
	return f.link.move(endpoint, attempt, receiveReceiving, receivePreparing) && f.link.move(endpoint, attempt, receivePaused, receiveReceiving)
}

// ackHold is HoldAck of one attempt.
type ackHold struct {
	forwarded, decided, succeeded bool
}

// HoldAck holds the acknowledgement of attempt's transfer (design §7 #34,
// "the fake relay recorded complete-forwarded"): when the transfer
// completes, the relay forwards its Complete to the target, which is
// RECEIVED_PAUSED (CompleteForwarded reports it), and the source hears no
// acknowledgement: its attempt stays RUNNING until Ack says what it
// reports. Call it before the transfer completes. It is safe while the
// fakes serve.
func (l *MigrationLink) HoldAck(attempt string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.acks[attempt] = &ackHold{}
}

// CompleteForwarded reports whether the relay forwarded the Complete of
// attempt, whose acknowledgement HoldAck holds, to its target. The source
// notices its transfer's end when it is next asked (GetMachine,
// ListMachines), as a polling computelet does.
func (l *MigrationLink) CompleteForwarded(attempt string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	h := l.acks[attempt]
	return h != nil && h.forwarded
}

// Ack ends HoldAck of attempt: the source reports SUCCEEDED, or, if not
// succeeded, FAILED with its transfer started (the target keeps what it
// received). It takes effect when the source is next asked.
func (l *MigrationLink) Ack(attempt string, succeeded bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if h := l.acks[attempt]; h != nil {
		h.decided, h.succeeded = true, succeeded
	}
}

// heldAck reports whether a, a running attempt on l, stays RUNNING at now
// because its acknowledgement is held: once its transfer completed, its
// Complete is forwarded to the target first. An Ack decided ends the hold,
// with a's outcome set to what it says. The caller holds the source fake's
// lock.
func (l *MigrationLink) heldAck(a *migrationAttempt, now time.Time) bool {
	id := a.status.GetAttemptId()
	l.mu.Lock()
	h := l.acks[id]
	l.mu.Unlock()
	if h == nil || now.Before(a.settle) || a.outcome != MigrationSucceeds {
		return false
	}
	l.move(a.status.GetTargetEndpoint(), id, receivePaused, receiveReceiving)
	l.mu.Lock()
	defer l.mu.Unlock()
	h.forwarded = true
	if !h.decided {
		return true
	}
	if !h.succeeded {
		a.outcome = MigrationFailsAfterTransfer
	}
	delete(l.acks, id)
	return false
}
