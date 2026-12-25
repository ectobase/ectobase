// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// A live migration inside the cell (models/tla, CellLive). The record names the
// target's epoch before anybody else hears of it, and that epoch is used from then on.
// The target gets its grants in the mode of a target, with which it writes nothing, and
// receives the guest. The word of the source's host decides: once the guest left, the
// target's epoch is the current one, by one write of the record, and only then its
// grants become Active. If the guest stayed for good, the target goes. Without a word
// nothing is decided, unless the source's host is lost and its epoch cut off.

// lives is what became of the live attempts from epoch.
type lives struct {
	epoch  int64
	failed int // so many times the transfer failed
	// unplaced: no host was there to receive the guest.
	unplaced bool
}

// note changes what is known of the live attempts from s's current epoch.
func (r *Reconciler) note(s *state, change func(*lives)) lives {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.noteLocked(s, change)
}

func (r *Reconciler) noteLocked(s *state, change func(*lives)) lives {
	l := r.lives[s.uid()]
	if l.epoch != s.record().Epoch {
		l = lives{epoch: s.record().Epoch}
	}
	if change != nil {
		change(&l)
	}
	if r.lives == nil {
		r.lives = map[types.UID]lives{}
	}
	if l == (lives{epoch: l.epoch}) {
		delete(r.lives, s.uid())
	} else {
		r.lives[s.uid()] = l
	}
	return l
}

// receives: x is the target of a live migration.
func receives(x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.Role == runtimev1alpha1.RoleMigrationTarget
}

// received is what x's migration says of how x began, without one that it is the
// source of.
func received(x *runtimev1alpha1.MachineInstance) *runtimev1alpha1.InstanceMigration {
	if m := x.Spec.Migration; m != nil && m.ReceiveAttemptID != "" {
		return &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: m.ReceiveAttemptID, DurableWrites: m.DurableWrites}
	}
	return nil
}

// goesLive says how x leaves its host: live, to a host of the group it returns, or
// offline (""), as an attempt of central that nobody asked a mode for
// (lifecycle.ChooseMode). blocked is why it does neither. The caller holds mu.
func (r *Reconciler) goesLive(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (group, blocked string, err error) {
	host, err := r.host(ctx, x.Spec.HostRef)
	if err != nil {
		return "", "", err
	}
	if host == nil {
		return "", "", fmt.Errorf("the host %s is gone", x.Spec.HostRef.Name)
	}
	// What central's broker says of an instance's host, the cell reads off the host.
	inst, facts := x.DeepCopy(), broker.FactsOf(host)
	inst.Status.Host, inst.Status.HostCapabilities, inst.Status.HostMigrationGroup = host.Name, facts.Capabilities, facts.MigrationGroup
	var nets []runtimev1alpha1.NetworkAttachment
	var vols []runtimev1alpha1.VolumeAttachment
	for _, e := range entries(s.record()) {
		// The providers in central know the classes, and the broker brings their word.
		switch b := s.baseOf(e); {
		case b == nil:
			return "", "", fmt.Errorf("the copy of the assignment's grant of the recorded %s is missing", e.subject)
		case e.volume != "":
			vols = append(vols, *b.Object.(*runtimev1alpha1.VolumeAttachment))
		default:
			nets = append(nets, *b.Object.(*runtimev1alpha1.NetworkAttachment))
		}
	}
	refusal := lifecycle.LiveRefusal(&computev1alpha1.Machine{}, inst, nets, vols)
	if refusal == "" && s.nextEpoch() >= s.asg.Spec.Delegation.UpToEpoch {
		refusal = "the cell has one epoch left, and none for a recovery while the guest is sent"
	}
	l := r.noteLocked(s, nil)
	mode, why, blocked := lifecycle.ChooseMode(computev1alpha1.MigrationModeAuto, refusal, lifecycle.ModeAllowed(x, computev1alpha1.MigrationModeOffline),
		l.unplaced || l.failed >= 2, lifecycle.Stopped(&computev1alpha1.Machine{}, x))
	if mode == computev1alpha1.MigrationModeLive {
		return facts.MigrationGroup, "", nil
	}
	if blocked == "" {
		ctrl.LoggerFrom(ctx).Info("moving off a drained host without the guest's memory", "epoch", x.Spec.Epoch, "host", host.Name, "why", why)
	}
	return "", blocked, nil
}

// begin puts the live migration to t, which has its place, on record.
func (r *Reconciler) begin(ctx context.Context, s *state, t *runtimev1alpha1.MachineInstance) (move, error) {
	list := entries(s.record())
	same := len(list) == len(attached(t))
	for _, e := range list {
		base := s.baseOf(e)
		same = same && base != nil && names(t, s.renameTo(t.Spec.Epoch, base.GetName()))
	}
	if !same { // a disk or an interface came or went since
		return r.giveUp(ctx, t)
	}
	e := s.kept()
	e.LastEpoch = t.Spec.Epoch
	e.Migration = &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: t.Spec.Migration.ReceiveAttemptID, StartedAt: metav1.Now().Rfc3339Copy()}
	ctrl.LoggerFrom(ctx).Info("migrating live", "epoch", e.Epoch, "to", e.LastEpoch, "host", t.Spec.HostRef.Name)
	next, err := r.write(ctx, s, e, nil)
	return move{next: next}, err
}

// attached are the names of x's grants.
func attached(x *runtimev1alpha1.MachineInstance) []string {
	var out []string
	for _, v := range x.Spec.Volumes {
		if v.AttachmentName != "" {
			out = append(out, v.AttachmentName)
		}
	}
	for _, i := range x.Spec.Interfaces {
		out = append(out, i.AttachmentName)
	}
	return out
}

// live takes the live migration on record one step on. ending is why the source's
// epoch is over, if that waits for something, "" if it is not.
func (r *Reconciler) live(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, ending lifecycle.Ending) (move, error) {
	e, t := s.record(), s.target()
	m := e.Migration
	if m.RollingBack != "" {
		return r.back(ctx, s, x)
	}
	a, err := r.liveAttempt(ctx, s, x, t, ending)
	if err != nil {
		return move{}, err
	}
	if cause, ok := lifecycle.RollbackCause(a); ok {
		ctrl.LoggerFrom(ctx).Info("giving up a live migration", "epoch", e.Epoch, "to", e.LastEpoch, "cause", cause.Message)
		now := s.kept()
		now.Migration.RollingBack = cause.Message
		next, err := r.write(ctx, s, now, s.said())
		if next == wrote {
			r.note(s, func(l *lives) {
				if cause.MigrateFailed {
					l.failed++
				}
				l.unplaced = l.unplaced || cause.TargetTimedOut
			})
		}
		return move{next: next}, err
	}
	if t.Spec.Reservation != nil {
		t = t.DeepCopy()
		t.Spec.Reservation = nil
		next, err := done(r.Update(ctx, t), "starting the target "+t.Name)
		return move{next: next}, err
	}
	for _, do := range []func(context.Context, *state, *runtimev1alpha1.MachineInstance) (outcome, error){r.createGrants, r.bind} {
		if next, err := do(ctx, s, t); err != nil || next != waits {
			return move{next: next}, err
		}
	}
	if m.HandedOff == "" && a.Endpoint != "" {
		now := s.kept()
		now.Migration.HandedOff = a.Endpoint
		next, err := r.write(ctx, s, now, s.said())
		return move{next: next}, err
	}
	if m.HandedOff != "" {
		if next, err := r.tell(ctx, x, m.HandedOff, m.AttemptID, false); err != nil || next != waits {
			return move{next: next}, err
		}
	}
	return move{after: max(a.Deadline().Sub(a.Now), time.Second)}, nil
}

// liveAttempt is what is known of the live migration to t, nil if that is gone.
func (r *Reconciler) liveAttempt(ctx context.Context, s *state, x, t *runtimev1alpha1.MachineInstance, ending lifecycle.Ending) (lifecycle.Attempt, error) {
	m := s.record().Migration
	a := lifecycle.Attempt{
		Phase:            computev1alpha1.MigrationPhasePreparing,
		Mode:             computev1alpha1.MigrationModeLive,
		Requested:        drains(s, x),
		SourceRecovery:   ending,
		TargetRefused:    lifecycle.TargetRefusal(t),
		Endpoint:         lifecycle.Endpoint(t),
		HandedOff:        m.HandedOff,
		AttemptID:        m.AttemptID,
		Source:           x.Status.Migration,
		Started:          m.StartedAt.Time,
		Now:              time.Now(),
		NoFitTimeout:     r.noFitTimeout(),
		PrepareTimeout:   lifecycle.DefaultMigrationPrepareTimeout,
		MigrationTimeout: lifecycle.DefaultMigrationTimeout,
	}
	if m.HandedOff != "" {
		a.Phase = computev1alpha1.MigrationPhaseMigrating
	}
	if t == nil || !t.DeletionTimestamp.IsZero() {
		a.TargetLost = "the target is gone"
		return a, nil
	}
	lost, err := r.hostLost(ctx, t.Spec.HostRef)
	if lost {
		a.TargetLost = fmt.Sprintf("the target's host %s is lost", t.Spec.HostRef.Name)
	}
	return a, err
}

// tell has the host of x, the source, send the guest to endpoint, as the record says, or
// (withdrawn) not send it any more and say what became of it.
func (r *Reconciler) tell(ctx context.Context, x *runtimev1alpha1.MachineInstance, endpoint, attempt string, withdrawn bool) (outcome, error) {
	want := x.DeepCopy()
	if want.Spec.Migration = received(x); want.Spec.Migration == nil {
		want.Spec.Migration = &runtimev1alpha1.InstanceMigration{}
	}
	want.Spec.Migration.TargetEndpoint, want.Spec.Migration.AttemptID, want.Spec.Migration.Withdrawn = endpoint, attempt, withdrawn
	if apiequality.Semantic.DeepEqual(want.Spec, x.Spec) {
		return waits, nil
	}
	return done(r.Update(ctx, want), "telling the source "+x.Name)
}

// back gives the live migration up. If the source may have been told, its host is
// asked not to send the guest, and only its answer ends the wait: that the guest
// stayed for good, or that it left all the same (arrive).
func (r *Reconciler) back(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (move, error) {
	m := s.record().Migration
	if m.HandedOff != "" {
		if next, err := r.tell(ctx, x, m.HandedOff, m.AttemptID, true); err != nil || next != waits {
			return move{next: next}, err
		}
		if lifecycle.HandOffOutcome(m.HandedOff, m.AttemptID, x) != lifecycle.OutcomeNone {
			return move{}, nil
		}
	}
	e := s.kept()
	e.Migration = nil
	next, err := r.write(ctx, s, e, s.said())
	return move{next: next}, err
}

// arrive makes the target's epoch the current one, once the source's host says that the
// guest left. Nothing comes before that, whatever else is wanted: the guest is there
// now, and stands still.
func (r *Reconciler) arrive(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	e := s.record()
	if m := e.Migration; m == nil || x == nil || m.HandedOff == "" ||
		lifecycle.HandOffOutcome(m.HandedOff, m.AttemptID, x) != lifecycle.OutcomeSucceeded || s.phase() != runtimev1alpha1.DelegationPhaseActive {
		return waits, nil
	}
	list, now := entries(e), metav1.Now().Rfc3339Copy()
	for i := range list {
		list[i].epoch += e.LastEpoch - e.Epoch
	}
	next := &runtimev1alpha1.InstanceExecution{Epoch: e.LastEpoch, Subjects: recordOf(list), Handover: e.Handover, Previous: &runtimev1alpha1.ExecutionEnd{
		Reason: runtimev1alpha1.ExecutionMigration, HostRef: x.Spec.HostRef.DeepCopy(), EndedAt: now, AdvancedAt: now, DurableWrites: x.Status.Migration.DurableWrites}}
	if t := s.target(); t != nil {
		next.HostRef = t.Spec.HostRef.DeepCopy()
	}
	ctrl.LoggerFrom(ctx).Info("a live migration arrived", "epoch", e.LastEpoch, "from", e.Epoch)
	return r.write(ctx, s, next, nil)
}

// activate lets x, a target that was reached, write: its providers promote its grants.
func (r *Reconciler) activate(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	if receives(x) {
		return waits, nil
	}
	next := waits
	for _, e := range entries(s.record()) {
		n, err := r.activateGrant(ctx, s.grantOf(e))
		if err != nil {
			return next, err
		}
		if n != waits {
			next = n
		}
	}
	return next, nil
}

// activateGrant is activate for g, nil if it is not there.
func (r *Reconciler) activateGrant(ctx context.Context, g *grant) (outcome, error) {
	if g == nil || g.deleting() || g.mode != runtimev1alpha1.GrantModeMigrationTarget {
		return waits, nil
	}
	obj := g.DeepCopyObject().(client.Object)
	switch o := obj.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		o.Spec.Mode = runtimev1alpha1.GrantModeActive
	case *runtimev1alpha1.VolumeAttachment:
		o.Spec.Mode = runtimev1alpha1.GrantModeActive
	}
	return done(r.Update(ctx, obj), "activating the grant "+g.GetName())
}
