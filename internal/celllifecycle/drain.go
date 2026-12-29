// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// A drain of a host moves its Machines inside the cell. The execution of the next
// epoch is made first and only holds a place (its target). Once it has a host, the
// Machine goes there live (see live.go); or the VM stops, its epoch is released, and
// the target runs the next one. Without a place the VM is not touched.

// drainPoll is when a drain is looked at again that waits for other Machines to move,
// and brakePoll a recovery that the brake on mass loss holds: hosts that renew their
// Leases before they were declared Lost change no Host.
const drainPoll, brakePoll = 5 * time.Second, 5 * time.Second

// move is where the drain of an execution's host stands.
type move struct {
	next  outcome           // it did a step
	off   bool              // the VM is to be off
	leave bool              // it is, or its host had its time, and has a place to go to: the epoch can be left
	why   *metav1.Condition // what it waits for, if that has a name
	after time.Duration     // look again
}

// drains: the host of x is drained, and the cell is to move x off it. It does not move a
// Machine whose evictionStrategy is External (see evicted): that one runs on, asks for no
// place, and nobody waits for its turn.
func drains(s *state, x *runtimev1alpha1.MachineInstance) bool {
	return onDrained(s, x) && s.asg.Spec.EvictionStrategy != runtimev1alpha1.EvictionStrategyExternal
}

// onDrained: the host of x is drained, and x is to leave it, whoever sees to that.
func onDrained(s *state, x *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonDrain && x.Spec.HostRef != nil &&
		x.DeletionTimestamp.IsZero() && s.phase() == runtimev1alpha1.DelegationPhaseActive
}

// evicted is EvictionRequested=True while the execution of e runs on a drained host and
// a controller outside of ectobase is to replace it (evictionStrategy External), else nil.
func (s *state) evicted(e *runtimev1alpha1.InstanceExecution) *metav1.Condition {
	x := s.current()
	if x == nil || x.Spec.Epoch != e.Epoch || s.asg.Spec.EvictionStrategy != runtimev1alpha1.EvictionStrategyExternal || !onDrained(s, x) {
		return nil
	}
	return &metav1.Condition{Type: runtimev1alpha1.ConditionEvictionRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostDrain,
		Message: fmt.Sprintf("host %s is drained, and waits for the controller of the Machine to replace and delete it", x.Spec.HostRef.Name)}
}

// target is the execution that holds a place for the next epoch, or that a live
// migration goes to, nil if there is none. One that is being deleted is no place to go
// to, but as long as it is there its name is taken.
func (s *state) target() *runtimev1alpha1.MachineInstance {
	e := s.record()
	if e == nil {
		return nil
	}
	for _, x := range s.executions {
		switch {
		case !s.mine(x.Spec.AssignmentRef.UID):
		case e.Migration != nil && x.Spec.Epoch == e.LastEpoch, e.Migration == nil && x.Spec.Epoch == s.nextEpoch() && x.Spec.Reservation != nil:
			return x
		}
	}
	return nil
}

// keepsTarget: the Machine may still go to its target. It does not once its epoch ends
// in any other way than by the move.
func (s *state) keepsTarget() bool {
	e := s.record()
	if s.ending() || e == nil || s.hands() == runtimev1alpha1.HandoverSending || s.left() {
		return false
	}
	if e.Release != nil {
		return e.Release.Reason == runtimev1alpha1.ExecutionMigration
	}
	return e.FenceReason == ""
}

// drain says what the drain of x's host asks for now. The next execution gets its
// place first. Then the VM stops, so that its guest can end in order. If its host does not
// stop it in time (stopsBy), the epoch is given up all the same, and cut off. Before
// the stop everything the next epoch needs has to be there; until the release the
// drain can be taken back, and the VM is powered on again. The record decides which of the
// two comes first (run).
func (r *Reconciler) drain(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (move, error) {
	if s.record().Migration != nil {
		return r.live(ctx, s, x, "")
	}
	t := s.target()
	if !drains(s, x) || s.lastEpoch() {
		r.asksNoMore(s)
		if t != nil {
			return r.giveUp(ctx, t)
		}
		return move{}, nil
	}
	if _, missing := s.next(); missing != "" {
		if t != nil { // it holds no room for as long as that takes
			return r.giveUp(ctx, t)
		}
		return move{why: waiting(runtimev1alpha1.ReasonWaitingForGrants, "epoch %d is to move off host %s, and the next one waits for the grant %s",
			x.Spec.Epoch, x.Spec.HostRef.Name, missing)}, nil
	}
	if t == nil {
		if x.Status.State == runtimev1alpha1.InstanceStatePaused {
			return move{why: stays(x, runtimev1alpha1.ReasonAwaitingOperator, lifecycle.PausedMessage)}, nil
		}
		return r.reserve(ctx, s, x)
	}
	if !t.DeletionTimestamp.IsZero() {
		return move{why: s.noPlace()}, nil // the next one takes its name
	}
	a, err := r.attempt(ctx, x, t)
	if err != nil {
		return move{}, err
	}
	if cause, ok := lifecycle.RollbackCause(a); ok {
		return r.noMove(ctx, s, x, t, cause)
	}
	offlineReason := t.Spec.Reservation.OfflineReason
	if t.Spec.HostRef == nil {
		// What was said of the attempt before stays until this one has a place.
		why := s.noPlace()
		if why == nil && offlineReason != "" {
			why = waiting(runtimev1alpha1.ReasonWaitingForOfflineMove, "looking for a place for an offline move from host %s: %s", x.Spec.HostRef.Name, offlineReason)
		}
		return move{why: why, after: max(a.Deadline().Sub(a.Now), time.Second)}, nil
	}
	if receives(t) {
		return r.begin(ctx, s, x, t)
	}
	if x.Spec.Power != runtimev1alpha1.PowerOff {
		return move{off: true}, nil
	}
	until := r.stopsBy(s)
	if instance.GuestStopped(x) || expired(until) {
		return move{off: true, leave: true}, nil
	}
	why := waiting(runtimev1alpha1.ReasonStopping, "epoch %d is to move from host %s to host %s once its guest has stopped%s%s",
		x.Spec.Epoch, x.Spec.HostRef.Name, t.Spec.HostRef.Name, s.wayOut(), s.cutsOffAt(until))
	if offlineReason != "" {
		why.Message += ". Moving offline (" + offlineReason + ")"
	}
	return move{off: true, why: why}, nil
}

// attempt is what is known of the move from x to t, for the reasons to give it up that
// central's moves have too (lifecycle.RollbackCause).
func (r *Reconciler) attempt(ctx context.Context, x, t *runtimev1alpha1.MachineInstance) (lifecycle.Attempt, error) {
	a := lifecycle.Attempt{
		Phase:            computev1alpha1.MigrationPhasePreparing,
		Mode:             computev1alpha1.MigrationModeOffline,
		Requested:        true,
		TargetUnplaced:   lifecycle.TargetUnplaced(t),
		TargetNoFit:      lifecycle.TargetNoFit(t),
		Started:          t.CreationTimestamp.Time,
		Now:              time.Now(),
		NoFitTimeout:     r.noFitTimeout(),
		PrepareTimeout:   lifecycle.DefaultMigrationPrepareTimeout,
		MigrationTimeout: lifecycle.DefaultMigrationTimeout,
	}
	if t.Spec.HostRef == nil {
		if a.TargetNoFit != "" && a.Now.Before(a.Started.Add(a.NoFitTimeout)) && r.aloneInGroup(ctx, x.Spec.HostRef, t) {
			a.NoFitTimeout = 0
			a.TargetNoFit = fmt.Sprintf("no other host in migration group %q", t.Spec.MigrationGroup)
		}
		return a, nil
	}
	a.Phase = computev1alpha1.MigrationPhaseStopping
	lost, err := r.hostLost(ctx, t.Spec.HostRef)
	if lost {
		a.TargetLost = fmt.Sprintf("the target's host %s is lost", t.Spec.HostRef.Name)
	}
	return a, err
}

// aloneInGroup checks the hosts themselves after the scheduler found no place.
// Wait for room if a peer exists, even one that is full or temporarily unavailable.
func (r *Reconciler) aloneInGroup(ctx context.Context, source *runtimev1alpha1.HostReference, t *runtimev1alpha1.MachineInstance) bool {
	group := t.Spec.MigrationGroup
	if !receives(t) || t.Spec.Reservation == nil || group == "" {
		return false
	}
	scheduled := meta.FindStatusCondition(t.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	if scheduled == nil || scheduled.Reason != runtimev1alpha1.ReasonNoFit || scheduled.ObservedGeneration != t.Generation {
		return false
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := r.APIReader.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelMigrationGroup: group}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "cannot list hosts, waiting for live placement", "group", group)
		return false
	}
	if len(hosts.Items) != 1 {
		return false
	}
	h := &hosts.Items[0]
	return h.Name == source.Name && !hosteligibility.Over(h, *source) && !hosteligibility.Lost(h)
}

// noMove ends the attempt to move x to t, for cause. If that is the want of a place,
// it says so before t goes, and the word stays until there is one.
func (r *Reconciler) noMove(ctx context.Context, s *state, x, t *runtimev1alpha1.MachineInstance, cause lifecycle.Cause) (move, error) {
	unplaced := cause.Unplaced || cause.TargetTimedOut
	if unplaced && receives(t) && lifecycle.ModeAllowed(x, computev1alpha1.MigrationModeOffline) {
		// Any host that has room will do for a VM that stops. It looks for one now.
		r.note(s, func(l *lives) { l.unplaced = cause.Message })
		return r.giveUp(ctx, t)
	}
	if unplaced {
		r.note(s, func(l *lives) { l.unplaced = "" })
		why := stays(x, runtimev1alpha1.ReasonNoPlaceInCell, cause.Message)
		if was := s.said(); was == nil || was.Reason != why.Reason || was.Message != why.Message {
			next, err := r.write(ctx, s, s.kept(), why)
			return move{next: next, why: why, after: again}, err
		}
	}
	ctrl.LoggerFrom(ctx).Info("giving up the move off a drained host", "epoch", x.Spec.Epoch, "host", x.Spec.HostRef.Name, "cause", cause.Message)
	r.mu.Lock()
	r.keepLocked(s, asking{gaveUp: time.Now()})
	r.mu.Unlock()
	return r.giveUp(ctx, t)
}

// asking is what is known of a Machine that is to leave a drained host, and has no place.
type asking struct {
	// asked is when it last wanted to look for a place, zero if not since it gave up.
	asked time.Time
	// gaveUp is when it last found none, zero if it has not looked yet.
	gaveUp time.Time
	// wait is how long after that it looks again, zero for retryDelay.
	wait time.Duration
}

// keepLocked keeps a for s's Machine, and drops those that asked no more.
func (r *Reconciler) keepLocked(s *state, a asking) {
	for uid, o := range r.asking {
		if time.Since(o.asked) > 3*drainPoll && time.Since(o.gaveUp) > cmp.Or(o.wait, r.retryDelay())+3*drainPoll {
			delete(r.asking, uid)
		}
	}
	if r.asking == nil {
		r.asking = map[types.UID]asking{}
	}
	r.asking[s.uid()] = a
}

// asks notes that s's Machine wants to look for a place. If it is too soon after it
// found none, it returns how long to wait, and the Machine does not count as asking.
func (r *Reconciler) asks(s *state) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := r.asking[s.uid()]
	if left := cmp.Or(a.wait, r.retryDelay()) - time.Since(a.gaveUp); left > 0 {
		return left
	}
	a.asked = time.Now()
	r.keepLocked(s, a)
	return 0
}

// asksNoMore forgets s's Machine, which is not to leave its host any more.
func (r *Reconciler) asksNoMore(s *state) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.asking, s.uid())
	// A later drain may find a place for a live move, even at this epoch.
	if s.record() != nil && r.lives[s.key].unplaced != "" {
		r.noteLocked(s, func(l *lives) { l.unplaced = "" })
	}
}

// othersFirstLocked: another Machine asks too, and looked longer ago than s's, or never.
// One that has stopped asking, whatever the cause, counts for three polls at most.
func (r *Reconciler) othersFirstLocked(s *state) bool {
	mine := r.asking[s.uid()]
	for _, o := range r.asking {
		if time.Since(o.asked) <= 3*drainPoll && o.gaveUp.Before(mine.gaveUp) {
			return true
		}
	}
	return false
}

// stays says why x stays on its host, which is drained.
func stays(x *runtimev1alpha1.MachineInstance, reason, why string) *metav1.Condition {
	return waiting(reason, "epoch %d stays on host %s, which is drained: %s", x.Spec.Epoch, x.Spec.HostRef.Name, why)
}

// giveUp deletes t, which only holds a place. No host has anything of it, and the
// scheduler lets go of it, also if its host is Lost.
func (r *Reconciler) giveUp(ctx context.Context, t *runtimev1alpha1.MachineInstance) (move, error) {
	if !t.DeletionTimestamp.IsZero() {
		return move{}, nil
	}
	next, err := done(r.delete(ctx, t), "giving up the place of the execution "+t.Name)
	return move{next: next}, err
}

// noPlace is what was said of the last attempt, if it found no place.
func (s *state) noPlace() *metav1.Condition {
	if c := s.said(); c != nil && c.Reason == runtimev1alpha1.ReasonNoPlaceInCell {
		return c
	}
	return nil
}

func (r *Reconciler) noFitTimeout() time.Duration {
	return cmp.Or(r.NoFitTimeout, lifecycle.DefaultMigrationNoFitTimeout)
}

func (r *Reconciler) retryDelay() time.Duration {
	return cmp.Or(r.RetryDelay, lifecycle.DefaultMigrationRetryDelay)
}

// reserve makes the execution that holds a place for x's next epoch, if it is this
// Machine's turn. At most DrainConcurrency Machines of the cell are on their way off a
// drained host at once, so counting them and making one more go under one lock. Among
// those that ask, who looked longest ago goes first. So each gets its turn, however many
// find no place. This only sets the pace and the order: one too many, or one out of
// order, as after a change of leaders, does no harm.
func (r *Reconciler) reserve(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (move, error) {
	// The brake on mass loss holds a planned move too: it takes room in the cell.
	held, err := r.Brake(ctx)
	if err != nil {
		return move{}, err
	}
	if r.roomless(held != "") {
		return move{why: stays(x, runtimev1alpha1.ReasonNoPlaceInCell, held+", so the cell has no room to give"), after: drainPoll}, nil
	}
	wait := held
	if wait == "" {
		if left := r.asks(s); left > 0 {
			return move{why: s.noPlace(), after: left}, nil
		}
		// The cache is asked first, without the lock, as many may wait for long.
		wait, err = r.turn(ctx, r.Client, s)
	}
	if err != nil || wait != "" {
		ctrl.LoggerFrom(ctx).V(1).Info("a drain waits", "for", wait)
		return move{why: s.noPlace(), after: drainPoll}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.othersFirstLocked(s) {
		return move{why: s.noPlace(), after: drainPoll}, nil
	}
	if wait, err = r.turn(ctx, r.APIReader, s); err != nil || wait != "" {
		return move{why: s.noPlace(), after: drainPoll}, err
	}
	// It has its turn, and holds nobody up from here on, whatever comes of it.
	delete(r.asking, s.uid())
	live, blocked, left, err := r.goesLive(ctx, s, x)
	if err != nil {
		return move{}, err
	}
	if left > 0 {
		return move{why: s.noPlace(), after: left}, nil
	}
	if blocked != "" {
		return move{why: stays(x, runtimev1alpha1.ReasonAwaitingOperator, blocked), after: r.retryDelay()}, nil
	}
	t, err := s.reservation(x, live)
	if err != nil {
		return move{}, err
	}
	if live == "" {
		// Keep the explanation through a change of leaders while the reservation
		// waits for room or the guest stops.
		t.Spec.Reservation.OfflineReason = r.lives[s.key].unplaced
	}
	next, err := done(r.Create(ctx, t), "reserving a place for the execution "+t.Name)
	return move{next: next, why: s.noPlace()}, err
}

// roomless reports whether the brake, which holds planned moves back now or does not,
// has held them for as long as a Machine waits for a place (NoFitTimeout). The cell has
// no room to give then, and central is asked for another one. Not at once: the brake
// also holds for a moment after each change of leaders. What nobody asked for a while
// may have let go in between, and counts anew.
func (r *Reconciler) roomless(held bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if !held {
		r.brakeSince = time.Time{}
		return false
	}
	if r.brakeSince.IsZero() || now.Sub(r.brakeAsked) > 3*drainPoll {
		r.brakeSince = now
	}
	r.brakeAsked = now
	return now.Sub(r.brakeSince) >= r.noFitTimeout()
}

// turn says what the move of s's Machine waits for, "" if nothing: enough other
// Machines are on their way.
func (r *Reconciler) turn(ctx context.Context, c client.Reader, s *state) (string, error) {
	// Every instance, but no copy of each if c is the cache: they are its own then, and
	// are only read here.
	all := &runtimev1alpha1.MachineInstanceList{}
	if err := c.List(ctx, all, client.UnsafeDisableDeepCopy); err != nil {
		return "", fmt.Errorf("listing the instances: %w", err)
	}
	limit := cmp.Or(r.DrainConcurrency, lifecycle.DefaultDrainConcurrency)
	if busy := onTheirWay(all.Items, s.key); busy >= limit {
		return fmt.Sprintf("%d other Machines that move, of at most %d at once", busy, limit), nil
	}
	return "", nil
}

// onTheirWay counts the Machines among the cell's instances, the one of assignment
// self left out, that are on their way off a drained host.
func onTheirWay(instances []runtimev1alpha1.MachineInstance, self client.ObjectKey) int {
	executions := map[client.ObjectKey]*runtimev1alpha1.MachineInstance{}
	for i := range instances {
		if x := &instances[i]; x.Spec.AssignmentRef != nil {
			executions[client.ObjectKeyFromObject(x)] = x
		}
	}
	busy := 0
	for i := range instances {
		a := &instances[i]
		if a.Spec.Role != runtimev1alpha1.RoleAssignment || a.Status.Execution == nil || client.ObjectKeyFromObject(a) == self {
			continue
		}
		at := func(epoch int64) *runtimev1alpha1.MachineInstance {
			return executions[client.ObjectKey{Namespace: a.Namespace, Name: fmt.Sprintf("%s.e%d", a.Spec.MachineRef.Name, epoch)}]
		}
		if moves(a, at(a.Status.Execution.Epoch), at(a.Status.Execution.Used()+1)) {
			busy++
		}
	}
	return busy
}

// moves: the Machine of assignment a is on its way off a drained host, from its
// reservation until it has started where it went. o is its current execution, and t the
// next one, nil if there is none.
func moves(a, o, t *runtimev1alpha1.MachineInstance) bool {
	e := a.Status.Execution
	switch {
	case !a.DeletionTimestamp.IsZero():
		return false
	case e.Handover != nil && e.Handover.State == runtimev1alpha1.HandoverSending:
		return true
	case e.Handover != nil && (e.Handover.State == runtimev1alpha1.HandoverLeft || e.Handover.State == runtimev1alpha1.HandoverLost):
		return false
	case e.Release != nil:
		return e.Release.Reason == runtimev1alpha1.ExecutionMigration
	case e.Migration != nil:
		return true
	case t != nil && t.Spec.Reservation != nil:
		return true
	}
	return e.Previous != nil && e.Previous.Reason == runtimev1alpha1.ExecutionMigration && (o == nil || !started(o))
}

// started: x's host has it, and runs its VM if that is to run.
func started(x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.HostRef != nil && x.Spec.Reservation == nil &&
		(x.Spec.Power == runtimev1alpha1.PowerOff || x.Status.State != "" && x.Status.State != runtimev1alpha1.InstanceStatePending)
}

// reservation is the execution of the next epoch, as long as it only holds a place: it
// says what its grants will ask of a host, as the Ready ones of x do. What has none yet
// gets its room with its grant, as for any execution that runs. If live is not empty,
// it is the target of a live migration, on a host of that migration group.
func (s *state) reservation(x *runtimev1alpha1.MachineInstance, live string) (*runtimev1alpha1.MachineInstance, error) {
	spec := s.specAt(s.nextEpoch())
	spec.Reservation = &runtimev1alpha1.InstanceReservation{}
	if live != "" {
		spec.Role, spec.MigrationGroup = runtimev1alpha1.RoleMigrationTarget, live
		spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: string(uuid.NewUUID())}
	}
	granted := func(name string) *grant {
		if base := s.base(name); base != nil {
			if g := s.grantOf(at(base, s.used())); g.ready() {
				return g
			}
		}
		return nil
	}
	for _, v := range s.asg.Spec.Volumes {
		g := granted(v.AttachmentName)
		if g == nil {
			continue
		}
		reserved, err := instance.ReservedVolume(v.Name, g.Object.(*runtimev1alpha1.VolumeAttachment))
		if err != nil {
			return nil, err
		}
		v.AttachmentName = s.renameTo(spec.Epoch, v.AttachmentName)
		spec.Volumes = append(spec.Volumes, *v.DeepCopy())
		spec.Reservation.Volumes = append(spec.Reservation.Volumes, reserved)
	}
	for _, i := range s.asg.Spec.Interfaces {
		g := granted(i.AttachmentName)
		if g == nil {
			continue
		}
		spec.Reservation.Interfaces = append(spec.Reservation.Interfaces, instance.ReservedInterface(i.Name, g.Object.(*runtimev1alpha1.NetworkAttachment)))
		i.AttachmentName = s.renameTo(spec.Epoch, i.AttachmentName)
		spec.Interfaces = append(spec.Interfaces, i)
	}
	return s.instance(spec), nil
}
