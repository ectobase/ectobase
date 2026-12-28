// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// A live migration between cells (models/tla, Handover). Central prepares a range for the
// other cell and orders this one to send the guest there. This cell gives the Machine up
// on its record first (Sending), and takes it back only if the source's host says for good
// that the guest stayed. The other cell has the Machine once the backend of its first disk
// promoted it there (TookOver), which the backend does only with nothing of this cell left
// on that disk. This cell lets go of that one last, so all others are free then. Central
// is not needed for any of it. What neither cell can settle, central decides, at that
// backend.

// firstDisk is the name of the assignment's grant of the disk by which the Machine changes
// hands: the first, which it boots from, so it never changes. Both cells get the same
// volumes from central. It is "" for a Machine without a disk, which no cell takes over.
func (s *state) firstDisk() string {
	if len(s.asg.Spec.Volumes) == 0 {
		return ""
	}
	return s.asg.Spec.Volumes[0].AttachmentName
}

// decisive is the entry of list that is the first disk, nil if there is none, or the copy
// of its grant is missing: then nothing says whose the Machine is.
func (s *state) decisive(list []entry) *entry {
	base := s.base(s.firstDisk())
	i := slices.IndexFunc(list, func(e entry) bool { return base != nil && s.baseOf(e) == base })
	if i < 0 {
		return nil
	}
	return &list[i]
}

// hands is the state of the Machine's last live migration from or to another cell, "" if
// there was none.
func (s *state) hands() runtimev1alpha1.HandoverState {
	if e := s.record(); e != nil && e.Handover != nil {
		return e.Handover.State
	}
	return ""
}

// expects: the Machine is not this cell's yet.
func (s *state) expects() bool {
	return s.hands() == runtimev1alpha1.HandoverReceiving || s.hands() == runtimev1alpha1.HandoverNoGuest
}

// handing is e with the state of its handover changed, and why.
func handing(e *runtimev1alpha1.InstanceExecution, to runtimev1alpha1.HandoverState, format string, args ...any) *runtimev1alpha1.InstanceExecution {
	e.Handover = e.Handover.DeepCopy()
	e.Handover.State, e.Handover.Message = to, fmt.Sprintf(format, args...)
	return e
}

// ended is e, whose epoch ends for why: if the guest was being sent, nobody here knows
// where it is, and this cell has the Machine no more.
func ended(e *runtimev1alpha1.InstanceExecution, why string) *runtimev1alpha1.InstanceExecution {
	if e.Handover != nil && e.Handover.State == runtimev1alpha1.HandoverSending {
		return handing(e, runtimev1alpha1.HandoverLost, "%s", why)
	}
	return e
}

// responsible is who has the Machine by the record e, for people to see. The cell that a
// live migration goes to says nothing before it has it. The one it comes from does not
// know the end: once it gave the Machine up, it only says where that went. Nobody has one
// that was given back, until central takes it.
func (s *state) responsible(e *runtimev1alpha1.InstanceExecution) *runtimev1alpha1.Responsibility {
	now := &runtimev1alpha1.Responsibility{SinceEpoch: s.asg.Spec.Epoch + 1, Since: ptr.To(metav1.Now().Rfc3339Copy())}
	if was := s.asg.Status.Responsible; was != nil && was.SinceEpoch == now.SinceEpoch {
		now.Since = was.Since
	}
	if ref := s.asg.Spec.CellRef; ref != nil {
		now.Name = ref.Name
	}
	if e.GivenBack() {
		now.Name = ""
		return now
	}
	if e.Handover == nil {
		return now
	}
	switch e.Handover.State {
	case runtimev1alpha1.HandoverReceiving, runtimev1alpha1.HandoverNoGuest:
		return nil
	case runtimev1alpha1.HandoverSending, runtimev1alpha1.HandoverLeft, runtimev1alpha1.HandoverLost:
		now.Name = ""
		if m := s.asg.Spec.Migration; m != nil && m.AttemptID == e.Handover.AttemptID {
			now.MovingTo = m.TargetCell
		} else if was := s.asg.Status.Responsible; was != nil {
			now.MovingTo = was.MovingTo
		}
	}
	return now
}

// left: the Machine left this cell for good.
func (s *state) left() bool {
	return s.hands() == runtimev1alpha1.HandoverLeft || s.hands() == runtimev1alpha1.HandoverLost
}

// ordered answers central's order to send the guest to another cell, once: it gives the
// Machine up, or says why it does not follow. l is why the epoch has to be left anyway.
func (r *Reconciler) ordered(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, l leaves) (outcome, error) {
	m, h := s.asg.Spec.Migration, s.record().Handover
	if m == nil || m.TargetEndpoint == "" || h != nil && h.AttemptID == m.AttemptID {
		return waits, nil
	}
	e := s.kept()
	e.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: m.AttemptID, State: runtimev1alpha1.HandoverStayed, Endpoint: m.TargetEndpoint}
	switch {
	case m.Withdrawn:
		e.Handover.Message = "the order was taken back before the guest was sent"
	case s.phase() != runtimev1alpha1.DelegationPhaseActive:
		return waits, nil
	case e.Migration != nil:
		e.Handover.Message = "the Machine migrates inside its cell"
	case x == nil || l.reason != "" || x.Spec.Power == runtimev1alpha1.PowerOff || x.Status.State != runtimev1alpha1.InstanceStateRunning || !x.DeletionTimestamp.IsZero():
		e.Handover.Message = "the guest does not run"
	case s.lastEpoch():
		e.Handover.Message = "the last epoch of the range runs, which only central ends"
	case s.lacks(x) != "":
		// The target has it. Central asks again, and waits for the guest to get a volume. The
		// cell agent tells it of an interface, with which the guest does not move live.
		e.Handover.Message = fmt.Sprintf("the guest does not have the %s yet", s.lacks(x))
	default:
		e.Handover.State = runtimev1alpha1.HandoverSending
	}
	ctrl.LoggerFrom(ctx).Info("ordered to send the guest to another cell", "epoch", e.Epoch, "attempt", m.AttemptID, "state", e.Handover.State, "why", e.Handover.Message)
	return r.write(ctx, s, e, s.said())
}

// lacks is a volume or an interface of the assignment that x does not name, "" if it
// names all.
func (s *state) lacks(x *runtimev1alpha1.MachineInstance) string {
	for _, v := range s.asg.Spec.Volumes {
		if !names(x, s.rename(v.AttachmentName)) {
			return "volume " + v.Name
		}
	}
	for _, i := range s.asg.Spec.Interfaces {
		if !names(x, s.rename(i.AttachmentName)) {
			return "interface " + i.Name
		}
	}
	return ""
}

// send has the source's host send the guest, and goes by its word: the guest left, and
// the epoch is released for good; or it stayed, and the cell goes on. Nothing is decided
// without a word, but if the host is lost: its generation ends as in any recovery, so
// the guest is not there any more, and the epoch is cut off. Or if the host asks for the
// recovery as the machine ended, and says nothing of the guest: nobody will, and the epoch
// is released. The Machine is no longer this cell's in both cases, and central decides. But
// a host that was never told of the attempt sent nothing, and needs no word. l is why the
// epoch has to be left.
func (r *Reconciler) send(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, l leaves) (outcome, error) {
	h := s.record().Handover
	switch lifecycle.HandOffOutcome(h.Endpoint, h.AttemptID, x) {
	case lifecycle.OutcomeSucceeded:
		return r.releaseAs(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverLeft, ""), runtimev1alpha1.ExecutionMigration, x.Spec.HostRef)
	case lifecycle.OutcomeNone:
		return r.write(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverStayed, "%s", x.Status.Migration.Message), s.said())
	}
	if l.reason == runtimev1alpha1.ExecutionHostLost {
		next, wait, err := r.lose(ctx, s, l.host)
		if err != nil || wait == nil {
			return next, err
		}
		poll := next.after
		if next, err = r.write(ctx, s, s.kept(), wait); next == waits {
			next.after = poll
		}
		return next, err
	}
	if x != nil && terminated(x) && !told(x, h.AttemptID) {
		// The machine had ended before its host heard of the order, so the guest never left.
		return r.write(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverStayed, "the guest had ended before its host was told to send it"), s.said())
	}
	if x == nil || terminated(x) {
		// Whoever took it away, its host ends the machine, and nobody can say any more
		// where the guest is.
		return r.release(ctx, s, runtimev1alpha1.ExecutionTerminated, s.record().HostRef)
	}
	m := s.asg.Spec.Migration
	withdrawn := m == nil || m.AttemptID != h.AttemptID || m.Withdrawn
	if next, err := r.tell(ctx, x, h.Endpoint, h.AttemptID, withdrawn); err != nil || next != waits {
		return next, err
	}
	if next, err := r.project(ctx, s, x, s.asg.Spec.Power); err != nil || next != waits {
		return next, err
	}
	return r.write(ctx, s, s.kept(), s.said())
}

// told: x's host may know of the live migration attempt.
func told(x *runtimev1alpha1.MachineInstance, attempt string) bool {
	return x.Spec.Migration != nil && x.Spec.Migration.AttemptID == attempt
}

// gone says what a Machine that left the cell, or was given back, waits for, once nothing
// of it is left here: the end of its assignment.
func (r *Reconciler) gone(ctx context.Context, s *state) (outcome, error) {
	if s.gaveBack() {
		return r.write(ctx, s, s.kept(), waiting(runtimev1alpha1.ReasonReleasing,
			"no healthy host of the cell has room for the Machine: the cell gave it back with epoch %d, and central looks for a place", s.record().Epoch))
	}
	return r.write(ctx, s, s.kept(), waiting(runtimev1alpha1.ReasonReleasing, "the Machine left the cell with epoch %d (%s)", s.record().Epoch, s.record().Handover.Message))
}

// receive takes in the guest of another cell: the execution of the range's first epoch
// is the target. Once its host has the whole guest, the grant of the first disk may
// become Active. Its provider then asks the backend to promote it, until the other cell
// has let go, and with the answer the Machine is this cell's.
//
// Without a guest the cell says so, and leaves it to central. A promotion that was asked
// for before may still arrive, so the backend's answer counts all the same.
func (r *Reconciler) receive(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	list, h := entries(s.record()), s.record().Handover
	first := s.decisive(list)
	if first == nil {
		return waits, fmt.Errorf("nothing says whose the Machine is: the assignment has no first disk, or the copy of its grant is missing")
	}
	g := s.grantOf(*first)
	if g != nil && g.promoted >= g.epoch {
		ctrl.LoggerFrom(ctx).Info("took over from another cell", "epoch", s.record().Epoch, "by", first.String())
		return r.write(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverTookOver, ""), nil)
	}
	if h.State == runtimev1alpha1.HandoverNoGuest {
		return waits, nil
	}
	why, err := r.noGuest(ctx, s, x, g)
	if err != nil {
		return waits, err
	}
	if why != "" {
		ctrl.LoggerFrom(ctx).Info("no guest to take over", "epoch", s.record().Epoch, "why", why)
		return r.write(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverNoGuest, "%s", why), nil)
	}
	if x == nil {
		return r.createExecution(ctx, s)
	}
	for _, do := range []func(context.Context, *state, *runtimev1alpha1.MachineInstance) (outcome, error){r.createGrants, r.bind} {
		if next, err := do(ctx, s, x); err != nil || next != waits {
			return next, err
		}
	}
	if arrived(x) {
		if next, err := r.activateGrant(ctx, g); err != nil || next != waits {
			return next, err
		}
	}
	e := s.kept()
	if x.Spec.HostRef != nil {
		e.HostRef = x.Spec.HostRef.DeepCopy()
	}
	if endpoint := lifecycle.Endpoint(x); h.Endpoint == "" && endpoint != "" {
		e.Handover.Endpoint = endpoint
	}
	return r.write(ctx, s, e, nil)
}

// arrived: x's host has the whole guest, which stands still until it is promoted.
func arrived(x *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
	return receives(x) && c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonGuestReceived
}

// noGuest is why no guest can go on in x any more, "" if one may: its host or its machine
// is gone, or the backend never promotes g, the grant of the first disk.
func (r *Reconciler) noGuest(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance, g *grant) (string, error) {
	if x == nil {
		if ref := s.record().HostRef; ref != nil {
			return "the target on host " + ref.Name + " is gone", nil
		}
		return "", nil
	}
	lost, err := r.hostLost(ctx, x.Spec.HostRef)
	switch why := lifecycle.TargetRefusal(x); {
	case err != nil:
		return "", err
	case lost:
		return fmt.Sprintf("the target's host %s is lost", x.Spec.HostRef.Name), nil
	case !x.DeletionTimestamp.IsZero():
		return "the target is being deleted", nil
	case why != "":
		return why, nil
	case x.Status.State == runtimev1alpha1.InstanceStateTerminated:
		return "the target's machine has ended", nil
	case g == nil:
		return "", nil
	}
	if c := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionReady); c != nil && c.Status == metav1.ConditionFalse &&
		(c.Reason == runtimev1alpha1.ReasonDelegationEnded || slices.Contains(useless, c.Reason)) {
		return g.what() + " never becomes the target's: " + c.Message, nil
	}
	return "", nil
}

// letGoLast orders the release of what the other cell waits for: the first disk goes
// once nothing else is left, so when that cell has it, all others are free.
func (s *state) letGoLast(left []*grant) []*grant {
	if !s.left() || len(left) < 2 {
		return left
	}
	first := s.rename(s.firstDisk())
	return slices.DeleteFunc(slices.Clone(left), func(g *grant) bool { return g.GetName() == first })
}

// settled ends the cell's part in a live migration because the assignment ends: it runs
// the Machine no more, or never will.
func (r *Reconciler) settled(ctx context.Context, s *state) (outcome, error) {
	switch s.hands() {
	case runtimev1alpha1.HandoverSending:
		return r.write(ctx, s, ended(s.kept(), "the assignment ends"), nil)
	case runtimev1alpha1.HandoverReceiving:
		return r.write(ctx, s, handing(s.kept(), runtimev1alpha1.HandoverNoGuest, "the assignment ends"), nil)
	}
	return waits, nil
}

// source is the grant in the other cell that base takes over from, "" if the Machine is
// this cell's.
func (s *state) source(base *grant) types.UID {
	if !s.expects() || base.from == nil {
		return ""
	}
	return base.from.GrantUID
}
