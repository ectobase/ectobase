// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// start records the first execution: the epoch after the assignment's, once
// central recorded every delegation as accepted (Active) and every grant of
// the assignment is Ready here. The finalizer goes on first: a copy that came
// back without its record would start the range again.
func (r *Reconciler) start(ctx context.Context, s *state) (outcome, error) {
	if s.phase() != runtimev1alpha1.DelegationPhaseActive {
		return waits, nil
	}
	if !controllerutil.ContainsFinalizer(s.asg, runtimev1alpha1.FinalizerDelegation) {
		asg := s.asg.DeepCopy()
		controllerutil.AddFinalizer(asg, runtimev1alpha1.FinalizerDelegation)
		return done(r.Update(ctx, asg), "holding the assignment")
	}
	first, missing := s.first()
	if missing != "" {
		ctrl.LoggerFrom(ctx).V(1).Info("the first execution waits for a grant of the assignment", "grant", missing)
		return waits, nil
	}
	return r.write(ctx, s, &runtimev1alpha1.InstanceExecution{Epoch: s.asg.Spec.Epoch + 1, Subjects: recordOf(first)}, nil)
}

// run keeps the current execution going as the assignment wants it, or freezes
// its epoch if it is lost or was moved away: from then on nothing is made or
// bound for it.
func (r *Reconciler) run(ctx context.Context, s *state) (outcome, error) {
	x := s.current()
	reason, host, err := r.lost(ctx, s, x)
	if err != nil {
		return waits, err
	}
	var why *metav1.Condition
	// The last epoch of the range has none after it: only central can move
	// the Machine then (LocalEpochsAvailable says so).
	if reason != "" && !s.lastEpoch() {
		if why, err = r.brake(ctx, s, reason); err != nil {
			return waits, err
		}
		if why == nil {
			return r.freeze(ctx, s, reason, host)
		}
	}
	if x == nil {
		return r.createExecution(ctx, s)
	}
	power, after := s.asg.Spec.Power, time.Duration(0)
	if reason == "" {
		m, err := r.drain(ctx, s, x)
		switch {
		case err != nil:
			return waits, err
		case m.leave:
			return r.freeze(ctx, s, runtimev1alpha1.FenceReasonMigration, x.Spec.HostRef)
		case m.off:
			power = runtimev1alpha1.PowerOff
		}
		why, after = m.why, m.after
	}
	if x.DeletionTimestamp.IsZero() {
		if next, err := r.createGrants(ctx, s, x); err != nil || next != waits {
			return next, err
		}
		if next, err := r.bind(ctx, s, x); err != nil || next != waits {
			return next, err
		}
		if next, err := r.project(ctx, s, x, power); err != nil || next != waits {
			return next, err
		}
	}
	e := s.record().DeepCopy()
	e.Subjects = recordOf(s.follow())
	if x.Spec.HostRef != nil {
		e.HostRef = x.Spec.HostRef.DeepCopy()
	}
	next, err := r.write(ctx, s, e, why)
	if next == waits {
		next.after = after
	}
	return next, err
}

// lost says why the current epoch has to be left, "" if it has not, and the
// host its Fence is made for. x is its execution, nil if that is gone.
//
// A lost host comes first: only then are its addresses cut off too.
func (r *Reconciler) lost(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (runtimev1alpha1.FenceReason, *runtimev1alpha1.HostReference, error) {
	host := s.record().HostRef
	if x != nil {
		host = x.Spec.HostRef
	}
	gone, err := r.hostLost(ctx, host)
	switch {
	case err != nil:
		return "", nil, err
	case gone:
		return runtimev1alpha1.FenceReasonHostLost, host, nil
	case x == nil:
		return "", nil, nil // created again first; its grants then say BindingChanged
	case meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested):
		if reason := requestedReason(x); reason != runtimev1alpha1.FenceReasonHostLost || host != nil {
			return reason, host, nil
		}
	}
	for _, e := range entries(s.record()) {
		if g := s.grantOf(e); g != nil && s.wanted(e) && unusable(g, x) {
			return runtimev1alpha1.FenceReasonBindingChanged, host, nil
		}
	}
	return "", nil, nil
}

// requestedReason is the Fence reason x's RecoveryRequested asks for: the cell
// fences every epoch it leaves, also one whose host is alive.
func requestedReason(x *runtimev1alpha1.MachineInstance) runtimev1alpha1.FenceReason {
	switch why := lifecycle.RequestedReason(x); why {
	case lifecycle.EndingMemoryDropped:
		return runtimev1alpha1.FenceReasonTerminated
	default:
		return runtimev1alpha1.FenceReason(why)
	}
}

// decide is what the class's recovery policy says of an epoch that is lost, for
// whatever reason.
func decide(s *state) lifecycle.Action {
	return lifecycle.Decide(lifecycle.PolicyOf(s.asg), lifecycle.EndingHostLost)
}

// useless are the reasons of a grant's Ready=False or Authorized=False after
// which it never becomes usable at its epoch: its backend has another holder,
// another binding, or a later epoch on record (M5 contracts, 8). A provider
// says of a volume's binding on Authorized, and of all else on Ready. Behind it
// is an execution that was created again, or a cell that was restored from a
// backup and forgot what it had started.
var useless = []string{runtimev1alpha1.ReasonConflict, runtimev1alpha1.ReasonBindingConflict, runtimev1alpha1.ReasonBindingRevisionConflict,
	runtimev1alpha1.ReasonStaleBindingRevision, runtimev1alpha1.ReasonSuperseded}

// unusable: x never gets to use its grant g.
func unusable(g *grant, x *runtimev1alpha1.MachineInstance) bool {
	return g.owner != x.UID || g.deleting() || slices.ContainsFunc(g.conditions, func(c metav1.Condition) bool {
		return (c.Type == runtimev1alpha1.ConditionReady || c.Type == runtimev1alpha1.ConditionAuthorized) &&
			c.Status == metav1.ConditionFalse && slices.Contains(useless, c.Reason)
	})
}

// hostLost: the host ref names is Lost, or that incarnation is gone.
func (r *Reconciler) hostLost(ctx context.Context, ref *runtimev1alpha1.HostReference) (bool, error) {
	if ref == nil {
		return false, nil
	}
	h, err := r.host(ctx, ref)
	return err == nil && (h == nil || hosteligibility.Lost(h)), err
}

// host reads the Host incarnation ref names, nil if it is gone.
func (r *Reconciler) host(ctx context.Context, ref *runtimev1alpha1.HostReference) (*runtimev1alpha1.Host, error) {
	h := &runtimev1alpha1.Host{}
	switch err := r.APIReader.Get(ctx, client.ObjectKey{Name: ref.Name}, h); {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("reading the host %s: %w", ref.Name, err)
	case h.UID != ref.UID:
		return nil, nil
	}
	return h, nil
}

// brake says why the cell does not leave a lost epoch now, nil if it does:
// the class leaves it to an operator, or too many hosts are Lost. A cell in
// which most hosts vanish at once has more likely lost its own network, and
// what still runs there would be cut off for nothing. It lets go by itself
// when hosts come back, or when an operator deletes those that do not.
func (r *Reconciler) brake(ctx context.Context, s *state, reason runtimev1alpha1.FenceReason) (*metav1.Condition, error) {
	if decide(s) == lifecycle.AwaitOperator {
		return waiting(runtimev1alpha1.ReasonAwaitingOperator, "epoch %d is lost (%s), and the class's recovery policy is Manual", s.record().Epoch, reason), nil
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := r.APIReader.List(ctx, hosts); err != nil {
		return nil, fmt.Errorf("listing the hosts: %w", err)
	}
	lost := 0
	for i := range hosts.Items {
		if hosteligibility.Lost(&hosts.Items[i]) {
			lost++
		}
	}
	if massLoss(lost, len(hosts.Items)) {
		return waiting(runtimev1alpha1.ReasonHostsLost, "epoch %d is lost (%s), and so are %d of the cell's %d hosts: no recovery starts while that is more than half",
			s.record().Epoch, reason, lost, len(hosts.Items)), nil
	}
	return nil, nil
}

// massLoss: more than one host is Lost, and more than half of all.
func massLoss(lost, hosts int) bool { return lost > 1 && 2*lost > hosts }

func waiting(reason, format string, args ...any) *metav1.Condition {
	return &metav1.Condition{Type: runtimev1alpha1.ConditionLocalRecovery, Status: metav1.ConditionFalse, Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// freeze ends the epoch: its Fence is made of the record as it stands now.
// There is no way back, also if the host returns.
func (r *Reconciler) freeze(ctx context.Context, s *state, reason runtimev1alpha1.FenceReason, host *runtimev1alpha1.HostReference) (outcome, error) {
	e := s.record().DeepCopy()
	e.FenceReason, e.HostRef = reason, host.DeepCopy()
	ctrl.LoggerFrom(ctx).Info("leaving an epoch", "epoch", e.Epoch, "reason", reason)
	return r.write(ctx, s, e, s.said())
}

// write updates the record to e, with what is to be said of the range and why
// a recovery waits (nil: nothing), on the version that was read. A write
// decided on an older one is refused, a deposed leader's too.
func (r *Reconciler) write(ctx context.Context, s *state, e *runtimev1alpha1.InstanceExecution, why *metav1.Condition) (outcome, error) {
	asg := s.asg.DeepCopy()
	asg.Status.Execution = e
	meta.SetStatusCondition(&asg.Status.Conditions, epochsAvailable(s.asg.Spec.Epoch, e.Epoch))
	if why != nil && !s.ending() {
		meta.SetStatusCondition(&asg.Status.Conditions, *why)
	} else {
		meta.RemoveStatusCondition(&asg.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	}
	if apiequality.Semantic.DeepEqual(asg.Status, s.asg.Status) {
		return waits, nil
	}
	if was := s.said(); why != nil && (was == nil || was.Reason != why.Reason) {
		ctrl.LoggerFrom(ctx).Info("a recovery waits", "reason", why.Reason, "message", why.Message)
	}
	return done(r.Status().Update(ctx, asg), "writing the record")
}

// said is why a recovery waits, as it was last written; nil: nothing.
func (s *state) said() *metav1.Condition {
	return meta.FindStatusCondition(s.asg.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
}

// epochsAvailable is what is left at epoch of the range that starts after
// base.
func epochsAvailable(base, epoch int64) metav1.Condition {
	k := epoch - base
	c := metav1.Condition{Type: runtimev1alpha1.ConditionLocalEpochsAvailable, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLocalEpochsAvailable}
	switch {
	case k >= runtimev1alpha1.DelegatedEpochs:
		c.Status, c.Reason = metav1.ConditionFalse, runtimev1alpha1.ReasonLocalEpochsUsedUp
		c.Message = "the last epoch of the range runs: the cell no longer moves the Machine, central has to"
	case k >= runtimev1alpha1.DelegatedEpochsLow:
		c.Reason = runtimev1alpha1.ReasonLocalEpochsLow
		c.Message = fmt.Sprintf("%d or more of the range's %d epochs are used: a move by central gives the Machine a new range", runtimev1alpha1.DelegatedEpochsLow, runtimev1alpha1.DelegatedEpochs)
	}
	return c
}

func (r *Reconciler) createExecution(ctx context.Context, s *state) (outcome, error) {
	x, err := s.execution()
	if err != nil {
		return waits, err
	}
	return done(r.Create(ctx, x), "creating the execution "+x.Name)
}

// createGrants creates the grant of every recorded subject that has none. The
// entry came first, so whatever its backend may have got is on record. One of
// a subject that is no longer wanted is created too, to be released: a create
// of it may still be under way (M5 contracts, 2.5).
func (r *Reconciler) createGrants(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	next := waits
	var errs []error
	for _, e := range entries(s.record()) {
		if s.grantOf(e) != nil {
			continue
		}
		base := s.baseOf(e)
		if base == nil {
			errs = append(errs, fmt.Errorf("the recorded %s has no grant, and the copy of the assignment's is missing", e.subject))
			continue
		}
		g := s.grantFor(e, base, x)
		n, err := done(r.Create(ctx, g), "creating the grant "+g.GetName())
		errs = append(errs, err)
		if n != waits {
			next = n
		}
	}
	return next, errors.Join(errs...)
}

// bind shows each grant the host its execution is bound to: the provider
// authorizes that one and no other. An authorization of another binding goes
// in the same write, which is refused if the grant changed since it was read. A
// volume's is recorded once the host holds the grant (see bindable), and the
// authorization of a host that let go of it goes before the next one holds it.
func (r *Reconciler) bind(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	next := waits
	var errs []error
	for _, e := range entries(s.record()) {
		g := s.grantOf(e)
		if g == nil || g.deleting() || g.owner != x.UID {
			continue
		}
		obj := g.DeepCopyObject().(client.Object)
		changed := false
		switch o := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			if b := broker.NextHostBinding(o.Status.HostBinding, x, x.Spec.HostRef); b != nil {
				o.Status.HostBinding, changed = b, true
			}
		case *runtimev1alpha1.VolumeAttachment:
			a := o.Status.Authorization
			if !bindable(o, x) {
				// The hold brings the next pass. No host gets the grant while
				// it carries what another one was given.
				if a != nil && x.Spec.HostRef != nil && a.HostRef != *x.Spec.HostRef && !binding.HeldFor(o, a.HostRef) {
					o.Status.Authorization, changed = nil, true
				}
				break
			}
			if b := broker.NextHostBinding(o.Status.HostBinding, x, x.Spec.HostRef); b != nil {
				o.Status.HostBinding, changed = b, true
				if a != nil && (a.BindingRevision != b.Revision || a.HostRef != b.HostRef) {
					o.Status.Authorization = nil
				}
			}
		}
		if !changed {
			continue
		}
		n, err := done(r.Status().Update(ctx, obj), "recording the binding of "+g.GetName())
		errs = append(errs, err)
		if n != waits {
			next = n
		}
	}
	return next, errors.Join(errs...)
}

// bindable reports whether the volume grant g may show the host x is bound to:
// that host holds g, and x is still bound there, held and not leaving. x was read
// after g (see read), so its host sees g when it releases x, and lets go of it. A
// host that holds nothing would never say so, and the backend would wait for its
// word (M5 contracts, 13.13.4). It is the broker's volumeBinding for the cell.
func bindable(g *runtimev1alpha1.VolumeAttachment, x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.HostRef != nil && binding.HeldFor(g, *x.Spec.HostRef) &&
		binding.Holds(x) && binding.Of(x, true).State() == binding.Bound
}

// recover takes a frozen epoch to its end: its Fence, Complete once every
// enforcer cut the epoch off, and then the next epoch.
func (r *Reconciler) recover(ctx context.Context, s *state) (outcome, error) {
	next, f, why, err := r.cutOff(ctx, s)
	if err != nil || next != waits {
		return next, err
	}
	if f == nil {
		return r.write(ctx, s, s.record().DeepCopy(), why)
	}
	return r.advance(ctx, s, f)
}

// cutOff makes the Fence of the frozen epoch and completes it. f is the
// Complete Fence; until there is one, why says what it waits for. No trigger
// is needed any more: the record says that the epoch is over.
func (r *Reconciler) cutOff(ctx context.Context, s *state) (next outcome, f *runtimev1alpha1.Fence, why *metav1.Condition, err error) {
	f = s.fence()
	if f == nil {
		addresses, err := r.addresses(ctx, s.record())
		if err != nil {
			return waits, nil, nil, err
		}
		f = s.fenceFor(addresses)
		next, err = done(r.Create(ctx, f), "creating the fence "+f.Name)
		return next, nil, nil, err
	}
	if lifecycle.Complete(f) {
		return waits, f, nil, nil
	}
	missing, failed := lifecycle.Unenforced(f)
	for _, e := range failed {
		missing = append(missing, fmt.Sprintf("%s (failed: %s)", e.Name, e.Message))
	}
	if len(missing) > 0 {
		return waits, nil, waiting(runtimev1alpha1.ReasonWaitingForFence, "epoch %d (%s) is not cut off yet by %s%s",
			f.Spec.Epoch, f.Spec.Reason, strings.Join(missing, ", "), lifecycle.WaitsForExclusion(f)), nil
	}
	f = f.DeepCopy()
	meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonEnforced, Message: "every enforcer enforced the fence", ObservedGeneration: f.Generation})
	next, err = done(r.Status().Update(ctx, f), "completing the fence "+f.Name)
	return next, nil, nil, err
}

// addresses are those the Fence of the frozen e cuts off beside its subjects:
// what hosteligibility.FenceAddresses leaves of the lost host's. The cell
// admits the Fence with exactly these, by the same function. If a report came
// between the two, the create is refused and tried again.
func (r *Reconciler) addresses(ctx context.Context, e *runtimev1alpha1.InstanceExecution) ([]string, error) {
	if e.FenceReason != runtimev1alpha1.FenceReasonHostLost || e.HostRef == nil {
		return nil, nil
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := r.APIReader.List(ctx, hosts); err != nil {
		return nil, fmt.Errorf("listing the hosts: %w", err)
	}
	return hosteligibility.FenceAddresses(*e.HostRef, hosts.Items), nil
}

// advance raises the epoch by one, now that the Complete Fence f cut the
// current one off. The class's recovery policy is for losses: a drain is an
// operator's wish already.
func (r *Reconciler) advance(ctx context.Context, s *state, f *runtimev1alpha1.Fence) (outcome, error) {
	stay := func(why *metav1.Condition) (outcome, error) { return r.write(ctx, s, s.record().DeepCopy(), why) }
	if f.Spec.Reason != runtimev1alpha1.FenceReasonMigration &&
		decide(s) != lifecycle.FenceThenAdvance {
		return stay(waiting(runtimev1alpha1.ReasonAwaitingOperator, "epoch %d (%s) is cut off, and the class's recovery policy leaves the next one to an operator", f.Spec.Epoch, f.Spec.Reason))
	}
	if s.phase() != runtimev1alpha1.DelegationPhaseActive {
		return waits, nil
	}
	next, missing := s.next()
	if missing != "" {
		return stay(waiting(runtimev1alpha1.ReasonWaitingForGrants, "epoch %d is cut off, and the next one waits for the grant %s", f.Spec.Epoch, missing))
	}
	if wait := r.tooSoon(s, f); wait > 0 {
		return outcome{after: wait}, nil
	}
	return r.write(ctx, s, &runtimev1alpha1.InstanceExecution{Epoch: s.record().Epoch + 1, Subjects: recordOf(next)}, s.said())
}

// tooSoon is how long a Machine whose epochs keep getting lost waits before
// the next one, as an undelegated one does. The Fence before f says how fast
// that goes (clear keeps it).
func (r *Reconciler) tooSoon(s *state, f *runtimev1alpha1.Fence) time.Duration {
	previous := s.fenceOf(f.Spec.Epoch - 1)
	if previous == nil {
		return 0
	}
	started := f.CreationTimestamp.Time
	if x := s.current(); x != nil {
		started = x.CreationTimestamp.Time
	}
	floor, ceiling := r.backoff()
	return time.Until(lifecycle.NextAdvance(started, f.CreationTimestamp.Time, previous.CreationTimestamp.Time, floor, ceiling))
}

// end takes the Machine down and releases what the backends hold for the
// cell, entry by entry. The epoch is never raised any more. The copy goes
// last, as it has the record.
func (r *Reconciler) end(ctx context.Context, s *state) (outcome, error) {
	x, list := s.current(), entries(s.record())
	if s.said() != nil && s.record() != nil {
		return r.write(ctx, s, s.record().DeepCopy(), nil)
	}
	var err error
	if len(list) > 0 && !s.frozen() {
		var next outcome
		if next, err = r.release(ctx, s, x); next != waits {
			return next, err
		}
	}
	// Whatever else goes wrong, the VM stops.
	if x != nil && x.DeletionTimestamp.IsZero() {
		next, deleteErr := done(r.delete(ctx, x), "deleting the execution "+x.Name)
		return next, errors.Join(err, deleteErr)
	}
	if err != nil {
		return waits, err
	}
	// The Fence of a frozen epoch is made in any case. Only an entry without
	// a grant needs it Complete: the others go when their grant is released,
	// so that no enforcer that is away holds up the end.
	var cut *runtimev1alpha1.Fence
	if len(list) > 0 && s.frozen() {
		next, f, _, cutErr := r.cutOff(ctx, s)
		if next != waits {
			return next, cutErr
		}
		cut, err = f, cutErr
	}
	// An entry goes once the backend holds nothing of it: its provider
	// released the grant, or the Complete Fence names it and there is no
	// grant, which nobody can create for a frozen epoch.
	left := slices.DeleteFunc(slices.Clone(list), func(e entry) bool {
		if g := s.grantOf(e); g != nil {
			return g.released()
		}
		return cut != nil && fences(cut, e)
	})
	if len(left) < len(list) {
		e := s.record().DeepCopy()
		e.Subjects = recordOf(left)
		return r.write(ctx, s, e, nil)
	}
	for _, e := range left {
		if g := s.grantOf(e); g != nil && !g.deleting() && s.unused(g) {
			return done(r.delete(ctx, g.Object), "deleting the grant "+g.GetName())
		}
	}
	if len(left)+len(s.executions)+len(s.grants)+len(s.fences) > 0 || !controllerutil.ContainsFinalizer(s.asg, runtimev1alpha1.FinalizerDelegation) {
		return waits, err
	}
	return r.drop(ctx, s.asg.DeepCopy(), runtimev1alpha1.FinalizerDelegation)
}

// release gets an epoch that is ending, and not frozen, to where its grants
// can be released: a lost host confirms nothing, so the epoch is cut off as in
// a recovery; and a recorded subject without a grant gets one, whose release
// ends at the backend what a create under way may still begin.
func (r *Reconciler) release(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	host := s.record().HostRef
	if x != nil {
		host = x.Spec.HostRef
	}
	gone, err := r.hostLost(ctx, host)
	if err != nil {
		return waits, err
	}
	if gone && !s.lastEpoch() {
		return r.freeze(ctx, s, runtimev1alpha1.FenceReasonHostLost, host)
	}
	for _, e := range entries(s.record()) {
		if s.grantOf(e) != nil {
			continue
		}
		switch {
		case s.baseOf(e) == nil && !s.lastEpoch():
			// The grant cannot be made any more, so a Fence ends it.
			return r.freeze(ctx, s, runtimev1alpha1.FenceReasonBindingChanged, host)
		case x == nil:
			// Only to own the grant. No host takes it: its assignment ends.
			return r.createExecution(ctx, s)
		}
		return r.createGrants(ctx, s, x)
	}
	return waits, nil
}

// clear lets go of what is not of the recorded epoch: the executions before
// it, grants without an entry, Fences that did their work, and all that a
// deposed leader created too late, for whatever assignment.
func (r *Reconciler) clear(ctx context.Context, s *state) (bool, error) {
	cleared := false
	var errs []error
	did := func(next outcome, err error) {
		cleared = cleared || next.wrote
		errs = append(errs, err)
	}
	for _, x := range s.executions {
		if !s.isCurrent(x) && x.DeletionTimestamp.IsZero() {
			did(done(r.delete(ctx, x), "deleting the execution "+x.Name))
		}
	}
	for _, g := range s.grants {
		switch {
		case s.recorded(g):
		case !g.deleting():
			if s.unused(g) {
				did(done(r.delete(ctx, g.Object), "deleting the grant "+g.GetName()))
			}
		case g.released() && g.has(runtimev1alpha1.FinalizerDelegation):
			did(r.drop(ctx, g.Object, runtimev1alpha1.FinalizerDelegation))
		}
	}
	for _, f := range s.fences {
		if !s.over(f) {
			continue
		}
		switch {
		case controllerutil.ContainsFinalizer(f, lifecycle.FinalizerRelease):
			did(r.drop(ctx, f.DeepCopy(), lifecycle.FinalizerRelease))
		case f.DeletionTimestamp.IsZero() && !s.last(f):
			did(done(r.delete(ctx, f), "deleting the fence "+f.Name))
		}
	}
	return cleared, errors.Join(errs...)
}

// over: nothing needs f any more. The grants it covers are gone, and the next
// execution exists or the assignment has nothing left. A provider then lifts
// what it cut off by address; the epochs stay cut off.
func (s *state) over(f *runtimev1alpha1.Fence) bool {
	for _, g := range s.grants {
		if g.ref.UID == f.Spec.AssignmentRef.UID && g.GetLabels()[runtimev1alpha1.LabelEpoch] == f.Labels[runtimev1alpha1.LabelEpoch] {
			return false
		}
	}
	switch {
	case !s.mine(f.Spec.AssignmentRef.UID):
		return true
	case s.ending():
		return len(entries(s.record())) == 0
	case !lifecycle.Complete(f):
		return false
	}
	return f.Spec.Epoch < s.record().Epoch && s.current() != nil
}

// last: f is the latest Fence of a Machine that goes on. It stays, let go, so
// that the next recovery sees how long ago this one was (tooSoon).
func (s *state) last(f *runtimev1alpha1.Fence) bool {
	return s.mine(f.Spec.AssignmentRef.UID) && !s.ending() &&
		!slices.ContainsFunc(s.fences, func(o *runtimev1alpha1.Fence) bool {
			return s.mine(o.Spec.AssignmentRef.UID) && o.Spec.Epoch > f.Spec.Epoch && s.over(o)
		})
}

// delete deletes obj, this one and no later one of the name.
func (r *Reconciler) delete(ctx context.Context, obj client.Object) error {
	uid := obj.GetUID()
	return r.Delete(ctx, obj, client.Preconditions{UID: &uid})
}

// drop removes finalizer from obj, if obj is still as it was read.
func (r *Reconciler) drop(ctx context.Context, obj client.Object, finalizer string) (outcome, error) {
	err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, obj, finalizer, applyutil.IfUnchanged())
	if errors.Is(err, applyutil.ErrChanged) {
		return outcome{after: again}, nil
	}
	return done(err, "letting go of "+obj.GetName())
}
