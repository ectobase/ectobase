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
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/controllers/instance"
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
	e := &runtimev1alpha1.InstanceExecution{Epoch: s.asg.Spec.Epoch + 1, Subjects: recordOf(first)}
	if m := s.asg.Spec.Migration; s.asg.Spec.Delegation.From != nil && m != nil {
		e.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: m.ReceiveAttemptID, State: runtimev1alpha1.HandoverReceiving}
	}
	return r.write(ctx, s, e, nil)
}

// run keeps the current execution going as the assignment wants it, or ends its
// epoch if it is lost, over or was moved away: from then on nothing is made or
// bound for it.
func (r *Reconciler) run(ctx context.Context, s *state) (outcome, error) {
	x := s.current()
	if s.expects() {
		return r.receive(ctx, s, x)
	}
	l, err := r.why(ctx, s, x)
	if err != nil {
		return waits, err
	}
	if s.hands() == runtimev1alpha1.HandoverSending {
		return r.send(ctx, s, x, l)
	}
	if next, err := r.ordered(ctx, s, x, l); err != nil || next != waits {
		return next, err
	}
	var kept *metav1.Condition // why the cell keeps a Machine that it has no room for
	if noRoom(x) && s.phase() == runtimev1alpha1.DelegationPhaseActive {
		cfg, err := cellconfig.NewReader(r.APIReader).Get(ctx)
		if err != nil {
			return waits, err
		}
		if cfg.Restore != nil {
			// The word is the backup's, or older than the restore. The scheduler
			// replaces it, and says no such word before the restore is over.
			return outcome{after: cellconfig.Retry}, nil
		}
		connected, err := r.Connected(ctx)
		if err != nil {
			return waits, err
		}
		if connected {
			return r.giveBack(ctx, s, x)
		}
		kept = keeps(x)
	}
	if next, err := r.arrive(ctx, s, x); err != nil || next != waits {
		return next, err
	}
	var why *metav1.Condition
	var after time.Duration
	// The last epoch of the range has none after it: only central can move
	// the Machine then (LocalEpochsAvailable says so).
	if l.reason != "" && !s.lastEpoch() {
		next, wait, err := r.leave(ctx, s, l)
		if err != nil || wait == nil {
			return next, err
		}
		why, after = wait, next.after
		if s.record().Migration != nil && x != nil {
			m, err := r.live(ctx, s, x, lifecycle.Ending(l.reason))
			if err != nil || m.next != waits {
				return m.next, err
			}
		} else if t := s.target(); t != nil && t.Spec.Reservation != nil { // it does not go there while that waits
			if m, err := r.giveUp(ctx, t); err != nil || m.next != waits {
				return m.next, err
			}
		}
	}
	if x == nil {
		return r.createExecution(ctx, s)
	}
	if x.Spec.Reservation != nil && x.DeletionTimestamp.IsZero() {
		return r.project(ctx, s, x, s.asg.Spec.Power) // its epoch is reached
	}
	power := s.asg.Spec.Power
	if l.reason == "" {
		m, err := r.drain(ctx, s, x)
		switch {
		case err != nil:
			return waits, err
		case m.next != waits:
			return m.next, nil
		case m.leave:
			return r.release(ctx, s, runtimev1alpha1.ExecutionMigration, x.Spec.HostRef)
		case m.off:
			power = runtimev1alpha1.PowerOff
		}
		why, after = m.why, m.after
	}
	if why == nil {
		why = kept
	}
	if power != runtimev1alpha1.PowerOff && instance.StaysOff(x) {
		power = runtimev1alpha1.PowerOff
	}
	if why == nil {
		why = s.refused()
	}
	var errs []error
	if x.DeletionTimestamp.IsZero() {
		// Its power first, and none waits for the other: a power off waits for
		// no grant, whatever state that is in.
		for _, do := range []func() (outcome, error){
			func() (outcome, error) { return r.project(ctx, s, x, power) },
			func() (outcome, error) { return r.activate(ctx, s, x) },
			func() (outcome, error) { return r.createGrants(ctx, s, x) },
			func() (outcome, error) { return r.bind(ctx, s, x) },
		} {
			next, err := do()
			errs = append(errs, err)
			if next != waits {
				return next, errors.Join(errs...)
			}
		}
	}
	e := s.kept()
	e.Subjects = recordOf(s.follow())
	if x.Spec.HostRef != nil {
		e.HostRef = x.Spec.HostRef.DeepCopy()
	}
	next, err := r.write(ctx, s, e, why)
	if next == waits {
		next.after = after
	}
	return next, errors.Join(append(errs, err)...)
}

// useless are the reasons of a grant's Ready=False or Authorized=False after
// which it never becomes usable at its epoch: its backend has another binding,
// or a later epoch on record (M5 contracts, 8 and note 20). The epoch is then
// released and the next one taken, never fenced. A provider says of a volume's
// binding on Authorized, and of all else on Ready. Behind it is an execution that
// was created again, or a cell that was restored from a backup and forgot what it
// had started. Another holder at an earlier epoch (InUse) is none of them: see
// refused.
var useless = []string{runtimev1alpha1.ReasonConflict, runtimev1alpha1.ReasonBindingConflict, runtimev1alpha1.ReasonBindingRevisionConflict,
	runtimev1alpha1.ReasonStaleBindingRevision, runtimev1alpha1.ReasonSuperseded}

// unusable: x never gets to use its grant g. One that goes since the
// assignment's went is none: that one comes again, and the entry follows it.
func (s *state) unusable(g *grant, e entry, x *runtimev1alpha1.MachineInstance) bool {
	if base := s.baseOf(e); g.deleting() && base != nil && !base.deleting() {
		return true
	}
	return g.owner != x.UID || slices.ContainsFunc(g.conditions, func(c metav1.Condition) bool {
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

// BrakeEnds is when the brake on mass loss (Brake) lets a recovery go on.
const BrakeEnds = "no recovery starts until at least half of the hosts work. If hosts do not come back, a cell admin can delete their Host objects"

// lose freezes the epoch of the lost host, and no other Machine's of that host. Whatever
// may keep the Machine there is asked first, as there is no way back: a network that
// cannot cut off that host has it wait for the host (uncut), and so does the brake, while
// too many hosts are lost (Brake). That protects what still runs on this host: nothing any
// more if its generation is over, as the host started again or is gone.
// wait says why it waits: the caller goes on without the epoch's end.
func (r *Reconciler) lose(ctx context.Context, s *state, host *runtimev1alpha1.HostReference) (next outcome, wait *metav1.Condition, err error) {
	switch uncut, err := r.uncut(ctx, s); {
	case err != nil:
		return waits, nil, err
	case len(uncut) > 0:
		// The host's return is an event. A provider that says something new is none.
		return outcome{after: brakePoll}, waiting(runtimev1alpha1.ReasonHostFencingUnavailable, "%s",
			lifecycle.AwaitingReturn(s.asg.Spec.Epoch, uncut, s.asg.Name)), nil
	}
	h, err := r.host(ctx, host)
	if err != nil {
		return waits, nil, err
	}
	if !hosteligibility.Over(h, *host) {
		held, err := r.Brake(ctx)
		if err != nil {
			return waits, nil, err
		}
		if held != "" {
			return outcome{after: brakePoll}, waiting(runtimev1alpha1.ReasonHostsLost, "epoch %d is lost with its host %s, and %s: %s. Or an operator can annotate the Machine in central with a new value of %s, which cuts it off there",
				s.record().Epoch, host.Name, held, BrakeEnds, computev1alpha1.AnnotationReschedule), nil
		}
	}
	next, err = r.freeze(ctx, s, runtimev1alpha1.FenceReasonHostLost, host, "its host "+host.Name+" is lost, and the guest was on its way")
	return next, nil, err
}

// uncut says which networks of the recorded epoch cannot cut off a lost host although
// their class requires it (lifecycle.Uncut): that epoch does not end for the loss of its
// host (see lifecycle's hostfencing.go). An interface with neither a grant nor the
// assignment's has nothing that excuses it.
func (r *Reconciler) uncut(ctx context.Context, s *state) ([]string, error) {
	var why []string
	var reports *runtimev1alpha1.HostProviderStatusList
	for _, e := range entries(s.record()) {
		if e.nic == "" {
			continue
		}
		g := s.grantOf(e)
		if g == nil {
			g = s.baseOf(e)
		}
		var uid types.UID
		if g != nil {
			na := g.Object.(*runtimev1alpha1.NetworkAttachment)
			if !na.Spec.RequiresHostFencing() {
				continue
			}
			if ref := na.Spec.PluginRef; ref != nil {
				uid = ref.UID
			}
		}
		if reports == nil {
			reports = &runtimev1alpha1.HostProviderStatusList{}
			if err := r.APIReader.List(ctx, reports); err != nil {
				return nil, fmt.Errorf("listing what the providers declare: %w", err)
			}
		}
		if provided, known := hosteligibility.Declares(runtimev1alpha1.ProviderNetworkPlugin, e.provider, uid, reports.Items); !provided {
			why = append(why, lifecycle.Uncut(e.nic, e.provider, known))
		}
	}
	return why, nil
}

// kept is a copy of the record, to go on with.
func (s *state) kept() *runtimev1alpha1.InstanceExecution { return s.record().DeepCopy() }

func waiting(reason, format string, args ...any) *metav1.Condition {
	return &metav1.Condition{Type: runtimev1alpha1.ConditionLocalRecovery, Status: metav1.ConditionFalse, Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// freeze ends the epoch of host for reason: its Fence is made of the record as it stands
// now. There is no way back, also if a lost host returns. guest is what is said of one that
// was on its way to another cell.
func (r *Reconciler) freeze(ctx context.Context, s *state, reason runtimev1alpha1.FenceReason, host *runtimev1alpha1.HostReference, guest string) (outcome, error) {
	e := s.record().DeepCopy()
	e.FenceReason, e.HostRef, e.Migration = reason, host.DeepCopy(), nil
	e = ended(e, guest)
	ctrl.LoggerFrom(ctx).Info("cutting an epoch off", "epoch", e.Epoch, "reason", e.FenceReason)
	if reason == runtimev1alpha1.FenceReasonReleaseUnsure {
		return r.writeWhy(ctx, s, e, s.lost(e)) // also if the assignment ends: central shows it
	}
	return r.write(ctx, s, e, s.said())
}

// write updates the record to e, with what is to be said of the range and why
// a recovery waits (nil: nothing), on the version that was read. A write
// decided on an older one is refused, a deposed leader's too.
func (r *Reconciler) write(ctx context.Context, s *state, e *runtimev1alpha1.InstanceExecution, why *metav1.Condition) (outcome, error) {
	if s.ending() {
		why = nil
	}
	return r.writeWhy(ctx, s, e, why)
}

// writeWhy is write, with the word of why also on an assignment that ends (see
// complete).
func (r *Reconciler) writeWhy(ctx context.Context, s *state, e *runtimev1alpha1.InstanceExecution, why *metav1.Condition) (outcome, error) {
	asg := s.asg.DeepCopy()
	asg.Status.Execution, asg.Status.Responsible = e, s.responsible(e)
	meta.SetStatusCondition(&asg.Status.Conditions, epochsAvailable(s.asg.Spec.Epoch, e.Used()))
	if why != nil {
		meta.SetStatusCondition(&asg.Status.Conditions, *why)
	} else if s.said() != nil || s.record() == nil || s.record().Epoch != e.Epoch { // else it stays (see lost)
		meta.RemoveStatusCondition(&asg.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	}
	if refused := s.unauthorized(e); refused != nil {
		meta.SetStatusCondition(&asg.Status.Conditions, *refused)
	} else {
		meta.RemoveStatusCondition(&asg.Status.Conditions, runtimev1alpha1.ConditionVolumesAuthorized)
	}
	if why != nil && why.Reason == runtimev1alpha1.ReasonNoPlaceInCell {
		// Central is asked for a place in another cell, for as long as that holds.
		meta.SetStatusCondition(&asg.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationRequested,
			Status: metav1.ConditionTrue, Reason: why.Reason, Message: why.Message})
	} else {
		meta.RemoveStatusCondition(&asg.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	}
	if apiequality.Semantic.DeepEqual(asg.Status, s.asg.Status) {
		return waits, nil
	}
	if was := s.said(); why != nil && why.Status == metav1.ConditionFalse && (was == nil || was.Reason != why.Reason) {
		ctrl.LoggerFrom(ctx).Info("a recovery waits", "reason", why.Reason, "message", why.Message)
	}
	return done(r.Status().Update(ctx, asg), "writing the record")
}

// unauthorized is VolumesAuthorized=False while a provider refuses the host of e's epoch a
// volume, else nil. The guest may run all the same: a refusal takes nothing from it.
func (s *state) unauthorized(e *runtimev1alpha1.InstanceExecution) *metav1.Condition {
	var vols []runtimev1alpha1.VolumeAttachment
	for _, en := range entries(e) {
		if g := s.grantOf(en); g != nil && en.volume != "" {
			vols = append(vols, *g.Object.(*runtimev1alpha1.VolumeAttachment))
		}
	}
	c := instance.VolumesAuthorized(vols, s.asg.Spec.Epoch)
	if c != nil {
		c.Type = runtimev1alpha1.ConditionVolumesAuthorized
	}
	return c
}

// said is why a recovery waits, as it was last written; nil: nothing.
func (s *state) said() *metav1.Condition {
	if c := meta.FindStatusCondition(s.asg.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c != nil && c.Status == metav1.ConditionFalse {
		return c
	}
	return nil
}

// lost is what the Machine may have lost with the epoch of e, which is over or about to be,
// nil for nothing that its user has to know: LocalRecovery=True, which central shows. It
// stays until the next epoch, or until something is waited for.
func (s *state) lost(e *runtimev1alpha1.InstanceExecution) *metav1.Condition {
	name := func(ref *runtimev1alpha1.HostReference) string {
		if ref == nil {
			return ""
		}
		return ref.Name
	}
	c := &metav1.Condition{Type: runtimev1alpha1.ConditionLocalRecovery, Status: metav1.ConditionTrue}
	switch {
	case e.FenceReason == runtimev1alpha1.FenceReasonReleaseUnsure && !s.left():
		says := lifecycle.CutOffMessage
		if !s.asg.DeletionTimestamp.IsZero() {
			says = lifecycle.CutOffForGoodMessage // only its Machine's deletion deletes an assignment
		}
		c.Reason, c.Message = runtimev1alpha1.ReasonReleaseUnsure, says(name(e.HostRef))
	case e.Release != nil && e.Release.Reason == runtimev1alpha1.ExecutionMemoryDropped:
		from := ""
		if p := e.Previous; p != nil && p.Reason == runtimev1alpha1.ExecutionMigration {
			from = name(p.HostRef)
		}
		c.Reason, c.Message = runtimev1alpha1.ReasonMemoryDropped, lifecycle.NotLiveMessage(from, name(e.HostRef))
	default:
		return nil
	}
	return c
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

// createGrants creates x's grant of every recorded subject that has none. The
// entry came first, so whatever its backend may have got is on record. One of
// a subject that is no longer wanted is created too, to be released: a create
// of it may still be under way (M5 contracts, 2.5).
func (r *Reconciler) createGrants(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	next := waits
	var errs []error
	for _, e := range s.entriesOf(x) {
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
	for _, e := range s.entriesOf(x) {
		g := s.grantOf(e)
		if g == nil || g.deleting() || g.owner != x.UID {
			continue
		}
		obj := g.DeepCopyObject().(client.Object)
		changed := false
		switch o := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			if b := binding.NextHostBinding(o.Status.HostBinding, x, x.Spec.HostRef); b != nil {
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
			if b := binding.NextHostBinding(o.Status.HostBinding, x, x.Spec.HostRef); b != nil {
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
// word (M5 contracts, 13.13.4).
func bindable(g *runtimev1alpha1.VolumeAttachment, x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.HostRef != nil && binding.HeldFor(g, *x.Spec.HostRef) &&
		binding.Holds(x) && binding.Of(x, true).State() == binding.Bound
}

// recover takes a frozen epoch to its end: its Fence, Complete once every
// enforcer cut the epoch off, and then the next epoch, or the Machine is central's if it
// left the cell or was given back. The execution goes at once, as
// the epoch is over: a host that is back lets go of it on that word, also while the
// Fence waits for an enforcer that is away.
func (r *Reconciler) recover(ctx context.Context, s *state) (outcome, error) {
	if x := s.current(); x != nil && x.DeletionTimestamp.IsZero() {
		return done(r.delete(ctx, x), "deleting the execution "+x.Name)
	}
	if next, err := r.crossed(ctx, s); err != nil || next != waits {
		return next, err
	}
	next, f, why, err := r.cutOff(ctx, s)
	if err != nil || next != waits {
		return next, err
	}
	if f == nil {
		return r.write(ctx, s, s.record().DeepCopy(), why)
	}
	if s.left() || s.gaveBack() {
		return r.gone(ctx, s)
	}
	reason := runtimev1alpha1.ExecutionHostLost
	if e := s.record(); e.FenceReason == runtimev1alpha1.FenceReasonReleaseUnsure && e.Release != nil {
		reason = e.Release.Reason // the Machine was leaving anyway: a move waits for no backoff
	}
	return r.advance(ctx, s, reason, f.CreationTimestamp.Time)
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
			f.Spec.Epoch, f.Spec.Reason, strings.Join(missing, ", "), lifecycle.WaitsForExclusion(f, "")), nil
	}
	f = f.DeepCopy()
	meta.SetStatusCondition(&f.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonEnforced, Message: "every enforcer enforced the fence", ObservedGeneration: f.Generation})
	next, err = done(r.Status().Update(ctx, f), "completing the fence "+f.Name)
	return next, nil, nil, err
}

// addresses are those the Fence of the frozen e cuts off beside its subjects:
// what hosteligibility.FenceAddresses leaves of the lost host's, none of one that is
// alive. The cell admits the Fence with exactly these, by the same function. If a report
// came between the two, the create is refused and tried again.
func (r *Reconciler) addresses(ctx context.Context, e *runtimev1alpha1.InstanceExecution) ([]string, error) {
	if e.HostRef == nil || e.FenceReason != runtimev1alpha1.FenceReasonHostLost {
		return nil, nil
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := r.APIReader.List(ctx, hosts); err != nil {
		return nil, fmt.Errorf("listing the hosts: %w", err)
	}
	return hosteligibility.FenceAddresses(*e.HostRef, hosts.Items), nil
}

// end takes the Machine down and releases what the backends hold for the
// cell, entry by entry. The epoch is never raised any more. The copy goes
// last, as it has the record.
func (r *Reconciler) end(ctx context.Context, s *state) (outcome, error) {
	x, list := s.current(), entries(s.record())
	if next, err := r.settled(ctx, s); err != nil || next != waits {
		return next, err
	}
	if e := s.record(); e != nil && e.Migration != nil {
		// The guest goes nowhere any more. One that has left is not started again.
		e = e.DeepCopy()
		e.Migration = nil
		return r.write(ctx, s, e, nil)
	}
	if stopping, next, err := r.stop(ctx, s, x); stopping {
		return next, err
	}
	completes := len(list) > 0 && !s.frozen() // and says what it waits for
	if s.said() != nil && s.record() != nil && !completes {
		return r.write(ctx, s, s.record().DeepCopy(), nil)
	}
	var err error
	var poll time.Duration
	if completes {
		var next outcome
		if next, poll, err = r.complete(ctx, s, x); next != waits {
			return next, err
		}
	}
	// Whatever else goes wrong, the VM ends.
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
	// An entry goes once the backend holds nothing of it for the cell: its
	// provider released the grant, or there is no grant, and nobody can create
	// one. Then the Complete Fence of a frozen epoch names it, or it is left to
	// the end of the delegation, by which central ends all that the cell had.
	left := slices.DeleteFunc(slices.Clone(list), func(e entry) bool {
		if g := s.grantOf(e); g != nil {
			return g.released()
		}
		if s.frozen() {
			return cut != nil && fences(cut, e)
		}
		return true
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
		return outcome{after: poll}, err
	}
	return r.drop(ctx, s.asg.DeepCopy(), runtimev1alpha1.FinalizerDelegation)
}

// complete gets an epoch that is ending, and not frozen, to where its grants
// can be released: a lost host confirms nothing, so the epoch is cut off as in
// a recovery, brake included; and a recorded subject without a grant gets one, whose release
// ends at the backend what a create under way may still begin. That is not
// possible for a released epoch, or once the copy of the assignment's grant is
// gone. poll is when to ask again what holds the lost host's epoch: the end does not
// stop for that.
func (r *Reconciler) complete(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (next outcome, poll time.Duration, err error) {
	host := s.record().HostRef
	if x != nil {
		host = x.Spec.HostRef
	}
	gone, err := r.hostLost(ctx, host)
	if err != nil {
		return waits, 0, err
	}
	lost := gone && !s.lastEpoch()
	if lost {
		// With a brake the host may still come back and let go. The assignment says
		// what it waits for, and the operator can have it cut off in central.
		next, wait, err := r.lose(ctx, s, host)
		if err != nil || wait == nil && next != waits {
			return next, 0, err
		}
		if wait != nil {
			poll = next.after
			if next, err := r.writeWhy(ctx, s, s.kept(), wait); err != nil || next != waits {
				return next, 0, err
			}
		}
	}
	if !lost && s.said() != nil {
		next, err = r.write(ctx, s, s.kept(), nil)
		return next, 0, err
	}
	missing := slices.ContainsFunc(entries(s.record()), func(e entry) bool { return s.grantOf(e) == nil && s.baseOf(e) != nil })
	if left := s.unreleased(); !lost && !missing && !s.lastEpoch() {
		silent, late := s.silent(left)
		if s.unsure(left) || late {
			// The Machine goes to another cell or is deleted, and nothing comes after the host's word.
			next, err = r.freeze(ctx, s, runtimev1alpha1.FenceReasonReleaseUnsure, host, notKnown)
			return next, poll, err
		}
		poll = silent
	}
	if s.record().Release != nil || !missing {
		return waits, poll, nil
	}
	if x == nil {
		// Only to own the grant. No host takes it: its assignment ends.
		next, err = r.createExecution(ctx, s)
		return next, poll, err
	}
	next, err = r.createGrants(ctx, s, x)
	return next, poll, err
}

// clear lets go of what is not of the recorded epoch: the executions before
// it, one that holds a place the Machine does not go to, grants without an entry, Fences that did their work, and all that a
// deposed leader created too late, for whatever assignment.
func (r *Reconciler) clear(ctx context.Context, s *state) (bool, error) {
	cleared := false
	var errs []error
	did := func(next outcome, err error) {
		cleared = cleared || next.wrote
		errs = append(errs, err)
	}
	for _, x := range s.executions {
		if !s.isCurrent(x) && x.DeletionTimestamp.IsZero() && (x != s.target() || !s.keepsTarget()) {
			did(done(r.delete(ctx, x), "deleting the execution "+x.Name))
		}
	}
	for _, g := range s.grants {
		switch {
		case s.recorded(g):
		case !g.deleting():
			unused, err := r.unused(ctx, s, g)
			errs = append(errs, err)
			if unused {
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
		case f.DeletionTimestamp.IsZero():
			did(done(r.delete(ctx, f), "deleting the fence "+f.Name))
		}
	}
	return cleared, errors.Join(errs...)
}

// unused is state.unused, also for the grants of a live migration's target that the
// Machine does not go to, on a host that is lost. That never got the right to write,
// so nobody waits for its host, and no Fence is needed (see volumeprovider).
func (r *Reconciler) unused(ctx context.Context, s *state, g *grant) (bool, error) {
	if s.unused(g) {
		return true, nil
	}
	if g.mode == runtimev1alpha1.GrantModeMigrationTarget {
		for _, x := range s.executions {
			if x.UID == g.owner && receives(x) {
				return r.hostLost(ctx, x.Spec.HostRef)
			}
		}
	}
	return false, nil
}

// over: nothing needs f any more. The grants it covers are gone, and the next
// execution exists or the assignment has nothing left. The epochs stay cut off.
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
