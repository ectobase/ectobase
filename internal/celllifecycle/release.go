// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// An epoch whose host is alive ends by its own host (M5 contracts, 13.15): it
// is released, its execution and grants are deleted, the host lets go of them,
// and the next epoch begins once nothing is left. Only a lost host is cut off, an epoch
// whose host let go of a volume without knowing whether every write arrived (unsure), and
// one whose host did not let go in time (overdue).

// leaves is why the current epoch has to be left: reason, "" for nothing. host
// is the one it had. detail is what said so, for the log.
type leaves struct {
	reason runtimev1alpha1.ExecutionEndReason
	host   *runtimev1alpha1.HostReference
	detail string
}

// why says why the current epoch has to be left. x is its execution, nil if that
// is gone. A lost host comes first: only a Fence ends that epoch.
func (r *Reconciler) why(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (leaves, error) {
	host := s.record().HostRef
	if x != nil {
		host = x.Spec.HostRef
	}
	gone, err := r.hostLost(ctx, host)
	switch {
	case err != nil:
		return leaves{}, err
	case gone:
		return leaves{reason: runtimev1alpha1.ExecutionHostLost, host: host}, nil
	case x == nil:
		return leaves{}, nil // created again first; its grants then are another's
	case r.startsAnew(s, x):
		return leaves{reason: runtimev1alpha1.ExecutionTerminated, host: host}, nil
	case meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested):
		says := "its host asks for it: " + meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested).Message
		switch lifecycle.RequestedReason(x) {
		case lifecycle.EndingBindingChanged:
			return leaves{reason: runtimev1alpha1.ExecutionBindingChanged, host: host, detail: says}, nil
		case lifecycle.EndingTerminated:
			return leaves{reason: runtimev1alpha1.ExecutionTerminated, host: host, detail: says}, nil
		case lifecycle.EndingMemoryDropped:
			return leaves{reason: runtimev1alpha1.ExecutionMemoryDropped, host: host, detail: says}, nil
		}
		// A lost host is none of these: only the Host says that it is lost, and it
		// may be back since the hostwatch asked.
	}
	for _, e := range entries(s.record()) {
		if g := s.grantOf(e); g != nil && s.wanted(e) {
			if why := s.unusable(g, e, x); why != "" {
				return leaves{reason: runtimev1alpha1.ExecutionBindingChanged, host: host, detail: "the grant " + g.GetName() + " " + why}, nil
			}
		}
	}
	return leaves{}, nil
}

// terminated: x's host asks for its recovery, as its machine ended.
func terminated(x *runtimev1alpha1.MachineInstance) bool {
	return meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested) && lifecycle.RequestedReason(x) == lifecycle.EndingTerminated
}

// startsAnew: x was powered off, and is to be on, but in the next epoch: its machine
// terminated and never starts again, or a volume that was detached from it is stuck. The stop
// was asked for, and is no failure to look at. One that is off for a drain leaves as a
// migration.
func (r *Reconciler) startsAnew(s *state, x *runtimev1alpha1.MachineInstance) bool {
	if s.asg.Spec.Power == runtimev1alpha1.PowerOff || x.Spec.Power != runtimev1alpha1.PowerOff || drains(s, x) {
		return false
	}
	return x.Status.State == runtimev1alpha1.InstanceStateTerminated ||
		x.Status.State == runtimev1alpha1.InstanceStateStopped && r.stuck(s)
}

// stuck: the Machine gave up a volume or an interface of this epoch, and only the end of the
// epoch frees it: its host does not know whether every write arrived, or did not let go in
// time. While the guest runs that costs it nothing, and nobody ends the epoch for it.
func (r *Reconciler) stuck(s *state) bool {
	var given []*grant
	for _, e := range entries(s.record()) {
		if g := s.grantOf(e); g != nil && !g.released() && g.deleting() && !s.wanted(e) {
			given = append(given, g)
		}
	}
	return slices.ContainsFunc(given, (*grant).unsure) || expired(r.overdue(s, nil, given))
}

// leave ends the epoch as l says, or says what it waits for: the return of hosts.
func (r *Reconciler) leave(ctx context.Context, s *state, l leaves) (next outcome, wait *metav1.Condition, err error) {
	if l.reason == runtimev1alpha1.ExecutionHostLost {
		return r.lose(ctx, s, l.host)
	}
	if l.detail != "" {
		ctrl.LoggerFrom(ctx).Info("an epoch cannot go on", "epoch", s.record().Epoch, "why", l.detail)
	}
	next, err = r.release(ctx, s, l.reason, l.host)
	return next, nil, err
}

// release ends the epoch for good: from this write on nothing of it is made
// again, and what there is goes. There is no way back.
func (r *Reconciler) release(ctx context.Context, s *state, reason runtimev1alpha1.ExecutionEndReason, host *runtimev1alpha1.HostReference) (outcome, error) {
	return r.releaseAs(ctx, s, ended(s.kept(), "nobody can say where its guest is"), reason, host)
}

// releaseAs is release, with the record e.
func (r *Reconciler) releaseAs(ctx context.Context, s *state, e *runtimev1alpha1.InstanceExecution, reason runtimev1alpha1.ExecutionEndReason, host *runtimev1alpha1.HostReference) (outcome, error) {
	e.Release, e.HostRef, e.Migration = &runtimev1alpha1.ExecutionRelease{Reason: reason, Since: metav1.Now().Rfc3339Copy()}, host.DeepCopy(), nil
	ctrl.LoggerFrom(ctx).Info("releasing an epoch", "epoch", e.Epoch, "reason", reason)
	return r.write(ctx, s, e, waiting(runtimev1alpha1.ReasonReleasing, "epoch %d has ended (%s)", e.Epoch, reason))
}

// noRoom: x has no host, and the scheduler looked at all of the cell's: no healthy one has
// room for it. A host that is not healthy does not count, whatever fails there: the plugin
// or provider that x needs, its Lease, or its record.
func noRoom(x *runtimev1alpha1.MachineInstance) bool {
	if x == nil || x.Spec.HostRef != nil || x.Spec.Reservation != nil {
		return false
	}
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	return c != nil && c.Status == metav1.ConditionFalse && c.ObservedGeneration == x.Generation &&
		slices.Contains([]string{runtimev1alpha1.ReasonNoFit, runtimev1alpha1.ReasonProviderIneligible, runtimev1alpha1.ReasonRejected}, c.Reason)
}

// giveBack gives the Machine back to central, as the cell has no room for x, its current
// execution (full cell spec, section 3), and central can be reached (Connected). There is no way back: from the write of the
// release on this cell never starts the Machine by itself, whatever becomes free, so only
// central looks for a place.
//
// x goes first, if it is still as it was read. The scheduler binds it on the same version,
// so either it found a place after all and this delete is refused, or x never runs
// anywhere. If only the delete lands, x is made again and looks once more.
//
// The record keeps the host that it named last, if one had x and refused it: a backend may
// still wait for that host's word on a grant, and if the host is lost before, the epoch is
// cut off by its name (see released).
func (r *Reconciler) giveBack(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (outcome, error) {
	if x.DeletionTimestamp.IsZero() {
		next, err := done(r.Delete(ctx, x, client.Preconditions{UID: &x.UID, ResourceVersion: &x.ResourceVersion}), "deleting the execution "+x.Name)
		if err != nil || next != wrote {
			return next, err
		}
	}
	host := s.record().HostRef
	if len(x.Finalizers) > 0 {
		host = nil // x stays until they go, and as long as it is there its own word counts
	}
	return r.release(ctx, s, runtimev1alpha1.ExecutionNoRoom, host)
}

// gaveBack: the cell had no room for the Machine, and does not start it any more.
func (s *state) gaveBack() bool { return s.record() != nil && s.record().GivenBack() }

// crossed answers an order to send the guest away that crossed the give-back: there is none.
func (r *Reconciler) crossed(ctx context.Context, s *state) (outcome, error) {
	if !s.gaveBack() {
		return waits, nil
	}
	return r.ordered(ctx, s, nil, leaves{})
}

// released goes on with a released epoch: its execution and grants are deleted,
// and the next epoch begins once nothing is left of them, or the Machine is central's if it
// left the cell or was given back. A host that is lost before it let go is cut
// off as in a recovery, with the brake (see lose). So is an epoch whose host does not know
// whether every write arrived (see unsure): it says nothing more, however long somebody
// waits. And so is one whose host does not let go in time (see patience). Time only starts
// that Fence: the next epoch begins once it is Complete.
func (r *Reconciler) released(ctx context.Context, s *state) (outcome, error) {
	e, x := s.record(), s.current()
	left := s.unreleased()
	if next, err := r.crossed(ctx, s); err != nil || next != waits {
		return next, err
	}
	if x == nil && len(left) == 0 && (s.left() || s.gaveBack()) {
		return r.gone(ctx, s)
	}
	if x == nil && len(left) == 0 {
		return r.advance(ctx, s, e.Release.Reason, e.Release.Since.Time)
	}
	host := e.HostRef
	if host == nil && x != nil {
		host = x.Spec.HostRef // bound while the release was written
	}
	// Only central ends the last epoch of the range, also of a Machine that was given back.
	switch gone, err := r.hostLost(ctx, host); {
	case err != nil:
		return waits, err
	case gone && !s.lastEpoch():
		next, wait, err := r.lose(ctx, s, host)
		if err != nil || wait == nil {
			return next, err
		}
		after := next.after
		if next, err = r.write(ctx, s, s.kept(), wait); next == waits {
			next.after = after
		}
		return next, err
	}
	until := r.patience(s, x, left)
	if (s.unsure(left) || expired(until)) && !s.lastEpoch() {
		return r.freeze(ctx, s, runtimev1alpha1.FenceReasonReleaseUnsure, host, notKnown)
	}
	if x != nil && x.DeletionTimestamp.IsZero() {
		return done(r.delete(ctx, x), "deleting the execution "+x.Name)
	}
	// The host ends the machine first, whatever goes first here: it takes no
	// disk from a guest whose instance names it.
	for _, g := range s.letGoLast(left) {
		if !g.deleting() {
			return done(r.delete(ctx, g.Object), "deleting the grant "+g.GetName())
		}
	}
	says := s.waitsFor(x, left) + s.cutsOffAt(until)
	next, err := r.write(ctx, s, s.kept(), waiting(runtimev1alpha1.ReasonReleasing, "epoch %d has ended (%s); %s", e.Epoch, e.Release.Reason, says))
	if next == waits {
		next.after = lookAgain(until)
	}
	return next, err
}

// patience is until when the host may take to let go of what is left of an epoch that is
// over, its execution x (nil if it is gone) and the grants left. After that the epoch is cut
// off (see expired). It is zero if nothing limits the wait.
func (r *Reconciler) patience(s *state, x *runtimev1alpha1.MachineInstance, left []*grant) time.Time {
	if until := r.stopsBy(s); expired(until) && x != nil && !x.DeletionTimestamp.IsZero() {
		return until // it was told of all, and had its time for the first thing already
	}
	if until := r.silent(s, left); !until.IsZero() {
		return until
	}
	return r.overdue(s, x, left)
}

// expired: until was a limit, and it is over.
func expired(until time.Time) bool { return !until.IsZero() && !time.Now().Before(until) }

// lookAgain is how long it is until then, 0 without a limit.
func lookAgain(until time.Time) time.Duration {
	if until.IsZero() {
		return 0
	}
	return max(time.Until(until), time.Millisecond)
}

// cutsOffAt says that the cell cuts the current epoch off at until, "" if it does not.
func (s *state) cutsOffAt(until time.Time) string {
	if until.IsZero() || s.lastEpoch() {
		return ""
	}
	return fmt.Sprintf(". If nothing changes, the cell cuts it off by itself at %s", until.UTC().Format(time.RFC3339))
}

// stopping is a VM that its host was told to stop.
type stopping struct {
	execution types.UID
	since     time.Time // when this process first saw the order
}

// stopsBy is until when the host of the current execution may take to stop its VM: it has
// ReleaseTimeout from the order, whoever gave that. It is zero if there is no limit, or no such
// order that is still open: the VM is off, or is to run again.
//
// If the epoch is to end, its execution is deleted after that, and it is cut off at once (see
// drain, stop and patience): the cell's API takes the word that a host does not let go only of
// one that was told to let go of everything. If only its user powered the VM off, nothing has
// to be free, and it is only said (see stopOverdue).
//
// Nothing on record says when the order was given. The time that this process first saw it is
// enough: it is never earlier, and it is later only by the time before the process started,
// which does not count anyway (see overdue).
func (r *Reconciler) stopsBy(s *state) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.asg == nil { // it is gone, and only its name is known
		delete(r.stopping, s.key)
		return time.Time{}
	}
	x := s.current()
	if r.ReleaseTimeout <= 0 || x == nil || x.Spec.Power != runtimev1alpha1.PowerOff || x.Spec.HostRef == nil {
		delete(r.stopping, s.key)
		return time.Time{}
	}
	o := r.stopping[s.key]
	// The order stands while the execution is being deleted, but none begins then: overdue
	// counts from the deletion.
	stands := o.execution == x.UID && !x.DeletionTimestamp.IsZero() &&
		x.Status.State != runtimev1alpha1.InstanceStateStopped && x.Status.State != runtimev1alpha1.InstanceStateTerminated
	if !stands && !instance.GuestStops(x) {
		delete(r.stopping, s.key)
		return time.Time{}
	}
	if o.execution != x.UID {
		o = stopping{execution: x.UID, since: time.Now()}
		if r.stopping == nil {
			r.stopping = map[types.NamespacedName]stopping{}
		}
		r.stopping[s.key] = o
	}
	return o.since.Add(r.ReleaseTimeout)
}

// stopOverdue is StopOverdue=True once the host of the epoch of e had its time to stop the VM,
// and the epoch goes on, else nil. An offline move to another cell stops the VM by the
// Machine's power, as its user does, so the cell cannot tell the two apart. Central can, and
// ends the epoch for the move (lifecycle.StopOverdue).
func (r *Reconciler) stopOverdue(s *state, e *runtimev1alpha1.InstanceExecution) *metav1.Condition {
	if s.ending() || e.Release != nil || e.FenceReason != "" || !expired(r.stopsBy(s)) {
		return nil
	}
	return &metav1.Condition{Type: runtimev1alpha1.ConditionStopOverdue, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonStopOverdue, ObservedGeneration: s.asg.Generation,
		Message: fmt.Sprintf("host %s was told to stop the VM, and has not within %s", s.current().Spec.HostRef.Name, r.ReleaseTimeout)}
}

// silent: the guest left for another cell and stands still there, and its old host was told
// to let go of the volumes left, but did not. It has until the time returned, which counts from
// the last one that it let go of, as for a source in this cell (see
// lifecycle.HandoverDeadline). In any other case that is zero.
func (r *Reconciler) silent(s *state, left []*grant) time.Time {
	if s.hands() != runtimev1alpha1.HandoverLeft || s.record().Release == nil || len(left) == 0 {
		return time.Time{}
	}
	since := r.lastLetGo(s, left)
	for _, g := range left {
		if _, volume := g.Object.(*runtimev1alpha1.VolumeAttachment); !volume {
			return time.Time{}
		}
	}
	if slices.ContainsFunc(s.letGoLast(left), func(g *grant) bool { return !g.deleting() }) {
		return time.Time{}
	}
	return since.Add(lifecycle.HandoverDeadline)
}

// leaving is how far the old host of a guest that left the cell is with what it held.
type leaving struct {
	epoch int64
	open  int       // what is still to be said or released
	since time.Time // when that last became less
}

// lastLetGo is when the old host of a guest that left the cell last let go of something, or a
// provider last released it, and before the first time when the epoch ended. left are the grants
// not released yet. Nothing on record says it, so it is when this process saw it. One that
// starts meanwhile counts anew.
func (r *Reconciler) lastLetGo(s *state, left []*grant) time.Time {
	open := len(left)
	for _, g := range left {
		if !g.stated() {
			open++
		}
	}
	began := r.began()
	r.mu.Lock()
	defer r.mu.Unlock()
	l, known := r.leaving[s.key]
	switch e := s.record(); {
	case !known || l.epoch != e.Epoch:
		l = leaving{epoch: e.Epoch, open: open, since: e.Release.Since.Time}
		if began.After(l.since) {
			l.since = began
		}
	case open < l.open:
		l.open, l.since = open, time.Now()
	}
	if r.leaving == nil {
		r.leaving = map[types.NamespacedName]leaving{}
	}
	r.leaving[s.key] = l
	return l.since
}

// overdue: the host was told to let go of all that is left, and has ReleaseTimeout for
// that. It is zero if there is no limit, if the host was not told of everything yet, or if
// it let go and the wait is for a provider. The deletions tell the host, that of x of all
// that x names (an assignment that ends deletes the grants only once x is gone). A guest that
// is to stop has the same time for that before them (see stopsBy). They count, and not
// status.execution.release, which an assignment that ends may lack. Each process counts anew:
// the cell's API may have been away before it, and then no host could say anything.
func (r *Reconciler) overdue(s *state, x *runtimev1alpha1.MachineInstance, left []*grant) time.Time {
	if r.ReleaseTimeout <= 0 {
		return time.Time{}
	}
	holds := x != nil
	var told []*metav1.Time
	if x != nil {
		told = append(told, x.DeletionTimestamp)
	}
	for _, g := range s.letGoLast(left) {
		if x == nil || g.deleting() {
			told = append(told, g.GetDeletionTimestamp())
		}
		holds = holds || g.waitsForHost()
	}
	if !holds {
		return time.Time{}
	}
	since := r.began()
	for _, at := range told {
		if at.IsZero() {
			return time.Time{}
		}
		if at.After(since) {
			since = at.Time
		}
	}
	return since.Add(r.ReleaseTimeout)
}

// began is when this process first waited for a host.
func (r *Reconciler) began() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waitsSince.IsZero() {
		r.waitsSince = time.Now()
	}
	return r.waitsSince
}

// waitsForHost: a host still has g, or its provider's backend has no word of how it let go.
func (g *grant) waitsForHost() bool {
	c := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionReady)
	return g.has(runtimev1alpha1.FinalizerComputelet) || c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonReleaseRequired
}

// unreleased are the grants of the recorded epoch that their providers did not release yet.
func (s *state) unreleased() []*grant {
	var left []*grant
	for _, e := range entries(s.record()) {
		if g := s.grantOf(e); g != nil && !g.released() {
			left = append(left, g)
		}
	}
	return left
}

// notKnown is what an epoch that is cut off as unsure says of a guest that was on its way.
const notKnown = "nobody can say where its guest is"

// unsure: of the grants left, those of the epoch that no provider released yet, only
// volumes remain, and a host let go of at least one of them without knowing whether every
// write arrived. Only a Fence ends that. Each other one has its last word too, so that
// the Fence takes no write from a host that is still about to let go. The first
// disk of a Machine that left the cell is asked for last (letGoLast): it has that word
// from its host, and its provider was not told yet.
func (s *state) unsure(left []*grant) bool {
	asked, unsure := s.letGoLast(left), false
	for _, g := range left {
		switch {
		case g.unsure():
			unsure = true
		case slices.Contains(asked, g) || !g.stated():
			return false
		}
	}
	return unsure
}

// unsure: g's provider answered its release with the word of its host, which does not
// know whether every write arrived.
func (g *grant) unsure() bool { return g.deleting() && g.cutOff() }

// cutOff: as unsure, or g was a live migration's source, and its provider cut it off when
// the target took over (see volumeprovider's showCutOff).
func (g *grant) cutOff() bool {
	c := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonReleaseUnsure
}

// stated: g is a volume's, and the host that it was last bound to has said how it let go.
func (g *grant) stated() bool {
	v, ok := g.Object.(*runtimev1alpha1.VolumeAttachment)
	return ok && v.Status.HostBinding != nil && v.Annotations[runtimev1alpha1.ReleaseStatementKey(v.Status.HostBinding.Revision)] != ""
}

// waitsFor says who has not let go yet of the execution x (nil if it is gone)
// and the grants left, what a backend says of one that waits for a host's word,
// and the operator's way out.
func (s *state) waitsFor(x *runtimev1alpha1.MachineInstance, left []*grant) string {
	host := s.record().HostRef
	if x != nil && x.Spec.HostRef != nil {
		host = x.Spec.HostRef // bound while the release was written
	}
	who := "the providers"
	if host != nil {
		who = "host " + host.Name
	}
	var what, said []string
	if x != nil {
		what = append(what, "the machine")
	}
	for _, g := range left {
		what = append(what, g.what())
		if c := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionReady); c != nil && c.Status == metav1.ConditionFalse &&
			(c.Reason == runtimev1alpha1.ReasonReleaseRequired || c.Reason == runtimev1alpha1.ReasonReleaseUnsure) {
			said = append(said, g.what()+": "+c.Message)
		}
	}
	slices.Sort(said)
	return strings.Join(append([]string{"waiting for " + who + " to let go of " + strings.Join(what, ", ")}, said...), "; ") + s.wayOut()
}

// refused says which grants of the current epoch no epoch of the cell gets past, nil if
// there is none, so the cell stays at this one. One waits for an earlier holder that is
// neither released nor fenced: its provider asks again after its resync interval, and
// the wait ends with the holder. A holder that refuses the host (Authorized) is above
// the cell's range: a live migration to another cell was given up, and its target could
// write already. That cell and central end it, and nobody has to order it. Or the backend
// has ended what it gave the cell, and only central can give it something new.
func (s *state) refused() *metav1.Condition {
	var parts, above, ended []string
	for _, e := range entries(s.record()) {
		g := s.grantOf(e)
		if g == nil || g.deleting() || !s.wanted(e) {
			continue
		}
		if a := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionAuthorized); a != nil && a.Status == metav1.ConditionFalse &&
			(a.Reason == runtimev1alpha1.ReasonReleaseRequired || a.Reason == runtimev1alpha1.ReasonReleaseUnsure) {
			above = append(above, fmt.Sprintf("%s, which another holder has not let go of: %s", g.what(), a.Message))
		}
		c := meta.FindStatusCondition(g.conditions, runtimev1alpha1.ConditionReady)
		switch {
		case c == nil || c.Status != metav1.ConditionFalse:
		case c.Reason == runtimev1alpha1.ReasonInUse:
			parts = append(parts, fmt.Sprintf("%s, which an earlier holder has not let go of: %s", g.what(), c.Message))
		case c.Reason == runtimev1alpha1.ReasonDelegationEnded:
			ended = append(ended, fmt.Sprintf("%s (%s)", g.what(), c.Message))
		}
	}
	if len(ended) > 0 {
		return waiting(runtimev1alpha1.ReasonDelegationEnded, "epoch %d does not get %s: the backend has ended the cell's right to it. For the Machine to start anew, an operator can annotate it in central with %s=%d",
			s.record().Epoch, strings.Join(ended, ", "), computev1alpha1.AnnotationRecover, s.asg.Spec.Epoch)
	}
	switch {
	case len(parts) > 0:
		return waiting(runtimev1alpha1.ReasonInUse, "epoch %d waits for %s%s", s.record().Epoch, strings.Join(append(parts, above...), "; "), s.wayOut())
	case len(above) > 0:
		return waiting(runtimev1alpha1.ReasonInUse, "epoch %d waits for %s", s.record().Epoch, strings.Join(above, "; "))
	}
	return nil
}

// wayOut is the operator's, in central: a Fence of the whole range.
func (s *state) wayOut() string {
	return fmt.Sprintf(". If that cannot happen, an operator can annotate the Machine in central with %s=%d to cut it off", computev1alpha1.AnnotationRecover, s.asg.Spec.Epoch)
}

// what names the subject of g for people.
func (g *grant) what() string {
	if v, ok := g.Object.(*runtimev1alpha1.VolumeAttachment); ok {
		return "volume " + v.Spec.VolumeRef.Name
	}
	return "interface " + g.subject.nic
}

// advance takes the next epoch, now that the current one is over: it ended at
// ended for reason, and nothing is left of it, or its Fence is Complete.
func (r *Reconciler) advance(ctx context.Context, s *state, reason runtimev1alpha1.ExecutionEndReason, ended time.Time) (outcome, error) {
	if t := s.target(); t != nil {
		// The place it was to go to went while it left. The next execution is placed
		// like any other.
		switch lost, err := r.hostLost(ctx, t.Spec.HostRef); {
		case err != nil:
			return waits, err
		case lost || t.Spec.HostRef == nil || !t.DeletionTimestamp.IsZero():
			m, err := r.giveUp(ctx, t)
			return m.next, err
		}
	}
	epoch := s.record().Epoch
	stay := func(why *metav1.Condition) (outcome, error) { return r.write(ctx, s, s.record().DeepCopy(), why) }
	if s.phase() != runtimev1alpha1.DelegationPhaseActive {
		return waits, nil
	}
	next, missing := s.next()
	if missing != "" {
		return stay(waiting(runtimev1alpha1.ReasonWaitingForGrants, "epoch %d is over, and the next one waits for the grant %s", epoch, missing))
	}
	if reason != runtimev1alpha1.ExecutionMigration {
		if wait := r.tooSoon(s, ended); wait > 0 {
			return outcome{after: wait}, nil
		}
	}
	return r.write(ctx, s, &runtimev1alpha1.InstanceExecution{Epoch: s.nextEpoch(), Subjects: recordOf(next), Handover: s.record().Handover,
		Previous: &runtimev1alpha1.ExecutionEnd{Reason: reason, HostRef: s.record().HostRef.DeepCopy(),
			EndedAt: metav1.NewTime(ended).Rfc3339Copy(), AdvancedAt: metav1.Now().Rfc3339Copy()}}, s.lost(s.record()))
}

// tooSoon is how long a Machine whose epochs keep getting lost waits before the
// next one. The record says when the epoch before
// this one, which ended at ended, was lost. A drain is no loss.
func (r *Reconciler) tooSoon(s *state, ended time.Time) time.Duration {
	last := s.record().Previous
	if last == nil || last.Reason == runtimev1alpha1.ExecutionMigration {
		return 0
	}
	floor, ceiling := r.backoff()
	return time.Until(lifecycle.NextAdvance(last.AdvancedAt.Time, ended, last.EndedAt.Time, floor, ceiling))
}

// stop powers off x, whose assignment ends, if its guest is to stop first. The
// volumes outlive the Machine, so the guest gets to write what it holds in
// memory. It reports whether that is still to be waited for, which the assignment says. The
// wait ends with the loss of the host, with the end of the revocation, which central's Fence of
// the whole range brings, and once the host had its time (stopsBy): then x is deleted, and the
// epoch is cut off (see patience).
//
// While a live migration has the say about the guest, its host powers nothing off
// (computelet.MigrationHolds, NeedsPromote). A guest that left, or that was not taken over
// here, just goes. So does any other one if the assignment is deleted: its Machine is too, or
// the VM is another cell's, and nobody waits for the migration (docs/operate/machines.md, "Deleting
// a Machine"). If central only ends it, as for an offline move, the VM goes on elsewhere, and
// it may run here after all, as central goes by what the cell said last. So the migration is
// settled first: the order to send the guest is taken back, or the host promotes the guest
// that came. Then it stops.
func (r *Reconciler) stop(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (stopping bool, next outcome, err error) {
	if x == nil || receives(x) || s.frozen() || s.phase() == runtimev1alpha1.DelegationPhaseRevoked || !instance.GuestStops(x) {
		return false, waits, nil
	}
	sent, deleted := handOff(x), !s.asg.DeletionTimestamp.IsZero()
	if sent == lifecycle.OutcomeSucceeded || deleted && (sent != lifecycle.OutcomeNone || !goesOn(x)) {
		return false, waits, nil
	}
	switch gone, err := r.hostLost(ctx, x.Spec.HostRef); {
	case err != nil:
		return true, waits, err // nobody ends a guest for want of an answer
	case gone:
		return false, waits, nil
	}
	if sent != lifecycle.OutcomeNone {
		if next, err := r.tell(ctx, x, x.Spec.Migration.TargetEndpoint, x.Spec.Migration.AttemptID, true); err != nil || next != waits {
			return true, next, err
		}
	}
	if x.Spec.Power == runtimev1alpha1.PowerOff {
		if s.record() == nil || x.Spec.HostRef == nil {
			return true, waits, nil
		}
		until := r.stopsBy(s)
		if expired(until) && !s.lastEpoch() {
			return false, waits, nil
		}
		next, err = r.writeWhy(ctx, s, s.kept(), waiting(runtimev1alpha1.ReasonStopping,
			"epoch %d ends, and waits for its guest on host %s to stop. The host ends it if it does not shut down in time%s%s",
			x.Spec.Epoch, x.Spec.HostRef.Name, s.wayOut(), s.cutsOffAt(until)))
		return true, next, err
	}
	x = x.DeepCopy()
	x.Spec.Power = runtimev1alpha1.PowerOff
	next, err = done(r.Update(ctx, x), "powering off the execution "+x.Name)
	return true, next, err
}

// handOff is what became of the guest that x's host was told to send, OutcomeNone if it was
// not told to.
func handOff(x *runtimev1alpha1.MachineInstance) lifecycle.Outcome {
	m := x.Spec.Migration
	if m == nil || m.TargetEndpoint == "" {
		return lifecycle.OutcomeNone
	}
	return lifecycle.HandOffOutcome(m.TargetEndpoint, m.AttemptID, x)
}

// goesOn: x's guest did not come by a live migration, or its host promoted it.
func goesOn(x *runtimev1alpha1.MachineInstance) bool {
	return received(x) == nil || meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionPromoted)
}
