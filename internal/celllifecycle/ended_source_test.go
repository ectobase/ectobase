// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// The source of a live migration ends, and its host asks for the recovery as it cannot
// say whether the guest left. It may still say so a moment later. Whichever of the two
// the cell writes down first is what happened.

// asksAnew has x's host ask for its recovery.
func asksAnew(x *runtimev1alpha1.MachineInstance) {
	x.Status.State = runtimev1alpha1.InstanceStateTerminated
	meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated})
}

// says has the host of the execution name say more, and returns what the cell reads then.
func says(t *testing.T, r *Reconciler, name string, what func(*runtimev1alpha1.MachineInstance)) *state {
	t.Helper()
	x := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, x); err != nil {
		t.Fatal(err)
	}
	what(x)
	if err := r.Status().Update(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	s, err := r.read(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e5"})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// inCell is web's live migration from epoch 6 on host h to epoch 7 on host h2, which has
// the guest's memory: its source is on its way there.
func inCell(more ...client.Object) (*Reconciler, func(*runtimev1alpha1.MachineInstance)) {
	a, x := assignment(6), execution(6)
	a.Status.Execution.HostRef, a.Status.Execution.LastEpoch = x.Spec.HostRef, 7
	a.Status.Execution.Migration = &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: "a1", StartedAt: metav1.Now(), HandedOff: there}
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Status.State = runtimev1alpha1.InstanceStateRunning
	x.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: there, AttemptID: "a1"}
	x.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: there, AttemptID: "a1", Phase: runtimev1alpha1.InstanceMigrationRunning}

	y, g := execution(7), readyGrant(7)
	y.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	y.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "h2", UID: "uid-h2", Generation: "x"}
	y.Spec.Role, y.Spec.Migration = runtimev1alpha1.RoleMigrationTarget, &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
	y.Status.State, y.Status.Migration = runtimev1alpha1.InstanceStatePending, &runtimev1alpha1.InstanceMigrationStatus{Endpoint: there}
	meta.SetStatusCondition(&y.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonGuestReceived})
	g.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget

	left := func(x *runtimev1alpha1.MachineInstance) {
		m := x.Status.Migration
		m.Phase, m.Durable, m.TransferStarted, m.DurableWrites = runtimev1alpha1.InstanceMigrationSucceeded, true, true, true
	}
	return reconciler(append([]client.Object{a, base(), x, readyGrant(6), y, g, host(false)}, more...)...), left
}

// other is the host h2.
func other(lost bool) *runtimev1alpha1.Host {
	h := host(lost)
	h.Name, h.UID = "h2", "uid-h2"
	return h
}

func recordOfWeb(t *testing.T, r *Reconciler) *runtimev1alpha1.InstanceExecution {
	t.Helper()
	a := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e5"}, a); err != nil {
		t.Fatal(err)
	}
	return a.Status.Execution
}

// steps has the cell act on each of the states that it read, in order. Only the first one
// writes: the others were read before that.
func steps(t *testing.T, r *Reconciler, read ...*state) {
	t.Helper()
	for i, s := range read {
		next, err := r.run(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		if next.wrote != (i == 0) {
			t.Fatalf("step %d wrote: %t", i, next.wrote)
		}
	}
}

// mode is the one of the grant name, "" once it is gone or going.
func mode(t *testing.T, r *Reconciler, name string) runtimev1alpha1.GrantMode {
	t.Helper()
	g := &runtimev1alpha1.VolumeAttachment{}
	switch err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, g); {
	case apierrors.IsNotFound(err), err == nil && !g.DeletionTimestamp.IsZero():
		return ""
	case err != nil:
		t.Fatal(err)
	}
	return g.Spec.Mode
}

// letGoOf ends what the hosts and the backend hold of the epoch's execution, as they do
// once it is being deleted.
func letGoOf(t *testing.T, r *Reconciler, epoch int64) {
	t.Helper()
	x, g := execution(epoch), executionGrant(epoch, "")
	for _, obj := range []client.Object{x, g} {
		if err := r.Get(context.Background(), client.ObjectKeyFromObject(obj), obj); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			t.Fatal(err)
		}
		if obj.GetDeletionTimestamp().IsZero() {
			t.Fatalf("%s is not being deleted", obj.GetName())
		}
		var keep []string
		for _, f := range obj.GetFinalizers() {
			if f != runtimev1alpha1.FinalizerComputelet && f != storagev1alpha1.FinalizerVolumeProvider {
				keep = append(keep, f)
			}
		}
		obj.SetFinalizers(keep)
		if err := r.Update(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTheFirstWordOfAnEndedSourceIsFinalInTheCell(t *testing.T) {
	for _, first := range []string{"the request", "the guest left"} {
		t.Run(first, func(t *testing.T) {
			r, left := inCell(other(false))
			var read []*state
			if first == "the request" {
				read = append(read, says(t, r, "web.e6", asksAnew))
				read = append(read, says(t, r, "web.e6", func(x *runtimev1alpha1.MachineInstance) {
					left(x)
					meta.RemoveStatusCondition(&x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
				}))
			} else {
				read = append(read, says(t, r, "web.e6", left))
				read = append(read, says(t, r, "web.e6", func(x *runtimev1alpha1.MachineInstance) {
					x.Status.Migration.Phase, x.Status.Migration.Durable = runtimev1alpha1.InstanceMigrationRunning, false
					asksAnew(x)
				}))
			}
			steps(t, r, read...)
			// Both words are there for whatever the cell reads from now on.
			says(t, r, "web.e6", func(x *runtimev1alpha1.MachineInstance) { left(x); asksAnew(x) })

			if first == "the guest left" {
				for range 6 {
					pass(t, r)
				}
				if e := recordOfWeb(t, r); e.Epoch != 7 || e.Release != nil || e.FenceReason != "" || e.Previous.Reason != runtimev1alpha1.ExecutionMigration {
					t.Fatalf("record %+v, previous %+v: want the target's epoch to go on", e, e.Previous)
				}
				if m := mode(t, r, "web.e7.disk"); m != runtimev1alpha1.GrantModeActive {
					t.Fatalf("the target's grant is %q", m)
				}
				return
			}
			for range 6 {
				pass(t, r)
				if e := recordOfWeb(t, r); e.Epoch != 6 || e.Release == nil || e.Release.Reason != runtimev1alpha1.ExecutionTerminated {
					t.Fatalf("record %+v: want epoch 6 released, and nothing after it while its host has the disk", e)
				}
				if m := mode(t, r, "web.e7.disk"); m == runtimev1alpha1.GrantModeActive {
					t.Fatal("the target may write")
				}
			}
			// The target's host still has the guest's memory, and lets go of nothing. The
			// target is given up and can never write, so nobody waits for it.
			letGoOf(t, r, 6)
			for range 6 {
				pass(t, r)
				if m := mode(t, r, "web.e7.disk"); m == runtimev1alpha1.GrantModeActive {
					t.Fatal("the target may write")
				}
			}
			y := &runtimev1alpha1.MachineInstance{}
			if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, y); err != nil || y.DeletionTimestamp.IsZero() || !receives(y) {
				t.Fatalf("the target %+v, %v: want it to go, and never to be the execution", y.Spec, err)
			}
			if e := recordOfWeb(t, r); e.Epoch != 8 || e.Previous.Reason != runtimev1alpha1.ExecutionTerminated {
				t.Fatalf("record %+v, previous %+v: want epoch 8", e, e.Previous)
			}
		})
	}
}

// Nobody waits for a lost host that was only to receive the guest: the backends never let
// it write, and never will.
func TestAnEndedSourceDoesNotWaitForALostTarget(t *testing.T) {
	r, _ := inCell(other(true))
	says(t, r, "web.e6", asksAnew)
	pass(t, r)
	letGoOf(t, r, 6)
	for range 6 {
		pass(t, r)
	}
	if e := recordOfWeb(t, r); e.Epoch != 8 {
		t.Fatalf("record %+v: want epoch 8", e)
	}
	if m := mode(t, r, "web.e7.disk"); m == runtimev1alpha1.GrantModeActive {
		t.Fatal("the target may write")
	}
}

// A VM that was powered off on its way does not keep the place on the target's host, or the
// drain, until somebody powers it on. Its next epoch is off as well.
func TestAnEndedSourceThatIsOffKeepsNoPlace(t *testing.T) {
	r, _ := inCell(other(false))
	a := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e5"}, a); err != nil {
		t.Fatal(err)
	}
	a.Spec.Power = runtimev1alpha1.PowerOff
	if err := r.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		pass(t, r)
	}
	if e := recordOfWeb(t, r); e.Epoch != 6 || e.Migration == nil || e.Release != nil {
		t.Fatalf("record %+v: want the live migration to wait for its host's word", e)
	}
	says(t, r, "web.e6", asksAnew)
	pass(t, r)
	letGoOf(t, r, 6)
	for range 6 {
		pass(t, r)
	}
	y, x := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, y); err != nil || y.DeletionTimestamp.IsZero() {
		t.Fatalf("the target %+v, %v: want it to go", y.Spec, err)
	}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e8"}, x); err != nil || x.Spec.Power != runtimev1alpha1.PowerOff {
		t.Fatalf("the next execution %+v, %v: want it off", x.Spec, err)
	}
}

func TestTheFirstWordOfAnEndedSourceIsFinalBetweenCells(t *testing.T) {
	left := func(x *runtimev1alpha1.MachineInstance) {
		x.Status.Migration.Phase = runtimev1alpha1.InstanceMigrationSucceeded
	}
	for first, want := range map[string]runtimev1alpha1.HandoverState{"the request": runtimev1alpha1.HandoverLost, "the guest left": runtimev1alpha1.HandoverLeft} {
		t.Run(first, func(t *testing.T) {
			r := reconciler(sending(runtimev1alpha1.HandoverSending), guest(runtimev1alpha1.InstanceMigrationRunning), base(), executionGrant(7, "base"), host(false))
			var read []*state
			if first == "the request" {
				read = append(read, says(t, r, "web.e7", asksAnew), says(t, r, "web.e7", left))
			} else {
				read = append(read, says(t, r, "web.e7", left), says(t, r, "web.e7", func(x *runtimev1alpha1.MachineInstance) {
					x.Status.Migration.Phase = runtimev1alpha1.InstanceMigrationRunning
					asksAnew(x)
				}))
			}
			steps(t, r, read...)
			says(t, r, "web.e7", func(x *runtimev1alpha1.MachineInstance) { left(x); asksAnew(x) })
			for range 6 {
				pass(t, r)
			}
			letGoOf(t, r, 7)
			for range 6 {
				pass(t, r)
			}
			if e := recordOfWeb(t, r); e.Epoch != 7 || e.Release == nil || e.Handover.State != want {
				t.Fatalf("record %+v, handover %+v: want %s, and no other epoch here", e, e.Handover, want)
			}
		})
	}
}

// A guest that was powered off on its way and is to be on again is no word of its host: that
// is told, and asks for the recovery itself.
func TestAGuestPoweredOffOnItsWayIsNotLost(t *testing.T) {
	x := guest(runtimev1alpha1.InstanceMigrationRunning)
	x.Spec.Power, x.Status.State = runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateTerminated
	r := reconciler(sending(runtimev1alpha1.HandoverSending), x, base(), executionGrant(7, "base"), host(false))
	got, _ := pass(t, r)
	if e := got.Status.Execution; e.Release != nil || e.Handover.State != runtimev1alpha1.HandoverSending {
		t.Fatalf("record %+v, handover %+v: want nothing decided", e, e.Handover)
	}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(x), x); err != nil || x.Spec.Power == runtimev1alpha1.PowerOff {
		t.Fatalf("power %q, %v: want its host told that it is on again", x.Spec.Power, err)
	}
}

// A source that ended before its host was told of the attempt sent nothing, and nobody has to
// say so: the Machine stays the cell's.
func TestASourceThatWasNeverToldStartsAnewInItsCell(t *testing.T) {
	for name, order := range map[string]*runtimev1alpha1.InstanceMigration{
		"of anything":        nil,
		"of another attempt": {TargetEndpoint: "tcp:c", AttemptID: "a0", Withdrawn: true},
	} {
		t.Run(name, func(t *testing.T) {
			x := guest("")
			x.Spec.Migration = order
			asksAnew(x)
			r := reconciler(sending(runtimev1alpha1.HandoverSending), x, base(), executionGrant(7, "base"), host(false))
			for range 6 {
				pass(t, r)
			}
			if e := recordOfWeb(t, r); e.Epoch != 7 || e.Handover.State != runtimev1alpha1.HandoverStayed || e.Release == nil || e.Release.Reason != runtimev1alpha1.ExecutionTerminated {
				t.Fatalf("record %+v, handover %+v: want the epoch released in the cell that keeps the Machine", e, e.Handover)
			}
			letGoOf(t, r, 7)
			for range 6 {
				pass(t, r)
			}
			if e := recordOfWeb(t, r); e.Epoch != 8 || e.Handover.State != runtimev1alpha1.HandoverStayed {
				t.Fatalf("record %+v, handover %+v: want epoch 8", e, e.Handover)
			}
		})
	}
}

// If the host says for good that the guest never left, the Machine stays the cell's, and
// starts anew here without central.
func TestASourceWhoseGuestNeverLeftStartsAnewInItsCell(t *testing.T) {
	x := guest(runtimev1alpha1.InstanceMigrationCancelled)
	asksAnew(x)
	r := reconciler(sending(runtimev1alpha1.HandoverSending), x, base(), executionGrant(7, "base"), host(false))
	for range 6 {
		pass(t, r)
	}
	letGoOf(t, r, 7)
	for range 6 {
		pass(t, r)
	}
	if e := recordOfWeb(t, r); e.Epoch != 8 || e.Handover.State != runtimev1alpha1.HandoverStayed || e.Previous.Reason != runtimev1alpha1.ExecutionTerminated {
		t.Fatalf("record %+v, handover %+v, previous %+v: want epoch 8", e, e.Handover, e.Previous)
	}
}
