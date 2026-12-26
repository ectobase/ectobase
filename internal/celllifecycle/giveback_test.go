// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// unplaced is the execution of epoch 6 without a host, and what the scheduler says of it.
func unplaced(reason string, change ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	x := execution(6)
	x.Spec.HostRef, x.Generation = nil, 1
	meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse,
		Reason: reason, Message: "0/2 hosts fit", ObservedGeneration: 1})
	for _, c := range change {
		c(x)
	}
	return x
}

// TestWhenACellGivesAMachineBack: only the scheduler's word that the cell has no room does
// it, of an execution that has no host, and while the cell may run the Machine.
func TestWhenACellGivesAMachineBack(t *testing.T) {
	bound := func(x *runtimev1alpha1.MachineInstance) { x.Spec.HostRef = execution(6).Spec.HostRef }
	for name, tc := range map[string]struct {
		x      *runtimev1alpha1.MachineInstance
		change func(*runtimev1alpha1.MachineInstance)
		want   bool
	}{
		"no host has room":                       {x: unplaced(runtimev1alpha1.ReasonNoFit), want: true},
		"those that had it rejected it":          {x: unplaced(runtimev1alpha1.ReasonRejected), want: true},
		"a provider fails on a host that has it": {x: unplaced(runtimev1alpha1.ReasonProviderIneligible), want: true},
		"an incident holds its volume":           {x: unplaced(runtimev1alpha1.ReasonIntegrityIncident)},
		"in the last epoch of the range": {x: unplaced(runtimev1alpha1.ReasonNoFit), want: true,
			change: func(a *runtimev1alpha1.MachineInstance) { a.Spec.Delegation.UpToEpoch = 6 }},
		"it waits for its grants":              {x: unplaced(runtimev1alpha1.ReasonWaitingForGrants)},
		"it was said of an earlier generation": {x: unplaced(runtimev1alpha1.ReasonNoFit, func(x *runtimev1alpha1.MachineInstance) { x.Generation = 2 })},
		"it has a host by now":                 {x: unplaced(runtimev1alpha1.ReasonNoFit, bound)},
		"the delegation is not Active": {x: unplaced(runtimev1alpha1.ReasonNoFit),
			change: func(a *runtimev1alpha1.MachineInstance) {
				a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhasePreparing
			}},
	} {
		t.Run(name, func(t *testing.T) {
			a := assignment(6)
			if tc.change != nil {
				tc.change(a)
			}
			g := executionGrant(6, "base")
			r := reconciler(a, base(), tc.x, g, host(false))
			got, _ := pass(t, r)
			e := got.Status.Execution
			if gave := e.Release != nil && e.Release.Reason == runtimev1alpha1.ExecutionNoRoom; gave != tc.want || e.Epoch != 6 || e.FenceReason != "" {
				t.Fatalf("gave it back: %v, want %v: %+v", gave, tc.want, e)
			}
			err := r.Get(context.Background(), client.ObjectKeyFromObject(tc.x), &runtimev1alpha1.MachineInstance{})
			if apierrors.IsNotFound(err) != tc.want {
				t.Errorf("the execution goes if and only if the Machine is given back: %v", err)
			}
		})
	}
}

// TestWhatWasGivenBackNeverStartsAgain: once nothing of it is left the cell says so and
// waits for central, whatever becomes free.
func TestWhatWasGivenBackNeverStartsAgain(t *testing.T) {
	a := assignment(6)
	a.Status.Responsible = &runtimev1alpha1.Responsibility{Name: "cell-a", SinceEpoch: 6}
	g := executionGrant(6, "base")
	r := reconciler(a, base(), unplaced(runtimev1alpha1.ReasonNoFit), g, host(false))
	pass(t, r)
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), g); err != nil || g.DeletionTimestamp.IsZero() {
		t.Fatalf("its grant goes: %v", err)
	}
	g.Finalizers = []string{runtimev1alpha1.FinalizerDelegation} // its provider released it
	if err := r.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	pass(t, r)
	got, res := pass(t, r)
	e := got.Status.Execution
	if e.Epoch != 6 || !e.GivenBack() || res.RequeueAfter != 0 {
		t.Fatalf("the epoch stays, and nothing is waited for by time: %+v, %+v", e, res)
	}
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(context.Background(), list); err != nil || len(list.Items) != 1 {
		t.Fatalf("no execution is made again: %d instances, %v", len(list.Items), err)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Reason != runtimev1alpha1.ReasonReleasing || !strings.Contains(c.Message, "gave it back") {
		t.Errorf("the cell says what it waits for: %+v", c)
	}
	if meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested) != nil {
		t.Error("nothing is to be moved")
	}
	if got.Status.Responsible == nil || got.Status.Responsible.Name != "" {
		t.Errorf("the cell has it no more: %+v", got.Status.Responsible)
	}
}

// TestARestoredCellGivesNothingBack: until the restore procedure is over the cell does not
// know that the execution never ran, whatever the backup says.
func TestARestoredCellGivesNothingBack(t *testing.T) {
	r := reconciler(assignment(6), base(), unplaced(runtimev1alpha1.ReasonNoFit), executionGrant(6, "base"), host(false))
	restore := func(marker *runtimev1alpha1.CellRestore) {
		cfg := &runtimev1alpha1.CellConfiguration{}
		if err := r.Get(context.Background(), client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
			t.Fatal(err)
		}
		cfg.Spec.Restore = marker
		if err := r.Update(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	restore(&runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablished, StartedAt: metav1.Now()})
	got, res := pass(t, r)
	if got.Status.Execution.Release != nil || res.RequeueAfter == 0 {
		t.Fatalf("it is looked at again: %+v, %+v", got.Status.Execution, res)
	}
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(unplaced("")), &runtimev1alpha1.MachineInstance{}); err != nil {
		t.Fatalf("the execution stays: %v", err)
	}
	restore(nil)
	if got, _ := pass(t, r); got.Status.Execution.Release == nil {
		t.Fatal("it is given back once the restore is over")
	}
}

// TestAPlaceFoundAfterAllIsTaken: the scheduler binds the execution between the read and
// the give-back. The execution stays, and so does the Machine.
func TestAPlaceFoundAfterAllIsTaken(t *testing.T) {
	r := reconciler(assignment(6), base(), unplaced(runtimev1alpha1.ReasonNoFit), executionGrant(6, "base"), host(false))
	c, once := r.Client.(client.WithWatch), false
	r.Client = interceptor.NewClient(c, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, o ...client.DeleteOption) error {
		opts := &client.DeleteOptions{}
		opts.ApplyOptions(o)
		if x, ok := obj.(*runtimev1alpha1.MachineInstance); ok && !once {
			once = true
			now := &runtimev1alpha1.MachineInstance{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(x), now); err != nil {
				return err
			}
			now.Spec.HostRef = execution(6).Spec.HostRef
			if err := c.Update(ctx, now); err != nil {
				return err
			}
			if opts.Preconditions == nil || opts.Preconditions.ResourceVersion == nil || *opts.Preconditions.ResourceVersion == now.ResourceVersion {
				t.Fatalf("it is deleted whatever became of it: %+v", opts.Preconditions)
			}
			return apierrors.NewConflict(runtimev1alpha1.Resource("machineinstances"), x.Name, nil)
		}
		return c.Delete(ctx, obj, o...)
	}})
	if got, res := pass(t, r); got.Status.Execution.Release != nil || res.RequeueAfter == 0 {
		t.Fatalf("it is looked at again: %+v, %+v", got.Status.Execution, res)
	}
	for range 4 { // each pass makes one write
		pass(t, r)
	}
	got, _ := pass(t, r)
	if e := got.Status.Execution; e.Release != nil || e.HostRef == nil || !once {
		t.Fatalf("it has its host: %+v", e)
	}
}

// refused is web's assignment, whose execution of epoch 6 had host h, which refused it.
func refused() *runtimev1alpha1.MachineInstance {
	a := assignment(6)
	a.Status.Execution.HostRef = execution(6).Spec.HostRef
	return a
}

// TestTheHostThatRefusedItStaysOnRecord: the cell's admission takes the give-back only with
// the host that the record named last, once the execution is gone, and with the execution's
// own, which has none, as long as that is there.
func TestTheHostThatRefusedItStaysOnRecord(t *testing.T) {
	for name, tc := range map[string]struct {
		held bool
		want *runtimev1alpha1.HostReference
	}{
		"the execution is gone":   {want: execution(6).Spec.HostRef},
		"something else holds it": {held: true},
	} {
		t.Run(name, func(t *testing.T) {
			x := unplaced(runtimev1alpha1.ReasonRejected)
			if tc.held {
				x.Finalizers = []string{"example.com/holds"}
			}
			got, _ := pass(t, reconciler(refused(), base(), x, executionGrant(6, "base"), host(false)))
			if e := got.Status.Execution; !e.GivenBack() || !reflect.DeepEqual(e.HostRef, tc.want) {
				t.Fatalf("record %+v of host %+v, want it given back with %+v", e, e.HostRef, tc.want)
			}
		})
	}
}

// TestAGivenBackMachineWhoseHostIsLost: the host that refused it is lost before the backend
// had its word. The epoch is cut off as any other, and the Machine stays given back: the cell
// starts nothing, also once the Fence is Complete.
func TestAGivenBackMachineWhoseHostIsLost(t *testing.T) {
	ctx := context.Background()
	g := executionGrant(6, "base")
	r := reconciler(refused(), base(), unplaced(runtimev1alpha1.ReasonRejected), g, host(true))
	if got, _ := pass(t, r); !got.Status.Execution.GivenBack() {
		t.Fatalf("record %+v, want it given back", got.Status.Execution)
	}
	pass(t, r)
	passToFreeze(t, r)
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "web.e6"}, f); err != nil {
		t.Fatal(err)
	}
	if f.Spec.Reason != runtimev1alpha1.FenceReasonHostLost || !f.Spec.HostExclusionRequired {
		t.Errorf("fence %+v, want one of a lost host", f.Spec)
	}
	f.UID, f.Generation = "fence", 1 // as an API server does
	if err := r.Update(ctx, f); err != nil {
		t.Fatal(err)
	}
	f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: f.Spec.Enforcers[0], Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: f.Generation}}
	if err := r.Status().Update(ctx, f); err != nil {
		t.Fatal(err)
	}
	var got *runtimev1alpha1.MachineInstance
	for range 4 {
		got, _ = pass(t, r)
	}
	if e := got.Status.Execution; e.Epoch != 6 || !e.GivenBack() || e.FenceReason != runtimev1alpha1.FenceReasonHostLost {
		t.Fatalf("record %+v, want epoch 6 given back and cut off", e)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(f), f); err != nil || !lifecycle.Complete(f) {
		t.Errorf("its Fence is Complete: %v, %+v", err, f.Status)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Reason != runtimev1alpha1.ReasonReleasing || !strings.Contains(c.Message, "gave it back") {
		t.Errorf("the cell says what it waits for: %+v", c)
	}
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, list); err != nil || len(list.Items) != 1 {
		t.Errorf("no execution is made again: %d instances, %v", len(list.Items), err)
	}
}

// TestAGivenBackLastEpochIsCentralsToEnd: the cell does not cut off the last epoch of the
// range, also not for a lost host. It says what it waits for, and central ends the range.
func TestAGivenBackLastEpochIsCentralsToEnd(t *testing.T) {
	a := refused()
	a.Spec.Delegation.UpToEpoch = 6
	r := reconciler(a, base(), unplaced(runtimev1alpha1.ReasonRejected), executionGrant(6, "base"), host(true))
	var got *runtimev1alpha1.MachineInstance
	for range 5 {
		got, _ = pass(t, r)
	}
	if e := got.Status.Execution; !e.GivenBack() || e.FenceReason != "" {
		t.Fatalf("record %+v, want it given back, and not frozen", e)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Reason != runtimev1alpha1.ReasonReleasing || !strings.Contains(c.Message, "host h") {
		t.Errorf("the cell says what it waits for: %+v", c)
	}
}

// TestAnOrderThatCrossesTheGiveBack: central ordered the guest to another cell while this
// one gave the Machine back. The cell says that there is none, so the attempt ends.
func TestAnOrderThatCrossesTheGiveBack(t *testing.T) {
	a := assignment(6)
	a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionNoRoom, Since: metav1.NewTime(time.Now())}
	a.Spec.Migration = &runtimev1alpha1.InstanceMigration{AttemptID: "a1", TargetEndpoint: "tcp:x"}
	for _, frozen := range []runtimev1alpha1.FenceReason{"", runtimev1alpha1.FenceReasonHostLost} {
		a := a.DeepCopy()
		a.Status.Execution.HostRef, a.Status.Execution.FenceReason = execution(6).Spec.HostRef, frozen
		got, _ := pass(t, reconciler(a, base(), host(false)))
		if h := got.Status.Execution.Handover; h == nil || h.State != runtimev1alpha1.HandoverStayed || h.AttemptID != "a1" {
			t.Fatalf("frozen %q: the guest stayed: %+v", frozen, h)
		}
	}
}
