// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// moving is web's assignment, whose epoch 6 was given up on host h for a move.
func moving() *runtimev1alpha1.MachineInstance {
	a := assignment(6)
	a.Status.Execution.HostRef = execution(6).Spec.HostRef
	a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionMigration, Since: metav1.Now()}
	return a
}

// more gives the Machine of a the second volume v2, and returns the copy of its grant.
func more(a *runtimev1alpha1.MachineInstance) *runtimev1alpha1.VolumeAttachment {
	a.Spec.Volumes = append(a.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "more", AttachmentName: "web.e5.more"})
	s := a.Status.Execution.Subjects
	s.Volumes = append(s.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: "v2", Pool: "ssd", UpToEpoch: 8})
	b := base()
	b.Name, b.UID, b.Labels[runtimev1alpha1.LabelCentralUID], b.Labels[storagev1alpha1.LabelVolumeUID] = "web.e5.more", "uid-more", "more", "v2"
	return b
}

// letGo is the grant of volume of epoch 6, which is being deleted. said is what its host
// said, "" for nothing yet, and ready the answer of its provider.
func letGo(volume, said, ready string) *runtimev1alpha1.VolumeAttachment {
	name, uid := "disk", "base"
	if volume == "v2" {
		name, uid = "more", "more"
	}
	g := executionGrant(6, "")
	g.Name, g.Labels[storagev1alpha1.LabelVolumeUID], g.Spec.AssignmentRef.GrantUID = "web.e6."+name, volume, types.UID(uid)
	now := metav1.Now()
	g.DeletionTimestamp = &now
	g.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *execution(6).Spec.HostRef, InstanceUID: "uid-web.e6", MachineEpoch: 6}
	if said != "" {
		g.Annotations = map[string]string{runtimev1alpha1.ReleaseStatementKey(1): said}
	}
	if ready != "" {
		g.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: ready}}
	}
	return g
}

// An epoch that was given up waits for nobody but its own host, whatever ended it. Once that
// let go of every volume and does not know of one whether every write arrived, the cell cuts
// the epoch off: only a Fence ends that. Until then nothing is fenced, as the host may still
// write.
func TestWhenAnUnsureEpochIsCutOff(t *testing.T) {
	const unsure, waitsForHost = runtimev1alpha1.ReasonReleaseUnsure, runtimev1alpha1.ReasonReleaseRequired
	for name, tt := range map[string]struct {
		grants []*runtimev1alpha1.VolumeAttachment
		change func(a *runtimev1alpha1.MachineInstance)
		cut    bool
	}{
		"its disk":                          {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure)}, cut: true},
		"both disks":                        {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure), letGo("v2", "{}", unsure)}, cut: true},
		"nothing said":                      {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", waitsForHost)}},
		"one disk, and the other is silent": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure), letGo("v2", "", waitsForHost)}},
		"one disk, and the other is clean and on its way": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure), letGo("v2", "{}", "")}},
		"its disk, of a VM that ended by itself": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.Release.Reason = runtimev1alpha1.ExecutionTerminated
		}},
		"the Machine is deleted": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance) {
			now := metav1.Now()
			a.Status.Execution.Release, a.DeletionTimestamp = nil, &now
			a.Finalizers = append(a.Finalizers, runtimev1alpha1.FinalizerDelegation)
		}},
		"the Machine is deleted, and nothing is said": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", waitsForHost)}, change: func(a *runtimev1alpha1.MachineInstance) {
			now := metav1.Now()
			a.Status.Execution.Release, a.DeletionTimestamp = nil, &now
			a.Finalizers = append(a.Finalizers, runtimev1alpha1.FinalizerDelegation)
		}},
		"the assignment ends too": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", unsure)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.Release, a.Status.Delegation.Phase = nil, runtimev1alpha1.DelegationPhaseRevoking
		}},
		"the Machine left, and its first disk is asked for last":       {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "{}", ""), letGo("v2", "{}", unsure)}, cut: true, change: left},
		"the Machine left, and its first disk has no word yet":         {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", ""), letGo("v2", "{}", unsure)}, change: left},
		"the Machine left long ago, and its disk is silent":            {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", waitsForHost)}, cut: true, change: leftLongAgo},
		"the Machine left long ago, one disk is unsure and one silent": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", ""), letGo("v2", "{}", unsure)}, cut: true, change: leftLongAgo},
		"the Machine left long ago, its disk is silent, and the assignment ends": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", waitsForHost)}, cut: true, change: func(a *runtimev1alpha1.MachineInstance) {
			leftLongAgo(a)
			a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		}},
		"its disk is silent for long, and no guest waits elsewhere": {grants: []*runtimev1alpha1.VolumeAttachment{letGo("v1", "", waitsForHost)}, change: longAgo},
	} {
		t.Run(name, func(t *testing.T) {
			a := moving()
			objs := []client.Object{a, base(), host(false)}
			for _, g := range tt.grants {
				if g.Labels[storagev1alpha1.LabelVolumeUID] == "v2" {
					objs = append(objs, more(a))
				}
				objs = append(objs, g)
			}
			if tt.change != nil {
				tt.change(a)
			}
			r := reconciler(objs...)
			var got *runtimev1alpha1.MachineInstance
			for range 4 {
				got, _ = pass(t, r)
			}
			fences := &runtimev1alpha1.FenceList{}
			if err := r.List(context.Background(), fences); err != nil {
				t.Fatal(err)
			}
			if e := got.Status.Execution; e.Epoch != 6 || (e.FenceReason != "") != tt.cut || len(fences.Items) > 0 != tt.cut {
				t.Fatalf("record %+v, %d fences: want it cut off: %t", e, len(fences.Items), tt.cut)
			}
			if !tt.cut {
				return
			}
			says := lifecycle.CutOffMessage("h")
			if !got.DeletionTimestamp.IsZero() {
				says = lifecycle.CutOffForGoodMessage("h")
			}
			if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); name == "the Machine is deleted" && (c == nil || c.Status != metav1.ConditionTrue || c.Message != says) {
				t.Errorf("LocalRecovery %+v, want %q", c, says)
			}
			f := fences.Items[0]
			if f.Spec.Reason != runtimev1alpha1.FenceReasonReleaseUnsure || f.Spec.HostExclusionRequired || len(f.Spec.HostAddresses) > 0 || len(f.Spec.Volumes) != len(tt.grants) {
				t.Errorf("fence %+v: want every volume of the epoch in it, and nothing of its host, which is alive", f.Spec)
			}
		})
	}
}

func left(a *runtimev1alpha1.MachineInstance) {
	a.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: "a1", State: runtimev1alpha1.HandoverLeft}
}

func longAgo(a *runtimev1alpha1.MachineInstance) {
	a.Status.Execution.Release.Since = metav1.NewTime(time.Now().Add(-lifecycle.HandoverDeadline))
}

func leftLongAgo(a *runtimev1alpha1.MachineInstance) { left(a); longAgo(a) }

// A guest stands still in another cell. Its old host has some time to say how it let go of
// the disk, and the cell looks again when that is over. An interface has no such limit.
func TestASilentSourceHasUntilTheDeadline(t *testing.T) {
	a, disk := moving(), letGo("v1", "", runtimev1alpha1.ReasonReleaseRequired)
	left(a)
	r := reconciler(a, base(), disk, host(false))
	var got *runtimev1alpha1.MachineInstance
	var res ctrl.Result
	for range 4 {
		got, res = pass(t, r)
	}
	if e := got.Status.Execution; e.FenceReason != "" || res.RequeueAfter <= 0 || res.RequeueAfter > lifecycle.HandoverDeadline {
		t.Fatalf("record %+v, next look after %v: want it soon, and nothing cut off before", e, res.RequeueAfter)
	}
	leftLongAgo(a)
	nic := &grant{Object: &runtimev1alpha1.NetworkAttachment{}}
	s := &state{asg: a}
	if rest, late := s.silent([]*grant{nic}); rest != 0 || late {
		t.Errorf("an interface has %v left, late: %t; want no limit", rest, late)
	}
}

// Nothing of the next epoch is made before the Fence is in effect: not the execution, nor
// a grant. The Machine then goes on at once, and shows what it may have lost.
func TestAnUnsureEpochEndsWithItsFence(t *testing.T) {
	ctx, g := context.Background(), letGo("v1", "{}", runtimev1alpha1.ReasonReleaseUnsure)
	a := moving()
	r := reconciler(a, base(), g, host(false))
	alone := func(when string) {
		t.Helper()
		for range 4 {
			pass(t, r)
		}
		xs, gs := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.List(ctx, xs); err != nil {
			t.Fatal(err)
		}
		if err := r.List(ctx, gs); err != nil {
			t.Fatal(err)
		}
		if len(xs.Items) != 1 || len(gs.Items) != 2 {
			t.Fatalf("%s: %d instances and %d grants, want the assignment, the copy and the old grant", when, len(xs.Items), len(gs.Items))
		}
	}
	alone("no enforcer answered")
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "web.e6"}, f); err != nil {
		t.Fatal(err)
	}
	f.UID, f.Generation = "fence", 1 // as an API server does
	if err := r.Update(ctx, f); err != nil {
		t.Fatal(err)
	}
	f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: f.Spec.Enforcers[0], Phase: runtimev1alpha1.FenceEnforcerFailed, Message: "no quorum", ObservedGeneration: 1}}
	if err := r.Status().Update(ctx, f); err != nil {
		t.Fatal(err)
	}
	alone("the Fence fails")
	got, _ := pass(t, r)
	if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery); c == nil || c.Reason != runtimev1alpha1.ReasonWaitingForFence || !strings.Contains(c.Message, "no quorum") {
		t.Errorf("LocalRecovery %+v, want what the Fence waits for", c)
	}
	f.Status.Enforcers[0] = runtimev1alpha1.FenceEnforcerStatus{Name: f.Spec.Enforcers[0], Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: f.Generation}
	if err := r.Status().Update(ctx, f); err != nil {
		t.Fatal(err)
	}
	// The provider lets the old grant go once the backend cut it off.
	if err := r.Get(ctx, client.ObjectKeyFromObject(g), g); err != nil {
		t.Fatal(err)
	}
	g.Finalizers = slices.DeleteFunc(g.Finalizers, func(f string) bool { return f == storagev1alpha1.FinalizerVolumeProvider })
	if err := r.Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		got, _ = pass(t, r)
	}
	if e := got.Status.Execution; e.Epoch != 7 || e.Previous == nil || e.Previous.Reason != runtimev1alpha1.ExecutionMigration || e.Previous.HostRef == nil || e.Previous.HostRef.Name != "h" {
		t.Fatalf("record %+v, previous %+v: want epoch 7, after a move from host h", e, e.Previous)
	}
	c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonReleaseUnsure || c.Message != lifecycle.CutOffMessage("h") {
		t.Errorf("LocalRecovery %+v, want it to say what may be lost", c)
	}
	if err := r.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "web.e7"}, &runtimev1alpha1.MachineInstance{}); err != nil {
		t.Errorf("the next execution: %v", err)
	}
}

// After a live migration that did not bring the guest's memory along, the Machine goes on
// where it moved to, if it can, and shows why it started again.
func TestAGuestWithoutItsMemoryStartsAgainWhereItIs(t *testing.T) {
	a, x, g := assignment(6), execution(6), readyGrant(6)
	a.Status.Execution.HostRef = x.Spec.HostRef
	a.Status.Execution.Previous = &runtimev1alpha1.ExecutionEnd{Reason: runtimev1alpha1.ExecutionMigration, HostRef: &runtimev1alpha1.HostReference{Name: "old", UID: "uid-old", Generation: "x"}, EndedAt: metav1.Now(), AdvancedAt: metav1.Now()}
	x.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: string(lifecycle.EndingMemoryDropped)}}
	g.Finalizers = nil
	r := reconciler(a, base(), x, host(false))
	var got *runtimev1alpha1.MachineInstance
	for range 8 {
		got, _ = pass(t, r)
	}
	if e := got.Status.Execution; e.Epoch != 7 || e.Previous.Reason != runtimev1alpha1.ExecutionMemoryDropped {
		t.Fatalf("record %+v, previous %+v: want epoch 7", e, e.Previous)
	}
	next := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, next); err != nil {
		t.Fatal(err)
	}
	if next.Spec.TargetHostRef == nil || next.Spec.TargetHostRef.Name != "h" || next.Spec.HostRef != nil {
		t.Errorf("the next execution asks for %+v, want host h, and is bound by the scheduler", next.Spec.TargetHostRef)
	}
	c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonMemoryDropped || c.Message != lifecycle.NotLiveMessage("old", "h") {
		t.Errorf("LocalRecovery %+v, want it to say what may be lost", c)
	}
}

// The source of a live migration still has its disk, but the provider cut it off as the
// target took over. The cell gives up all that this epoch had, and does not wait for the
// host to let the execution go. Without the provider's word it waits.
func TestASourceCutOffAtTheHandoverIsNotWaitedFor(t *testing.T) {
	for name, cut := range map[string]bool{"it was cut off": true, "its host may still say how it let go": false} {
		t.Run(name, func(t *testing.T) {
			old, disk := execution(6), executionGrant(6, "base")
			now := metav1.Now()
			old.DeletionTimestamp, old.Finalizers = &now, []string{runtimev1alpha1.FinalizerComputelet}
			old.Status.State = runtimev1alpha1.InstanceStateStopped // and not powered off
			disk.Finalizers = append(disk.Finalizers, runtimev1alpha1.FinalizerComputelet)
			if cut {
				disk.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonReleaseUnsure}}
			}
			nic := &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled("web.e6.eth0", 6), Spec: runtimev1alpha1.NetworkAttachmentSpec{
				InstanceName: "web.e6", InstanceUID: "uid-web.e6", Interface: "eth0", Epoch: 6, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"},
				AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: "net-base"}}}
			nic.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider}
			old.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: nic.Name}}
			r := reconciler(assignment(7), base(), old, disk, nic, execution(7), readyGrant(7), host(false))
			for range 4 {
				pass(t, r)
			}
			for _, g := range []client.Object{disk, nic} {
				if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), g); err != nil {
					t.Fatal(err)
				}
				if got := !g.GetDeletionTimestamp().IsZero(); got != cut {
					t.Errorf("%s is given up: %t, want %t", g.GetName(), got, cut)
				}
			}
		})
	}
}
