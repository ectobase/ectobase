// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/testenv"
)

// The assignment web.e5 (central UID c-asg) with the volume v1, whose base
// grant is at epoch 7, and the interface eth0 of evpn; its execution is e8,
// the third.
const delegatedK = 3

func assignmentCopy(change func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	a := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "cell-asg", Generation: 4, Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-asg"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 5, Role: runtimev1alpha1.RoleAssignment,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}},
			Volumes:    []runtimev1alpha1.InstanceVolume{{Name: "disk", AttachmentName: "web.e5.disk"}}},
		Status: runtimev1alpha1.MachineInstanceStatus{
			Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseActive},
			Execution: &runtimev1alpha1.InstanceExecution{Epoch: 5 + delegatedK, Subjects: &runtimev1alpha1.DelegatedSubjects{
				Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 7 + delegatedK}},
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}}},
		},
	}
	if change != nil {
		change(a)
	}
	return a
}

func baseDisk() *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5.disk", UID: "cell-disk",
			Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-disk", storagev1alpha1.LabelVolumeUID: "v1", storagev1alpha1.LabelVolumePool: "ssd"}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e5", InstanceUID: "c-asg", Epoch: 7,
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 7 + runtimev1alpha1.DelegatedEpochs}}}
}

func baseEth0() *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5.eth0", UID: "cell-eth0", Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "c-eth0"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "c-asg", Interface: "eth0", Epoch: 5,
			PluginRef:  &runtimev1alpha1.NetworkPluginReference{Name: "evpn"},
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 5 + runtimev1alpha1.DelegatedEpochs}}}
}

// execution is an execution of the assignment uid at epoch.
func execution(name, uid string, epoch int64) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("cell-" + name), Generation: 2},
		Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: epoch, Role: runtimev1alpha1.RoleExecution,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: types.UID(uid)}}}
}

func fakeCell(objs ...client.Object) client.WithWatch {
	return crfake.NewClientBuilder().WithScheme(testenv.Scheme()).WithObjects(objs...).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.NetworkAttachment{}).Build()
}

// TestCellLetGo: the copy of a base grant goes only once nothing in the cell
// can be, or come to be, of it: not by the assignment's spec, not by its
// record, not by a grant of an execution.
func TestCellLetGo(t *testing.T) {
	type change = func(*runtimev1alpha1.MachineInstance)
	noSpec := func(a *runtimev1alpha1.MachineInstance) { a.Spec.Volumes, a.Spec.Interfaces = nil, nil }
	noRecord := func(a *runtimev1alpha1.MachineInstance) { a.Status.Execution.Subjects = nil }
	deleting := func(a *runtimev1alpha1.MachineInstance) {
		a.DeletionTimestamp, a.Finalizers = &metav1.Time{Time: time.Now()}, []string{runtimev1alpha1.FinalizerDelegation}
	}
	both := func(cs ...change) change {
		return func(a *runtimev1alpha1.MachineInstance) {
			for _, c := range cs {
				c(a)
			}
		}
	}
	diskOf := func(grantUID string) client.Object {
		return &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8.disk"},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e8", AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: types.UID(grantUID)}}}
	}
	eth0Of := func(grantUID string) client.Object {
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8.eth0"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e8", AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: types.UID(grantUID)}}}
	}
	// ending is a grant of a lost host's that is being deleted, with what else holds it.
	ending := func(g client.Object, more ...string) client.Object {
		g.SetDeletionTimestamp(&metav1.Time{Time: time.Now()})
		g.SetFinalizers(append(more, runtimev1alpha1.FinalizerComputelet))
		return g
	}
	for _, tt := range []struct {
		name string
		asg  *runtimev1alpha1.MachineInstance // nil: gone
		more []client.Object
		want bool
	}{
		{"running", assignmentCopy(nil), nil, false},
		{"still in the spec, not recorded yet", assignmentCopy(noRecord), nil, false},
		{"out of the spec, still recorded", assignmentCopy(noSpec), nil, false},
		{"out of both", assignmentCopy(both(noSpec, noRecord)), nil, true},
		{"out of both, held by an execution's grants", assignmentCopy(both(noSpec, noRecord)), []client.Object{diskOf("c-disk"), eth0Of("c-eth0")}, false},
		{"record empty, grants not released yet", assignmentCopy(both(deleting, noRecord)), []client.Object{
			ending(diskOf("c-disk"), storagev1alpha1.FinalizerVolumeProvider), ending(eth0Of("c-eth0"), runtimev1alpha1.FinalizerNetworkProvider)}, false},
		{"record empty, grants released, and a lost host holds them", assignmentCopy(both(deleting, noRecord)), []client.Object{
			ending(diskOf("c-disk")), ending(eth0Of("c-eth0"))}, true},
		{"still recorded, grants released", assignmentCopy(deleting), []client.Object{ending(diskOf("c-disk")), ending(eth0Of("c-eth0"))}, false},
		{"out of both, grants of the bases that followed", assignmentCopy(both(noSpec, noRecord)), []client.Object{diskOf("c-disk-2"), eth0Of("c-eth0-2")}, true},
		{"out of the spec, entries of other subjects", assignmentCopy(both(noSpec, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.Subjects.Volumes[0].UpToEpoch = 2000 + delegatedK // the same volume, at a later range
			a.Status.Execution.Subjects.Plugins[0].Interfaces = []string{"eth1"}
		})), nil, true},
		{"out of the spec, eth0 of another plugin", assignmentCopy(both(noSpec, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.Subjects.Volumes = nil
			a.Status.Execution.Subjects.Plugins[0].Plugin = "ovn"
		})), nil, true},
		{"never run", assignmentCopy(both(noSpec, func(a *runtimev1alpha1.MachineInstance) { a.Status.Execution = nil })), nil, true},
		{"the copy being deleted, still recorded", assignmentCopy(deleting), nil, false},
		{"the copy being deleted, record empty", assignmentCopy(both(deleting, noRecord)), nil, true},
		{"revoking, still recorded", assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		}), nil, false},
		{"revoking, record empty", assignmentCopy(both(noRecord, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		})), nil, true},
		{"the copy gone", nil, nil, true},
		{"the copy gone, held by an execution's grants", nil, []client.Object{diskOf("c-disk"), eth0Of("c-eth0")}, false},
		{"another assignment under its name", assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
			a.Labels[runtimev1alpha1.LabelCentralUID] = "c-asg-2"
		}), nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objs := tt.more
			if tt.asg != nil {
				objs = append(objs, tt.asg)
			}
			r := &broker.Reconciler{PoolReader: fakeCell(objs...)}
			for _, base := range []client.Object{baseDisk(), baseEth0()} {
				if got, err := r.CellLetGo(context.Background(), base); err != nil || got != tt.want {
					t.Errorf("%s: %v, %v, want %v", base.GetName(), got, err, tt.want)
				}
			}
		})
	}
}

// TestDeliverPhase: the phase alone, on the version it read, never back.
func TestDeliverPhase(t *testing.T) {
	ctx := context.Background()
	original := func(uid types.UID, phase runtimev1alpha1.DelegationPhase) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: uid},
			Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: phase,
				RevokeReason: runtimev1alpha1.FenceReasonCellLost, Subjects: &runtimev1alpha1.DelegatedSubjects{Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v1"}}}}}}
	}
	for _, tt := range []struct {
		name            string
		uid             types.UID
		has, phase, got runtimev1alpha1.DelegationPhase
		races           int
	}{
		{name: "the first", uid: "c-asg", phase: runtimev1alpha1.DelegationPhaseActive, got: runtimev1alpha1.DelegationPhaseActive},
		{name: "skipping one", uid: "c-asg", has: runtimev1alpha1.DelegationPhaseActive, phase: runtimev1alpha1.DelegationPhaseRevoked, got: runtimev1alpha1.DelegationPhaseRevoked},
		{name: "the record written in between", uid: "c-asg", has: runtimev1alpha1.DelegationPhaseActive, phase: runtimev1alpha1.DelegationPhaseRevoking,
			got: runtimev1alpha1.DelegationPhaseRevoking, races: 2},
		{name: "an earlier one", uid: "c-asg", has: runtimev1alpha1.DelegationPhaseRevoking, phase: runtimev1alpha1.DelegationPhaseActive, got: runtimev1alpha1.DelegationPhaseRevoking},
		{name: "another assignment's", uid: "c-asg-2", has: runtimev1alpha1.DelegationPhaseActive, phase: runtimev1alpha1.DelegationPhaseRevoking, got: runtimev1alpha1.DelegationPhaseActive},
	} {
		t.Run(tt.name, func(t *testing.T) {
			races := tt.races
			cell := interceptor.NewClient(fakeCell(assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
				a.Status.Delegation = nil
				if tt.has != "" {
					a.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: tt.has}
				}
			})), interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if obj.GetResourceVersion() == "" {
					t.Error("the phase is written without the version it was read at")
				}
				if races > 0 {
					races--
					live := &runtimev1alpha1.MachineInstance{}
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
						return err
					}
					live.Status.Execution.Epoch++
					if err := c.Status().Update(ctx, live); err != nil {
						return err
					}
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			}})
			r := &broker.Reconciler{Pool: cell, PoolReader: cell}
			if err := r.DeliverPhase(ctx, original(tt.uid, tt.phase)); err != nil {
				t.Fatal(err)
			}
			got := &runtimev1alpha1.MachineInstance{}
			if err := cell.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "web.e5"}, got); err != nil {
				t.Fatal(err)
			}
			if d := got.Status.Delegation; d.Phase != tt.got || d.RevokeReason != "" || d.Subjects != nil {
				t.Errorf("the copy's delegation is %+v, want %s alone", d, tt.got)
			}
			if want := int64(5 + delegatedK + tt.races); got.Status.Execution.Epoch != want {
				t.Errorf("the cell's record is at %d, want its own latest, %d", got.Status.Execution.Epoch, want)
			}
		})
	}
}

// TestAssignmentStatus: central's assignment shows the execution the cell
// runs, and the cell's word on its range; never the cell's record.
func TestAssignmentStatus(t *testing.T) {
	now := metav1.NewTime(time.Unix(1000, 0))
	host := func(n string) *runtimev1alpha1.HostReference {
		return &runtimev1alpha1.HostReference{Name: n, UID: types.UID("u-" + n), Generation: "x"}
	}
	cond := func(typ string, status metav1.ConditionStatus, generation int64) metav1.Condition {
		return metav1.Condition{Type: typ, Status: status, Reason: "R", ObservedGeneration: generation, LastTransitionTime: now}
	}
	const (
		ready, scheduled = runtimev1alpha1.ConditionReady, runtimev1alpha1.ConditionHostScheduled
		epochs, recovery = runtimev1alpha1.ConditionLocalEpochsAvailable, runtimev1alpha1.ConditionLocalRecovery
		moves            = runtimev1alpha1.ConditionMigrationRequested
	)
	delivered := cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, 6)
	delivered.Reason, delivered.Message = runtimev1alpha1.ReasonDelivered, "delivered to its pool cluster"
	// central shows execution 7, Running and Ready on h1.
	central := func(change func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		c := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "c-asg", ResourceVersion: "9", Generation: 6},
			Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleAssignment, Epoch: 5},
			Status: runtimev1alpha1.MachineInstanceStatus{Host: "h1", State: runtimev1alpha1.InstanceStateRunning, HostRef: host("h1"), HostAddresses: []string{"10.0.0.1"},
				Execution: &runtimev1alpha1.InstanceExecution{Epoch: 7, HostRef: host("h1")},
				Conditions: []metav1.Condition{delivered, cond(ready, metav1.ConditionTrue, 6),
					cond(recovery, metav1.ConditionFalse, 6)}}}
		if change != nil {
			change(c)
		}
		return c
	}
	runs := func(epoch int64, change func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		x := execution("x", "c-asg", epoch)
		if change != nil {
			change(x)
		}
		return x
	}
	copied := func(epoch int64, change func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		return assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.Epoch, a.Status.Execution.HostRef = epoch, host("h1")
			a.Status.Execution.FenceReason = runtimev1alpha1.FenceReasonHostLost
			if change != nil {
				change(a)
			}
		})
	}
	for _, tt := range []struct {
		name         string
		central      *runtimev1alpha1.MachineInstance
		copied, runs *runtimev1alpha1.MachineInstance
		facts        *broker.HostFacts
		unchanged    bool
		epoch        int64
		host         string
		state        runtimev1alpha1.InstanceState
		addresses    []string
		conditions   map[string]metav1.ConditionStatus
	}{
		{name: "the copy not known: as central shows it", central: central(nil), unchanged: true},
		{name: "the next execution, not bound yet: nothing of the last but its host's addresses", central: central(nil),
			copied: copied(8, nil), runs: runs(8, nil), epoch: 8, addresses: []string{"10.0.0.1"}, conditions: map[string]metav1.ConditionStatus{}},
		{name: "the next execution, running", central: central(nil), copied: copied(8, nil), runs: runs(8, func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Host, x.Status.State = "h2", runtimev1alpha1.InstanceStateRunning
			x.Status.Conditions = []metav1.Condition{cond(ready, metav1.ConditionTrue, 2), cond(scheduled, metav1.ConditionTrue, 1),
				// What the cell does itself is no request to central.
				cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, 2), cond(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, 2)}
		}), facts: &broker.HostFacts{Addresses: []string{"10.0.0.2"}, Ref: host("h2")}, epoch: 8, host: "h2", state: runtimev1alpha1.InstanceStateRunning,
			addresses: []string{"10.0.0.2"}, conditions: map[string]metav1.ConditionStatus{ready: metav1.ConditionTrue}},
		{name: "the same execution, its Ready of an earlier spec: central's stays", central: central(nil), copied: copied(7, nil), runs: runs(7, func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Host, x.Status.State = "h1", runtimev1alpha1.InstanceStateStopped
			x.Status.Conditions = []metav1.Condition{cond(ready, metav1.ConditionFalse, 1)}
		}), epoch: 7, host: "h1", state: runtimev1alpha1.InstanceStateStopped, addresses: []string{"10.0.0.1"}, conditions: map[string]metav1.ConditionStatus{ready: metav1.ConditionTrue}},
		{name: "the cell's own conditions, whatever spec they saw", central: central(nil), copied: copied(7, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Conditions = []metav1.Condition{cond(epochs, metav1.ConditionTrue, 0), cond(recovery, metav1.ConditionFalse, 4), cond(ready, metav1.ConditionFalse, 4)}
		}), runs: runs(7, nil), epoch: 7, addresses: []string{"10.0.0.1"},
			conditions: map[string]metav1.ConditionStatus{ready: metav1.ConditionTrue, epochs: metav1.ConditionTrue, recovery: metav1.ConditionFalse}},
		{name: "the cell has no place for it", central: central(nil), copied: copied(7, func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Conditions = []metav1.Condition{cond(recovery, metav1.ConditionFalse, 0), cond(moves, metav1.ConditionTrue, 0)}
		}), runs: runs(7, nil), epoch: 7, addresses: []string{"10.0.0.1"},
			conditions: map[string]metav1.ConditionStatus{ready: metav1.ConditionTrue, recovery: metav1.ConditionFalse, moves: metav1.ConditionTrue}},
		{name: "it has one again", central: central(func(c *runtimev1alpha1.MachineInstance) {
			c.Status.Conditions = append(c.Status.Conditions, cond(moves, metav1.ConditionTrue, 6))
		}), copied: copied(7, nil), runs: runs(7, nil), epoch: 7, addresses: []string{"10.0.0.1"}, conditions: map[string]metav1.ConditionStatus{ready: metav1.ConditionTrue}},
		{name: "a cell that came back with an older record", central: central(nil), copied: copied(6, nil), runs: runs(6, func(x *runtimev1alpha1.MachineInstance) {
			x.Status.Host = "h1"
		}), epoch: 7, host: "h1", addresses: []string{"10.0.0.1"}, conditions: map[string]metav1.ConditionStatus{}},
		{name: "a cell that came back without one", central: central(nil), copied: copied(6, func(a *runtimev1alpha1.MachineInstance) { a.Status.Execution = nil }),
			epoch: 7, addresses: []string{"10.0.0.1"}, conditions: map[string]metav1.ConditionStatus{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			obj := broker.AssignmentStatus(tt.central, tt.copied, tt.runs, tt.facts, now)
			if (obj == nil) != tt.unchanged {
				t.Fatalf("apply %v, unchanged %v", obj, tt.unchanged)
			}
			if obj == nil {
				return
			}
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			got := &runtimev1alpha1.MachineInstance{}
			if err := json.Unmarshal(raw, got); err != nil {
				t.Fatal(err)
			}
			s := got.Status
			if got.ResourceVersion != "9" || got.UID != "c-asg" {
				t.Errorf("not guarded: %+v", got.ObjectMeta)
			}
			if e := s.Execution; e == nil || e.Epoch != tt.epoch || e.FenceReason != "" || e.Subjects != nil || s.Delegation != nil {
				t.Errorf("execution %+v, delegation %+v, want epoch %d alone", e, s.Delegation, tt.epoch)
			}
			if s.Host != tt.host || s.State != tt.state {
				t.Errorf("host %q state %q, want %q %q", s.Host, s.State, tt.host, tt.state)
			}
			if len(s.HostAddresses) != 1 || s.HostAddresses[0] != tt.addresses[0] || s.HostRef == nil {
				t.Errorf("addresses %v of %v, want %v", s.HostAddresses, s.HostRef, tt.addresses)
			}
			tt.conditions[runtimev1alpha1.ConditionDelivered] = metav1.ConditionTrue
			for typ, status := range tt.conditions {
				if c := meta.FindStatusCondition(s.Conditions, typ); c == nil || c.Status != status {
					t.Errorf("condition %s: %+v, want %s", typ, c, status)
				}
			}
			if len(s.Conditions) != len(tt.conditions) {
				t.Errorf("conditions %+v, want %v", s.Conditions, tt.conditions)
			}
		})
	}
}

// TestReadyFollowsThePower: central takes a guest for stopped by its state, with
// Ready of the generation that powers it off (instance.GuestStopped). A state that
// the execution had before that order reached it is of no such generation, also a
// Stopped, which a guest shows as well whose host could not power it on again.
func TestReadyFollowsThePower(t *testing.T) {
	const off, on = runtimev1alpha1.PowerOff, runtimev1alpha1.PowerOn
	now := metav1.Now()
	ready := func(generation int64) []metav1.Condition {
		return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "R", ObservedGeneration: generation, LastTransitionTime: now}}
	}
	for name, tt := range map[string]struct {
		central, copied, runs runtimev1alpha1.Power
		shown, seen           int64 // Ready's generation in central, and on the execution (at 2)
		want                  int64
		stopped               bool
	}{
		"off, everywhere":                              {central: off, copied: off, runs: off, shown: 5, seen: 2, want: 6, stopped: true},
		"the order is not in the cell yet":             {central: off, copied: on, runs: on, shown: 5, seen: 2, want: 5},
		"the execution has no order yet":               {central: off, copied: off, runs: on, shown: 5, seen: 2, want: 5},
		"the host has not seen the order yet":          {central: off, copied: off, runs: off, shown: 5, seen: 1, want: 5},
		"no word of it in central, and no order there": {central: off, copied: on, runs: on, seen: 2, want: 0},
		"to be on": {central: on, copied: on, runs: on, shown: 5, seen: 2, want: 6},
		"to be on again, the execution still off": {central: on, copied: off, runs: off, shown: 5, seen: 2, want: 5},
	} {
		t.Run(name, func(t *testing.T) {
			central := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "c-asg", Generation: 6},
				Spec:   runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleAssignment, Epoch: 5, Power: tt.central},
				Status: runtimev1alpha1.MachineInstanceStatus{Execution: &runtimev1alpha1.InstanceExecution{Epoch: 7}}}
			if tt.shown != 0 {
				central.Status.Conditions = ready(tt.shown)
			}
			copied := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) { a.Spec.Power, a.Status.Execution.Epoch = tt.copied, 7 })
			x := execution("x", "c-asg", 7)
			x.Spec.Power, x.Status.State, x.Status.Conditions = tt.runs, runtimev1alpha1.InstanceStateStopped, ready(tt.seen)
			raw, err := json.Marshal(broker.AssignmentStatus(central, copied, x, nil, now))
			if err != nil {
				t.Fatal(err)
			}
			got := central.DeepCopy()
			got.Status = runtimev1alpha1.MachineInstanceStatus{}
			if err := json.Unmarshal(raw, got); err != nil {
				t.Fatal(err)
			}
			got.Generation = central.Generation
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionReady)
			if c == nil || c.ObservedGeneration != tt.want {
				t.Errorf("Ready %+v, want it of generation %d", c, tt.want)
			}
			got.Spec.Power = tt.central
			if stopped := instance.GuestStopped(got); stopped != tt.stopped {
				t.Errorf("central takes it for stopped: %t, want %t", stopped, tt.stopped)
			}
		})
	}
}

// TestExecutionsAreNoCopies: an execution and its grants are left alone,
// whether central has nothing under their names or something of its own.
func TestExecutionsAreNoCopies(t *testing.T) {
	ctx := context.Background()
	x := execution("web.e8", "c-asg", 8)
	disk := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8.disk"},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "web.e8", InstanceUID: x.UID, Epoch: 10,
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: "c-disk"}}}
	eth0 := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8.eth0"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e8", InstanceUID: x.UID, Interface: "eth0", Epoch: 8,
			AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: "c-eth0"}}}
	ref := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
	theirs := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8", UID: "c-other", Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 8, Role: runtimev1alpha1.RoleActive, CellRef: ref}}
	formerly := theirs.DeepCopy()
	formerly.UID, formerly.Labels = "cell-other", map[string]string{runtimev1alpha1.LabelCentralUID: "c-other"}
	for _, tt := range []struct {
		name    string
		central []client.Object
		cell    []client.Object
	}{
		{"nothing in central", nil, []client.Object{x, disk, eth0}},
		{"an instance of the name in central", []client.Object{theirs}, []client.Object{x, disk, eth0}},
		{"its grants alone are left, beside the copy of an instance that is gone", nil, []client.Object{disk, eth0, formerly}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			central := fakeCell(tt.central...)
			var objs []client.Object
			for _, o := range tt.cell {
				objs = append(objs, o.DeepCopyObject().(client.Object))
			}
			cell := fakeCell(objs...)
			before := map[string]string{}
			for _, o := range objs {
				if err := cell.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
					t.Fatal(err)
				}
				before[o.GetName()] = o.GetResourceVersion()
			}
			r := &broker.Reconciler{Central: central, CentralReader: central, Pool: cell, PoolReader: cell, CellName: "cell-a"}
			for _, n := range []string{"web.e8", "web.e5"} {
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: n}}); err != nil {
					t.Fatal(err)
				}
			}
			for _, o := range objs {
				if o.GetUID() == formerly.UID {
					if err := cell.Get(ctx, client.ObjectKeyFromObject(o), o); !apierrors.IsNotFound(err) {
						t.Errorf("the copy is not deleted: %v", err)
					}
					continue
				}
				if err := cell.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil || o.GetResourceVersion() != before[o.GetName()] {
					t.Errorf("%s was touched: %v", o.GetName(), err)
				}
			}
		})
	}
}

// TestPhaseFollowsTheGrants: the cell is told Active, and may start, only once
// it has the copy of every grant the assignment names: here an earlier grant's
// copy still has the name of one.
func TestPhaseFollowsTheGrants(t *testing.T) {
	ctx := context.Background()
	ref := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
	original := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
		a.UID, a.Labels, a.Spec.CellRef, a.Status.Execution = "c-asg", map[string]string{runtimev1alpha1.LabelCell: "cell-a"}, ref, nil
	})
	disk, eth0 := baseDisk(), baseEth0()
	disk.UID, eth0.UID, disk.Spec.CellRef, eth0.Spec.CellRef = "c-disk", "c-eth0", ref, ref
	disk.Status.Phase, eth0.Status.Phase = runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady
	central := fakeCell(original, disk, eth0)
	copied := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) { a.Status = runtimev1alpha1.MachineInstanceStatus{} })
	earlier := baseEth0()
	earlier.UID, earlier.Labels[runtimev1alpha1.LabelCentralUID], earlier.Spec.InstanceUID = "cell-eth0-1", "c-eth0-1", "c-asg-1"
	earlier.Finalizers = []string{"test.ectobase.dev/held"}
	// The fake gives no UID to what it creates: the copies of the grants are here.
	owned := []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: "web.e5", UID: copied.UID, Controller: ptr.To(true)}}
	diskCopy, eth0Copy := baseDisk(), baseEth0()
	diskCopy.OwnerReferences, eth0Copy.OwnerReferences = owned, owned
	cell := fakeCell(copied, earlier, diskCopy)
	r := &broker.Reconciler{Central: central, CentralReader: central, Pool: cell, PoolReader: cell, CellName: "cell-a"}
	phase := func() runtimev1alpha1.DelegationPhase {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(original)}); err != nil {
			t.Fatal(err)
		}
		if err := cell.Get(ctx, client.ObjectKeyFromObject(copied), copied); err != nil {
			t.Fatal(err)
		}
		if copied.Status.Delegation == nil {
			return ""
		}
		return copied.Status.Delegation.Phase
	}
	if got := phase(); got != "" {
		t.Errorf("the phase is %s while the copy of eth0 is an earlier grant's", got)
	}
	if err := cell.Get(ctx, client.ObjectKeyFromObject(earlier), earlier); err != nil || earlier.DeletionTimestamp.IsZero() {
		t.Fatalf("the earlier copy is not on its way out: %v", err)
	}
	earlier.Finalizers = nil
	if err := cell.Update(ctx, earlier); err != nil {
		t.Fatal(err)
	}
	if err := cell.Create(ctx, eth0Copy); err != nil {
		t.Fatal(err)
	}
	if got := phase(); got != runtimev1alpha1.DelegationPhaseActive {
		t.Errorf("the phase is %q with every grant there, want Active", got)
	}
}

// TestAnswerWithoutACopy: an order to end a host's generation whose copy is gone from
// the cell is answered by the broker, only for the generation that the instance was
// bound to, and only once that is over.
func TestAnswerWithoutACopy(t *testing.T) {
	ctx := context.Background()
	host := func(uid types.UID, generation string) *runtimev1alpha1.Host {
		return &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: uid},
			Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: generation, BootID: "b"}}}
	}
	for _, tt := range []struct {
		name, order string
		host        *runtimev1alpha1.Host
		want        string
	}{
		{"the Host is gone", "x", nil, "x"},
		{"the Host was made anew", "x", host("a-uid-2", "y"), "x"},
		{"the host works under it: it let go before the copy went", "x", host("a-uid", "x"), ""},
		{"no order", "", nil, ""},
		{"an order for an earlier binding", "w", nil, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ref := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
			original := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
				a.UID, a.Spec.CellRef = "c-asg", ref
				a.Labels = map[string]string{runtimev1alpha1.LabelCell: "cell-a"}
				if tt.order != "" {
					a.Labels[runtimev1alpha1.LabelEndHostGeneration] = tt.order
				}
				a.Finalizers = []string{runtimev1alpha1.FinalizerBroker, "test.ectobase.dev/held"}
				a.DeletionTimestamp = &metav1.Time{Time: time.Now()} // so that no copy is made anew
				a.Status.Execution.HostRef = &runtimev1alpha1.HostReference{Name: "a", UID: "a-uid", Generation: "x"}
			})
			central := fakeCell(original)
			var hosts []client.Object
			if tt.host != nil {
				hosts = append(hosts, tt.host)
			}
			cell := fakeCell(hosts...)
			r := &broker.Reconciler{Central: central, CentralReader: central, Pool: cell, PoolReader: cell, CellName: "cell-a"}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(original)}); err != nil {
				t.Fatal(err)
			}
			got := &runtimev1alpha1.MachineInstance{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(original), got); err != nil {
				t.Fatal(err)
			}
			if got.Status.EndedHostGeneration != tt.want {
				t.Errorf("answered %q, want %q", got.Status.EndedHostGeneration, tt.want)
			}
		})
	}
}

// TestAnOrderReachesACopyBeingDeleted: central orders the end of a lost host's
// generation also for an instance that it is deleting, whose copy it syncs no more.
func TestAnOrderReachesACopyBeingDeleted(t *testing.T) {
	ctx := context.Background()
	deleting := func(a *runtimev1alpha1.MachineInstance, finalizers ...string) {
		a.DeletionTimestamp, a.Finalizers = &metav1.Time{Time: time.Now()}, finalizers
	}
	original := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
		a.UID, a.Spec.CellRef = "c-asg", &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
		a.Labels = map[string]string{runtimev1alpha1.LabelCell: "cell-a", runtimev1alpha1.LabelEndHostGeneration: "x"}
		deleting(a, runtimev1alpha1.FinalizerBroker)
	})
	copied := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) { deleting(a, runtimev1alpha1.FinalizerDelegation) })
	central, cell := fakeCell(original), fakeCell(copied)
	r := &broker.Reconciler{Central: central, CentralReader: central, Pool: cell, PoolReader: cell, CellName: "cell-a"}
	order := func() string {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(original)}); err != nil {
			t.Fatal(err)
		}
		if err := cell.Get(ctx, client.ObjectKeyFromObject(copied), copied); err != nil {
			t.Fatal(err)
		}
		return copied.Labels[runtimev1alpha1.LabelEndHostGeneration]
	}
	if got := order(); got != "x" {
		t.Errorf("the copy's order is %q, want central's", got)
	}
	// Central takes it back when the host is back (13.17.12).
	if err := central.Get(ctx, client.ObjectKeyFromObject(original), original); err != nil {
		t.Fatal(err)
	}
	delete(original.Labels, runtimev1alpha1.LabelEndHostGeneration)
	if err := central.Update(ctx, original); err != nil {
		t.Fatal(err)
	}
	if got := order(); got != "" {
		t.Errorf("the copy still has the order %q that central took back", got)
	}
}

// TestALostHostHoldsNoBaseGrant: the assignment ends, and a lost host cannot take its
// finalizer off the execution's grant. Central gets its base grant back as soon as the
// provider released that one, and with it whoever has the Machine next; not before.
func TestALostHostHoldsNoBaseGrant(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name       string
		deleting   bool
		finalizers []string
		want       bool
	}{
		{"released by its provider", true, []string{runtimev1alpha1.FinalizerComputelet}, true},
		{"not released yet", true, []string{runtimev1alpha1.FinalizerComputelet, runtimev1alpha1.FinalizerNetworkProvider}, false},
		{"not being deleted, before its provider ever saw it", false, []string{runtimev1alpha1.FinalizerComputelet}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := &metav1.Time{Time: time.Now()}
			original, copied := baseEth0(), baseEth0()
			original.UID, original.DeletionTimestamp, original.Finalizers = "c-eth0", now, []string{runtimev1alpha1.FinalizerBroker}
			original.Labels = map[string]string{runtimev1alpha1.LabelCell: "cell-a"}
			asg := assignmentCopy(func(a *runtimev1alpha1.MachineInstance) {
				a.DeletionTimestamp, a.Finalizers, a.Status.Execution.Subjects = now, []string{runtimev1alpha1.FinalizerDelegation}, nil
			})
			held := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e8.eth0", Finalizers: tt.finalizers},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e8", Interface: "eth0", Epoch: 8,
					AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-asg", GrantUID: "c-eth0"}}}
			if tt.deleting {
				held.DeletionTimestamp = now
			}
			central, cell := fakeCell(original), fakeCell(copied, asg, held)
			r := &broker.Reconciler{Central: central, CentralReader: central, Pool: cell, PoolReader: cell, CellName: "cell-a"}
			for range 3 { // the copy goes first, then central's hold on the original
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: "web.e5"}}); err != nil {
					t.Fatal(err)
				}
			}
			for what, err := range map[string]error{
				"the copy of the base grant": cell.Get(ctx, client.ObjectKeyFromObject(copied), copied),
				"central's base grant":       central.Get(ctx, client.ObjectKeyFromObject(original), original),
			} {
				if gone := apierrors.IsNotFound(err); gone != tt.want {
					t.Errorf("%s is gone: %v (%v), want %v", what, gone, err, tt.want)
				}
			}
			if err := cell.Get(ctx, client.ObjectKeyFromObject(held), held); err != nil {
				t.Errorf("the lost host's hold on the execution's grant: %v", err)
			}
		})
	}
}
