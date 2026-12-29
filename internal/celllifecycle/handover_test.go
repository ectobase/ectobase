// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

const there = "tcp://there:1"

// sending is web's assignment, ordered to send its guest there, and handed is the state it
// recorded, "" for none.
func sending(handed runtimev1alpha1.HandoverState) *runtimev1alpha1.MachineInstance {
	a := assignment(7)
	a.Status.Execution.HostRef = execution(7).Spec.HostRef
	a.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: there, AttemptID: "a1"}
	if handed != "" {
		a.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: "a1", State: handed, Endpoint: there}
	}
	return a
}

// guest is the execution 7 of it, running, with what its host says of the migration.
func guest(phase runtimev1alpha1.InstanceMigrationPhase) *runtimev1alpha1.MachineInstance {
	x := execution(7)
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Status.State = runtimev1alpha1.InstanceStateRunning
	if phase != "" {
		x.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: there, AttemptID: "a1"}
		x.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: there, AttemptID: "a1", Phase: phase, Durable: true, Message: "its host's word"}
	}
	return x
}

func TestAnOrderToSendTheGuest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		a      func(*runtimev1alpha1.MachineInstance)
		x      func(*runtimev1alpha1.MachineInstance)
		state  runtimev1alpha1.HandoverState
		saying string
	}{
		{name: "is followed", state: runtimev1alpha1.HandoverSending},
		{name: "that was taken back is not", a: func(a *runtimev1alpha1.MachineInstance) { a.Spec.Migration.Withdrawn = true }, state: runtimev1alpha1.HandoverStayed, saying: "taken back"},
		{name: "without a running guest is not", x: func(x *runtimev1alpha1.MachineInstance) { x.Status.State = runtimev1alpha1.InstanceStateStopped }, state: runtimev1alpha1.HandoverStayed, saying: "does not run"},
		{name: "while the Machine migrates inside the cell is not", a: func(a *runtimev1alpha1.MachineInstance) {
			a.Status.Execution.LastEpoch, a.Status.Execution.Migration = 8, &runtimev1alpha1.ExecutionMigrationStatus{AttemptID: "own", StartedAt: metav1.Now()}
		}, state: runtimev1alpha1.HandoverStayed, saying: "inside its cell"},
		{name: "before the guest has a new disk is not", a: func(a *runtimev1alpha1.MachineInstance) {
			a.Spec.Volumes = append(a.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "extra", AttachmentName: "web.e5.extra"})
		}, state: runtimev1alpha1.HandoverStayed, saying: "does not have the volume extra yet"},
		{name: "while the guest lacks an interface is not", a: func(a *runtimev1alpha1.MachineInstance) {
			a.Spec.Interfaces = append(a.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: "web.e5.eth1"})
		}, state: runtimev1alpha1.HandoverStayed, saying: "does not have the interface eth1 yet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, x := sending(""), guest("")
			if tc.a != nil {
				tc.a(a)
			}
			if tc.x != nil {
				tc.x(x)
			}
			got, _ := pass(t, reconciler(a, x, base(), executionGrant(7, "base"), host(false)))
			h := got.Status.Execution.Handover
			if h == nil || h.State != tc.state || h.AttemptID != "a1" || !strings.Contains(h.Message, tc.saying) {
				t.Fatalf("the cell says %+v, want %s (%s)", h, tc.state, tc.saying)
			}
		})
	}
}

// The cell that sent its guest goes by the word of the guest's host alone. Whatever it
// records then is of the host that has to let go.
func TestTheSourceGoesByItsHostsWord(t *testing.T) {
	const released = runtimev1alpha1.ExecutionMigration
	for _, tc := range []struct {
		name   string
		x      *runtimev1alpha1.MachineInstance
		state  runtimev1alpha1.HandoverState
		reason runtimev1alpha1.ExecutionEndReason
	}{
		{"none yet", guest(runtimev1alpha1.InstanceMigrationRunning), runtimev1alpha1.HandoverSending, ""},
		{"the guest left", guest(runtimev1alpha1.InstanceMigrationSucceeded), runtimev1alpha1.HandoverLeft, released},
		{"the guest stayed", guest(runtimev1alpha1.InstanceMigrationFailed), runtimev1alpha1.HandoverStayed, ""},
		{"it is gone", nil, runtimev1alpha1.HandoverLost, runtimev1alpha1.ExecutionTerminated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs := []client.Object{sending(runtimev1alpha1.HandoverSending), base(), executionGrant(7, "base"), host(false)}
			if tc.x != nil {
				objs = append(objs, tc.x)
			}
			got, _ := pass(t, reconciler(objs...))
			e := got.Status.Execution
			if e.Handover == nil || e.Handover.State != tc.state {
				t.Fatalf("the cell says %+v, want %s", e.Handover, tc.state)
			}
			var reason runtimev1alpha1.ExecutionEndReason
			if e.Release != nil {
				reason = e.Release.Reason
			}
			if reason != tc.reason {
				t.Fatalf("the epoch is released for %q, want %q", reason, tc.reason)
			}
			if e.HostRef == nil || *e.HostRef != *execution(7).Spec.HostRef {
				t.Fatalf("the record names the host %+v, want the guest's", e.HostRef)
			}
		})
	}
}

// Hosts that renew their Leases again are no event, so the brake is asked again.
func TestAGuestOnItsWayWaitsForTheBrake(t *testing.T) {
	r := reconciler(sending(runtimev1alpha1.HandoverSending), guest(runtimev1alpha1.InstanceMigrationRunning), base(), executionGrant(7, "base"), host(true))
	r.Brake = func(context.Context) (string, error) { return "3 of 4 hosts are lost", nil }
	a, res := pass(t, r)
	c := meta.FindStatusCondition(a.Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
	if e := a.Status.Execution; c == nil || c.Reason != runtimev1alpha1.ReasonHostsLost || e.Release != nil || e.FenceReason != "" || e.Handover.State != runtimev1alpha1.HandoverSending {
		t.Fatalf("record %+v, LocalRecovery %+v, want nothing decided while the brake holds", e, c)
	}
	if res.RequeueAfter != brakePoll {
		t.Fatalf("the next look after %v, want %v", res.RequeueAfter, brakePoll)
	}
}

// A Machine that left takes no next epoch here, whatever is released of it.
func TestWhatLeftNeverStartsAgain(t *testing.T) {
	for _, state := range []runtimev1alpha1.HandoverState{runtimev1alpha1.HandoverLeft, runtimev1alpha1.HandoverLost} {
		t.Run(string(state), func(t *testing.T) {
			a := sending(state)
			a.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionMigration, Since: metav1.Now()}
			r := reconciler(a, base(), host(false))
			for range 4 {
				got, _ := pass(t, r)
				if e := got.Status.Execution; e.Epoch != 7 || e.Handover.State != state {
					t.Fatalf("the record goes on: %+v", e)
				}
			}
			for _, name := range []string{"web.e7", "web.e8"} {
				if err := r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: name}, &runtimev1alpha1.MachineInstance{}); !apierrors.IsNotFound(err) {
					t.Fatalf("%s: %v, want none", name, err)
				}
			}
		})
	}
}

// expecting is the assignment of the other cell: its first execution, 6, is the target.
func expecting() *runtimev1alpha1.MachineInstance {
	a := assignment(6)
	a.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
	a.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: "theirs"}
	a.Status.Execution.HostRef = execution(6).Spec.HostRef
	a.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: "a1", State: runtimev1alpha1.HandoverReceiving}
	return a
}

func target(state runtimev1alpha1.InstanceState) *runtimev1alpha1.MachineInstance {
	x := execution(6)
	x.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	x.Spec.Role, x.Spec.Migration = runtimev1alpha1.RoleMigrationTarget, &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
	x.Status.State, x.Status.Migration = state, &runtimev1alpha1.InstanceMigrationStatus{Endpoint: there}
	return x
}

// withGuest is target once its host has the guest.
func withGuest() *runtimev1alpha1.MachineInstance {
	x := target(runtimev1alpha1.InstanceStatePending)
	meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionMigrationTargetReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonGuestReceived})
	return x
}

func TestTheTarget(t *testing.T) {
	prepared := func() *runtimev1alpha1.VolumeAttachment {
		b := base()
		b.Spec.Delegation.From = &runtimev1alpha1.DelegationSource{AssignmentUID: "theirs", GrantUID: "their-grant"}
		return b
	}
	for _, tc := range []struct {
		name     string
		x        *runtimev1alpha1.MachineInstance
		grant    func(*runtimev1alpha1.VolumeAttachment)
		lost     bool
		state    runtimev1alpha1.HandoverState
		endpoint string
		active   bool // the grant of its first disk may write
	}{
		{name: "says where it waits", x: target(runtimev1alpha1.InstanceStatePending), state: runtimev1alpha1.HandoverReceiving, endpoint: there},
		{name: "has the guest, and asks for it", x: withGuest(), state: runtimev1alpha1.HandoverReceiving, active: true},
		{name: "has the Machine once the backend says so", x: withGuest(), grant: func(g *runtimev1alpha1.VolumeAttachment) {
			g.Spec.Mode = runtimev1alpha1.GrantModeActive
			g.Status.PromotedEpoch = g.Spec.Epoch
		}, state: runtimev1alpha1.HandoverTookOver, active: true},
		{name: "is on a lost host", x: target(runtimev1alpha1.InstanceStatePending), lost: true, state: runtimev1alpha1.HandoverNoGuest},
		{name: "ended", x: target(runtimev1alpha1.InstanceStateTerminated), state: runtimev1alpha1.HandoverNoGuest},
		{name: "is gone", state: runtimev1alpha1.HandoverNoGuest},
		{name: "is never promoted", x: withGuest(), grant: func(g *runtimev1alpha1.VolumeAttachment) {
			g.Spec.Mode = runtimev1alpha1.GrantModeActive
			meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonDelegationEnded})
		}, state: runtimev1alpha1.HandoverNoGuest, active: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := executionGrant(6, "base")
			g.Spec.Mode = runtimev1alpha1.GrantModeMigrationTarget
			if tc.grant != nil {
				tc.grant(g)
			}
			objs := []client.Object{expecting(), prepared(), g, host(tc.lost)}
			if tc.x != nil {
				objs = append(objs, tc.x)
			}
			r := reconciler(objs...)
			got, _ := pass(t, r)
			h := got.Status.Execution.Handover
			if h.State != tc.state || tc.endpoint != "" && h.Endpoint != tc.endpoint {
				t.Fatalf("the cell says %+v, want %s at %q", h, tc.state, tc.endpoint)
			}
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(g), g); err != nil {
				t.Fatal(err)
			}
			if active := g.Spec.Mode == runtimev1alpha1.GrantModeActive; active != tc.active {
				t.Fatalf("the grant's mode is %q", g.Spec.Mode)
			}
		})
	}
}

// Only the first disk says whose the Machine is. Without one, or while the copy of its grant
// is missing, the cell waits, and takes nothing over by another disk or an interface.
func TestNothingButTheFirstDiskGivesTheMachine(t *testing.T) {
	promoted := func(volume string) *runtimev1alpha1.VolumeAttachment {
		g := letGo(volume, "", "")
		g.DeletionTimestamp = nil
		g.Spec.Mode, g.Status.PromotedEpoch = runtimev1alpha1.GrantModeActive, g.Spec.Epoch
		return g
	}
	nic := func(name string, epoch int64) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled(name, epoch), Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "central",
			Interface: "eth0", Epoch: epoch, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"}}}
	}
	for name, objects := range map[string]func(a, x *runtimev1alpha1.MachineInstance) []client.Object{
		"the copy of its grant is missing, and the second disk is promoted": func(a, _ *runtimev1alpha1.MachineInstance) []client.Object {
			return []client.Object{more(a), promoted("v1"), promoted("v2")}
		},
		"there is no disk, and the interface is promoted": func(a, x *runtimev1alpha1.MachineInstance) []client.Object {
			a.Spec.Volumes, x.Spec.Volumes = nil, nil
			a.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}}
			x.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}}
			a.Status.Execution.Subjects = &runtimev1alpha1.DelegatedSubjects{Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 6}}}}}
			b, g := nic("web.e5.eth0", 5), nic("web.e6.eth0", 6)
			b.Spec.Delegation, b.Labels[runtimev1alpha1.LabelCentralUID] = &runtimev1alpha1.EpochDelegation{UpToEpoch: last}, "net-base"
			g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Mode = "web.e6", "uid-web.e6", runtimev1alpha1.GrantModeActive
			g.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: "net-base"}
			g.Status.PromotedEpoch = 6
			return []client.Object{b, g}
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, x := expecting(), withGuest()
			r := reconciler(append(objects(a, x), a, x, host(false))...)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)})
			if err == nil || !strings.Contains(err.Error(), "nothing says whose the Machine is") {
				t.Errorf("the pass: %v, want it to wait for the first disk", err)
			}
			got := &runtimev1alpha1.MachineInstance{}
			if err := r.Get(t.Context(), client.ObjectKeyFromObject(a), got); err != nil {
				t.Fatal(err)
			}
			if h := got.Status.Execution.Handover; h.State != runtimev1alpha1.HandoverReceiving {
				t.Errorf("the cell says %+v, want it to go on waiting", h)
			}
		})
	}
}

// The first disk is let go of last, also while the copy of its assignment's grant is
// missing: the other cell has the Machine by it, and needs the others then.
func TestTheFirstDiskGoesLast(t *testing.T) {
	for _, copied := range []bool{true, false} {
		a := moving()
		left(a)
		second := letGo("v2", "", "")
		first := letGo("v1", "", "")
		objs := []client.Object{a, more(a), first, second, host(false)}
		if copied {
			objs = append(objs, base())
		}
		s, err := reconciler(objs...).read(t.Context(), client.ObjectKeyFromObject(a))
		if err != nil {
			t.Fatal(err)
		}
		if got := s.letGoLast(s.unreleased()); len(got) != 1 || got[0].GetName() != second.Name {
			t.Errorf("copy of the grant there: %t: %d grants may go, want the second disk's alone", copied, len(got))
		}
	}
}

// The cell says that it has the Machine until it gives that up, and again if the guest
// stayed. The other one says so only once it took the Machine over.
func TestWhoHasTheMachine(t *testing.T) {
	const own, other = "here", "there"
	for _, tc := range []struct {
		state          runtimev1alpha1.HandoverState
		name, movingTo string
		silent         bool
	}{
		{state: "", name: own},
		{state: runtimev1alpha1.HandoverSending, movingTo: other},
		{state: runtimev1alpha1.HandoverLeft, movingTo: other},
		{state: runtimev1alpha1.HandoverLost, movingTo: other},
		{state: runtimev1alpha1.HandoverStayed, name: own},
		{state: runtimev1alpha1.HandoverReceiving, silent: true},
		{state: runtimev1alpha1.HandoverNoGuest, silent: true},
		{state: runtimev1alpha1.HandoverTookOver, name: own},
	} {
		t.Run(string(tc.state), func(t *testing.T) {
			a := sending(tc.state)
			a.Spec.CellRef, a.Spec.Migration.TargetCell = &runtimev1alpha1.CellObjectReference{Name: own}, other
			since := metav1.Unix(1000, 0)
			a.Status.Responsible = &runtimev1alpha1.Responsibility{Name: own, SinceEpoch: 6, Since: &since}
			got := (&state{asg: a}).responsible(a.Status.Execution)
			if tc.silent {
				if got != nil {
					t.Fatalf("it says %+v, want nothing", got)
				}
				return
			}
			if got == nil || got.Name != tc.name || got.MovingTo != tc.movingTo || got.SinceEpoch != 6 || !got.Since.Equal(&since) {
				t.Fatalf("it says %+v, want %q moving to %q since epoch 6", got, tc.name, tc.movingTo)
			}
		})
	}
}

// The assignment ends while the guest stands still here: central decided, or withdrew what it
// prepared, or the Machine is deleted just as the cell took it over. The guest goes without
// being told to stop, which it could not do.
func TestAGuestThatStandsStillJustGoes(t *testing.T) {
	for name, state := range map[string]runtimev1alpha1.HandoverState{
		"not taken over": runtimev1alpha1.HandoverReceiving, "taken over": runtimev1alpha1.HandoverTookOver, "moved inside its cell": "",
	} {
		a := expecting()
		if a.Status.Execution.Handover.State = state; state == "" {
			a.Status.Execution.Handover, a.Spec.Migration, a.Spec.Delegation.From = nil, nil, nil
		}
		now := metav1.Now()
		a.DeletionTimestamp = &now
		x := withGuest()
		r := reconciler(a, x, base(), executionGrant(6, "base"), host(false))
		for range 4 {
			pass(t, r)
		}
		got := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(context.Background(), client.ObjectKeyFromObject(x), got); err != nil {
			t.Fatal(err)
		}
		if got.DeletionTimestamp.IsZero() || got.Spec.Power == runtimev1alpha1.PowerOff {
			t.Errorf("%s: deleted at %v, power %q: want it to go at once", name, got.DeletionTimestamp, got.Spec.Power)
		}
	}
}
