// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
)

// withEth0 is the VM web, which runs on a host that is drained and could move live, and whose
// Machine has the interface eth0, on record in the cell. has: its execution names it too.
func withEth0(t *testing.T, has bool, change ...func(x *runtimev1alpha1.MachineInstance, base *runtimev1alpha1.NetworkAttachment)) *Reconciler {
	t.Helper()
	racked := func(name string) *runtimev1alpha1.Host {
		h := hostNamed(name, false)
		h.Labels = map[string]string{runtimev1alpha1.LabelMigrationGroup: "rack", runtimev1alpha1.LabelLiveMigration: "true"}
		return h
	}
	disk := base()
	disk.Status.LiveMigration = true
	nic := func(name string, epoch int64) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled(name, epoch), Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "central",
			Interface: "eth0", Epoch: epoch, LiveMigration: true, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"}}}
	}
	b, g := nic("web.e5.eth0", 5), nic("web.e6.eth0", 6)
	b.Spec.Delegation, b.Labels[runtimev1alpha1.LabelCentralUID] = &runtimev1alpha1.EpochDelegation{UpToEpoch: last}, "net-base"
	b.Status.Phase, b.Status.LiveMigration = runtimev1alpha1.GrantPhaseReady, true
	g.Spec.InstanceName, g.Spec.InstanceUID, g.Spec.Mode = "web.e6", "uid-web.e6", runtimev1alpha1.GrantModeActive
	g.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "central", GrantUID: "net-base"}
	g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}
	a, x := assignment(6), drained()
	a.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e5.eth0"}}
	a.Status.Execution.Subjects.Plugins = []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 6}}}}
	if has {
		g.Status.Phase = runtimev1alpha1.GrantPhaseReady
		x.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e6.eth0"}}
	}
	for _, c := range change {
		c(x, b)
	}
	return reconciler(a, disk, b, readyGrant(6), g, x, racked("h"), racked("g"))
}

// TestAnInterfaceHasEpochsOfItsOwn: eth1 was added to the assignment later, with a range that
// begins at 1006. The cell counts it as the disk: its executions have eth1 at 1006+k, the
// record says so, and the Fence of an execution cuts each interface off at its own epoch.
func TestAnInterfaceHasEpochsOfItsOwn(t *testing.T) {
	r := withEth0(t, true)
	later := &runtimev1alpha1.NetworkAttachment{ObjectMeta: labelled("web.e5.eth1", 5, runtimev1alpha1.LabelCentralUID, "later"),
		Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "central", Interface: "eth1", Epoch: 1006, Mode: runtimev1alpha1.GrantModeActive,
			PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net", UID: "n1"}, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 1006 + runtimev1alpha1.DelegatedEpochs}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady}}
	s := readStateOf(t, r)
	s.asg.Spec.Interfaces = append(s.asg.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: later.Name})
	s.bases = append(s.bases, networkGrant(later))

	s.record().Subjects = recordOf(s.follow())
	want := []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "net", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 6}, {Name: "eth1", UpToEpoch: 1007}}}}
	if got := s.record().Subjects.Plugins; !reflect.DeepEqual(got, want) {
		t.Fatalf("the record says %+v, want %+v", got, want)
	}
	f := s.fenceFor(nil)
	if !reflect.DeepEqual(f.Spec.Network.Plugins, want) {
		t.Errorf("the Fence says %+v, want %+v", f.Spec.Network.Plugins, want)
	}
	for _, e := range entries(s.record()) {
		if !fences(f, e) {
			t.Errorf("the Fence does not cut off %+v", e)
		}
		if e.epoch++; fences(f, e) {
			t.Errorf("the Fence cuts off %+v, which comes after it", e)
		}
		e.epoch--
		if b := s.baseOf(e); b == nil {
			t.Errorf("%+v is of no grant of the assignment", e)
		}
	}
}

// TestADrainOfAVMThatLacksAnInterface: the target of a live move has every interface of the
// Machine. If the guest did not get one within lifecycle.PlugTime, the VM moves without its
// memory, at once: no place is looked for that is then given up, again and again.
func TestADrainOfAVMThatLacksAnInterface(t *testing.T) {
	says := func(reason string) func(*runtimev1alpha1.MachineInstance, *runtimev1alpha1.NetworkAttachment) {
		return func(x *runtimev1alpha1.MachineInstance, _ *runtimev1alpha1.NetworkAttachment) {
			meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: reason, Message: "the guest does not have eth0"})
		}
	}
	for name, tt := range map[string]struct {
		r    *Reconciler
		live bool
	}{
		"its grant is not Ready, so its host does not know of it": {withEth0(t, false), false},
		"its host says that the guest does not have it":           {withEth0(t, true, says(runtimev1alpha1.ReasonInterfaceNotPlugged)), false},
		"the guest has the card of another one that is gone":      {withEth0(t, true, says(runtimev1alpha1.ReasonInterfaceStillPlugged)), false},
		"the guest has it": {withEth0(t, true), true},
	} {
		t.Run(name, func(t *testing.T) {
			var places int
			for range 6 {
				s := readStateOf(t, tt.r)
				if s.record().Migration != nil {
					break // it is on its way
				}
				had := s.target() != nil
				m, err := tt.r.drain(t.Context(), s, s.current())
				if err != nil {
					t.Fatal(err)
				}
				if m.after > lifecycle.DetachTime {
					t.Fatalf("it waits for %v", m.after)
				}
				to := &runtimev1alpha1.MachineInstance{}
				if err := tt.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e7"}, to); client.IgnoreNotFound(err) != nil {
					t.Fatal(err)
				} else if err != nil || had {
					continue
				}
				if places++; receives(to) != tt.live {
					t.Errorf("a place for a live move: %t, want %t", receives(to), tt.live)
				}
				to.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "g", UID: "uid-g", Generation: "x"}
				if err := tt.r.Update(t.Context(), to); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Millisecond)
			}
			if places != 1 {
				t.Errorf("it looked for a place %d times, want once", places)
			}
		})
	}
}

// TestADrainWaitsForAnInterfaceThatComes: it was added a moment ago. The live move waits for it,
// for as long as for a disk.
func TestADrainWaitsForAnInterfaceThatComes(t *testing.T) {
	young := func(_ *runtimev1alpha1.MachineInstance, base *runtimev1alpha1.NetworkAttachment) {
		base.CreationTimestamp = metav1.Now()
	}
	for name, r := range map[string]*Reconciler{
		"its host does not know of it": withEth0(t, false, young),
		"its host says that the guest does not have it": withEth0(t, true, func(x *runtimev1alpha1.MachineInstance, base *runtimev1alpha1.NetworkAttachment) {
			young(x, base)
			meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonInterfaceNotPlugged})
		}),
		"its host has not said what it makes of it": withEth0(t, true, func(x *runtimev1alpha1.MachineInstance, base *runtimev1alpha1.NetworkAttachment) {
			young(x, base)
			x.Generation++
		}),
	} {
		t.Run(name, func(t *testing.T) {
			s := readStateOf(t, r)
			m, err := r.drain(t.Context(), s, s.current())
			if err != nil {
				t.Fatal(err)
			}
			if s := readStateOf(t, r); m.off || m.after <= 0 || m.after > lifecycle.PlugTime || s.target() != nil {
				t.Errorf("%+v and the target %+v, want it to wait", m, s.target())
			}
		})
	}
}

// TestADrainWaitsForACardThatIsOnItsWayOut: the Machine gave an interface up a moment ago, and
// its guest has the card still. The live move waits for that, for as long as for a disk.
func TestADrainWaitsForACardThatIsOnItsWayOut(t *testing.T) {
	r := withEth0(t, true, func(x *runtimev1alpha1.MachineInstance, base *runtimev1alpha1.NetworkAttachment) {
		x.Spec.Interfaces = nil
		meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonInterfaceStillPlugged})
		base.Finalizers, base.DeletionTimestamp = []string{runtimev1alpha1.FinalizerDelegation}, &metav1.Time{Time: time.Now()}
	})
	a := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web.e5"}, a); err != nil {
		t.Fatal(err)
	}
	a.Spec.Interfaces = nil
	if err := r.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	s := readStateOf(t, r)
	m, err := r.drain(t.Context(), s, s.current())
	if err != nil {
		t.Fatal(err)
	}
	if s := readStateOf(t, r); m.off || m.after <= 0 || m.after > lifecycle.DetachTime || s.target() != nil {
		t.Errorf("%+v and the target %+v, want it to wait", m, s.target())
	}
}
