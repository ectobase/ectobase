// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

const (
	detachInterfaceMethod = machinev1alpha1.MachineRuntime_DetachInterface_FullMethodName
	attachInterfaceMethod = machinev1alpha1.MachineRuntime_AttachInterface_FullMethodName
)

// deadCards is a hypervisor that starts no VM with a card whose device is gone from the host.
type deadCards struct {
	machinev1alpha1.MachineRuntimeClient
	h *harness
}

func (c deadCards) UpdatePower(ctx context.Context, req *machinev1alpha1.UpdatePowerRequest, opts ...grpc.CallOption) (*machinev1alpha1.UpdatePowerResponse, error) {
	if req.GetPower() == machinev1alpha1.Power_POWER_ON {
		got, err := c.h.machineC.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: req.GetRef().GetId()})
		if err != nil {
			return nil, err
		}
		for _, i := range got.GetMachine().GetInterfaces() {
			if !slices.Contains(c.h.network.AttachmentIDs(), i.GetAttachmentId()) {
				return nil, status.Errorf(codes.Unavailable, "the tap device of interface %s is gone", i.GetName())
			}
		}
	}
	return c.MachineRuntimeClient.UpdatePower(ctx, req, opts...)
}

// cards are the interfaces that the machine has, by the word of its runtime.
func (h *harness) cards(t *testing.T) []string {
	t.Helper()
	got, err := h.machineC.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "ci-web"})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, i := range got.GetMachine().GetInterfaces() {
		names = append(names, i.GetName())
	}
	return names
}

// gaveUpEth0 is a VM that runs and gave eth0 up, ago before now.
func gaveUpEth0(t *testing.T, ago time.Duration) *harness {
	t.Helper()
	h := newHarness(t, boundInstance(), boundGrant(withFinalizer, func(na *runtimev1alpha1.NetworkAttachment) {
		na.DeletionTimestamp = &metav1.Time{Time: time.Now().Add(-ago)}
	}))
	h.running(t)
	h.setInstance(t, boundInstance(withoutInterfaces))
	return h
}

func withoutInterfaces(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Interfaces = nil }

func off(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Power = runtimev1alpha1.PowerOff }

// TestAVMStartsAgainAfterItGaveUpAnInterface: the guest never let go of its card, and the
// device behind that is gone. Switched off and on again, the VM starts, at the same epoch.
func TestAVMStartsAgainAfterItGaveUpAnInterface(t *testing.T) {
	h := gaveUpEth0(t, time.Minute)
	h.machines.NeverEject = true
	h.r.machines = deadCards{h.r.machines, h}
	h.reconcileOK(t)
	if left := h.network.AttachmentIDs(); len(left) > 0 {
		t.Fatalf("the host still has %v on its network", left)
	}
	h.setInstance(t, boundInstance(withoutInterfaces, off))
	h.reconcileOK(t)
	h.setInstance(t, boundInstance(withoutInterfaces))
	h.reconcileOK(t)
	h.expectReady(t)
	if got := h.cards(t); len(got) > 0 {
		t.Errorf("the VM started with the cards %v", got)
	}
}

// differs is what the reconciler last said of the interfaces, "" if nothing.
func (h *harness) differs() (reason, message string) {
	if c := h.conditionApplied(runtimev1alpha1.ConditionInterfacesPlugged); c != nil {
		return *c.Reason, *c.Message
	}
	return "", ""
}

func (h *harness) attached() bool { return len(h.network.AttachmentIDs()) > 0 }

// TestACardLeavesTheVMBeforeItsNetworkGoes: the guest lets go of it at once.
func TestACardLeavesTheVMBeforeItsNetworkGoes(t *testing.T) {
	h := gaveUpEth0(t, 0)
	h.reconcileOK(t)
	if got := h.cards(t); len(got) > 0 || h.attached() {
		t.Fatalf("the VM has %v, on the network: %t, want neither", got, h.attached())
	}
	methods := h.calls.methods()
	if card, network := slices.Index(methods, detachInterfaceMethod), slices.Index(methods, detachMethod); card < 0 || network < card {
		t.Errorf("DetachInterface is call %d and Detach call %d, want the card first", card, network)
	}
	if reason, message := h.differs(); reason != "" {
		t.Errorf("it says %s: %s", reason, message)
	}
	if applied, set := h.finalizerApplied("web.eth0"); !applied || set {
		t.Error("the host still holds the grant copy")
	}
}

// TestAGuestThatKeepsItsCardLosesTheNetwork: the interface goes off the network after
// ejectTime, neither earlier nor only once the guest let go. The host asks the guest until it
// does, and says that the VM still has the card.
func TestAGuestThatKeepsItsCardLosesTheNetwork(t *testing.T) {
	h := gaveUpEth0(t, 0)
	h.machines.NeverEject = true
	start := time.Now()
	var waited time.Duration
	h.r.now = func() time.Time { return start.Add(waited) }
	for h.attached() {
		res, err := h.reconcile(t)
		if err != nil {
			t.Fatal(err)
		}
		if waited < ejectTime-time.Second && !h.attached() {
			t.Fatalf("the interface is off the network after %v", waited)
		}
		if applied, _ := h.finalizerApplied("web.eth0"); applied == h.attached() {
			t.Fatalf("on the network: %t, and the grant copy let go: %t", h.attached(), applied)
		}
		if reason, message := h.differs(); reason != runtimev1alpha1.ReasonInterfaceStillPlugged || !strings.Contains(message, "eth0") {
			t.Fatalf("after %v it says %q: %q", waited, reason, message)
		}
		if res.RequeueAfter <= 0 || res.RequeueAfter > ejectTime {
			t.Fatalf("after %v it looks again after %v", waited, res.RequeueAfter)
		}
		if h.attached() {
			waited += res.RequeueAfter
		}
	}
	if waited > ejectTime+time.Second {
		t.Errorf("the interface is off the network only after %v", waited)
	}
	h.expectReady(t)

	asked := h.calls.count(detachInterfaceMethod)
	if asked > 10 {
		t.Errorf("the guest was asked %d times in %v", asked, waited)
	}
	if res, err := h.reconcile(t); err != nil || res.RequeueAfter <= 0 || h.calls.count(detachInterfaceMethod) != asked+1 {
		t.Errorf("the next pass: %+v, %v, and %d more requests to let go of the card, want one", res, err, h.calls.count(detachInterfaceMethod)-asked)
	}
	h.machines.NeverEject = false
	h.reconcileOK(t)
	if got := h.cards(t); len(got) > 0 {
		t.Errorf("the VM still has %v", got)
	}
}

// TestAHostThatDoesNotKnowItsVMCutsARemovedInterfaceOff: it may have the card, so the
// interface gets the same time, and no more.
func TestAHostThatDoesNotKnowItsVMCutsARemovedInterfaceOff(t *testing.T) {
	for ago, on := range map[time.Duration]bool{0: true, ejectTime + time.Second: false} {
		h := gaveUpEth0(t, ago)
		h.calls.failWith(machinev1alpha1.MachineRuntime_GetMachine_FullMethodName, status.Error(codes.Unavailable, "down"))
		if _, err := h.reconcile(t); err == nil {
			t.Error("the pass succeeded")
		}
		if h.attached() != on {
			t.Errorf("%v after its removal the interface is on the network: %t, want %t", ago, h.attached(), on)
		}
	}
}

// TestNoCardLeavesAVMThatMigrates: the machine is left as it is meanwhile.
func TestNoCardLeavesAVMThatMigrates(t *testing.T) {
	h := gaveUpEth0(t, time.Minute)
	h.setInstance(t, boundInstance(withoutInterfaces))
	inst := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web"}, inst); err != nil {
		t.Fatal(err)
	}
	inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Phase: runtimev1alpha1.InstanceMigrationSucceeded}
	if err := h.r.Status().Update(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
	_, _ = h.reconcile(t)
	if n := h.calls.count(detachInterfaceMethod); n != 0 {
		t.Errorf("%d DetachInterface calls", n)
	}
	if h.attached() {
		t.Error("the interface is still on the network")
	}
}

// TestAVMWaitsForACardBeforeItStarts: it does not start with the card of an interface that
// was removed, and goes on once that is out.
func TestAVMWaitsForACardBeforeItStarts(t *testing.T) {
	h := gaveUpEth0(t, time.Minute)
	h.setInstance(t, boundInstance(withoutInterfaces, off))
	h.calls.failWith(detachInterfaceMethod, status.Error(codes.Unavailable, "busy"))
	h.reconcileOK(t)
	h.setInstance(t, boundInstance(withoutInterfaces))
	res, err := h.reconcile(t)
	if err != nil {
		t.Fatal(err)
	}
	h.expectNotReady(t)
	if !strings.Contains(h.readyMessage(), "eth0") || res.RequeueAfter <= 0 {
		t.Errorf("Ready says %q, and it looks again after %v", h.readyMessage(), res.RequeueAfter)
	}
	h.calls.failWith(detachInterfaceMethod, nil)
	h.reconcileOK(t)
	h.expectReady(t)
}

// TestAVMThatLacksAnInterfaceDoesNotMoveLive: an interface was added to a VM that runs, and
// nothing plugs it. The VM is Ready, its host says so, and refuses to send it.
func TestAVMThatLacksAnInterfaceDoesNotMoveLive(t *testing.T) {
	eth1 := eth1On("evpn")
	h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1)
	h.running(t)
	h.reconcileOK(t)
	h.expectReady(t)
	if reason, message := h.differs(); reason != runtimev1alpha1.ReasonInterfaceNotPlugged || !strings.Contains(message, "eth1") || strings.Contains(message, "eth0") {
		t.Fatalf("it says %q: %q", reason, message)
	}
	if n := h.calls.count(attachInterfaceMethod); n != 0 {
		t.Errorf("%d AttachInterface calls", n)
	}
	h.setInstance(t, boundInstance(withEth1, migratingTo(testEndpoint)))
	h.reconcileOK(t)
	h.expectRefusedMove(t)
}

func TestInterfacesDiffer(t *testing.T) {
	card := func(name, attachment string) *machinev1alpha1.Interface {
		return &machinev1alpha1.Interface{Name: name, AttachmentId: attachment}
	}
	nets := networks{"web.eth0": boundGrant(), "web.eth1": eth1On("evpn")}
	id0, id1 := nets["web.eth0"].BackendAttachmentID(), nets["web.eth1"].BackendAttachmentID()
	running, terminated := machinev1alpha1.MachineState_MACHINE_STATE_RUNNING, machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED
	lacks, still := runtimev1alpha1.ReasonInterfaceNotPlugged, runtimev1alpha1.ReasonInterfaceStillPlugged
	for name, tt := range map[string]struct {
		nets  networks
		cards []*machinev1alpha1.Interface
		state machinev1alpha1.MachineState
		want  string
	}{
		"the same":                             {nets, []*machinev1alpha1.Interface{card("eth0", id0), card("eth1", id1)}, running, ""},
		"the same, in another order":           {nets, []*machinev1alpha1.Interface{card("eth1", id1), card("eth0", id0)}, running, ""},
		"the runtime does not say which":       {nets, []*machinev1alpha1.Interface{card("eth0", ""), card("eth1", "")}, running, ""},
		"the grants are not known":             {nil, []*machinev1alpha1.Interface{card("eth0", id0), card("eth1", id1)}, running, ""},
		"one was added":                        {nets, []*machinev1alpha1.Interface{card("eth0", id0)}, running, lacks},
		"one was removed":                      {nets, []*machinev1alpha1.Interface{card("eth0", id0), card("eth1", id1), card("eth2", "x")}, running, still},
		"one was replaced under the same name": {nets, []*machinev1alpha1.Interface{card("eth0", id0), card("eth1", "x")}, running, lacks},
		"the guest is over":                    {nets, nil, terminated, ""},
	} {
		t.Run(name, func(t *testing.T) {
			got, message := tt.nets.differ(boundInstance(withEth1), &machinev1alpha1.Machine{State: tt.state, Interfaces: tt.cards})
			if got != tt.want || (message == "") != (got == "") {
				t.Errorf("%q: %q, want %q", got, message, tt.want)
			}
		})
	}
}

// TestTheConditionOfTheInterfacesGoes: it is there only while they differ.
func TestTheConditionOfTheInterfacesGoes(t *testing.T) {
	inst := boundInstance()
	now := metav1.Now()
	if obj := whileFalse(inst, runtimev1alpha1.ConditionInterfacesPlugged, "", "", now); obj != nil {
		t.Errorf("it writes %+v, though nothing is said and nothing was", obj)
	}
	meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse,
		Reason: "A", Message: "a", ObservedGeneration: inst.Generation})
	if obj := whileFalse(inst, runtimev1alpha1.ConditionInterfacesPlugged, "A", "a", now); obj != nil {
		t.Errorf("it writes %+v again", obj)
	}
	if obj := whileFalse(inst, runtimev1alpha1.ConditionInterfacesPlugged, "", "", now); obj == nil || len(obj.Status.Conditions) != 0 {
		t.Errorf("it writes %+v, want no condition", obj)
	}
}
