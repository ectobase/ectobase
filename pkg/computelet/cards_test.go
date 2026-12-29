// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// getsEth1 is a VM that runs with eth0 and was given eth1, whose grant is eth1. Its host calls
// the machine runtime over the connection it returns.
func getsEth1(t *testing.T, eth1 *runtimev1alpha1.NetworkAttachment) (*harness, *lossyConn) {
	t.Helper()
	h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1)
	h.running(t)
	conn := newLossy(h.machineConn)
	h.machineConn = conn
	h.withSession(t)
	return h, conn
}

func (h *harness) expectCards(t *testing.T, want ...string) {
	t.Helper()
	got := h.cards(t)
	if slices.Sort(got); !slices.Equal(got, want) {
		_, message := h.differs()
		t.Fatalf("the guest has the interfaces %v, want %v; it says %q", got, want, message)
	}
}

// saves stores what the host said of the VM's interfaces, as its applies do not reach the client.
func (h *harness) saves(t *testing.T) {
	t.Helper()
	inst := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: "web"}, inst); err != nil {
		t.Fatal(err)
	}
	reason, message := h.differs()
	meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: reason, Message: message})
	if err := h.r.Status().Update(t.Context(), inst); err != nil {
		t.Fatal(err)
	}
}

// expectDiffers fails t unless the VM is Ready and its host says of its interfaces reason, and
// each of words.
func (h *harness) expectDiffers(t *testing.T, reason string, words ...string) {
	t.Helper()
	h.expectReady(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
		t.Errorf("Ready reason %s (%s)", got, h.readyMessage())
	}
	got, message := h.differs()
	if got != reason {
		t.Fatalf("it says %q: %q, want %q", got, message, reason)
	}
	for _, w := range words {
		if !strings.Contains(message, w) {
			t.Fatalf("it says %q, want %q in it", message, w)
		}
	}
}

// TestAGuestThatRunsGetsItsNewInterface: it is attached at its plugin, then plugged, once.
// Then the VM moves live like any other.
func TestAGuestThatRunsGetsItsNewInterface(t *testing.T) {
	h, _ := getsEth1(t, eth1On("evpn"))
	h.reconcileOK(t)
	h.expectCards(t, "eth0", "eth1")
	h.expectDiffers(t, "")
	calls := h.calls.methods()
	plug := slices.Index(calls, attachInterfaceMethod)
	if attach := slices.Index(calls[:max(plug, 0)], attachMethod); attach < 0 {
		t.Errorf("calls %v, want an Attach before the AttachInterface", calls)
	}
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{attachInterfaceMethod: 1, updatePower: 0})

	h.setInstance(t, boundInstance(withEth1, migratingTo(testEndpoint)))
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{migrateMethod: 1})
}

// TestAnInterfaceWithoutAnAnswerIsPluggedAgain: the call for it is repeated until it is
// answered, also if it had arrived. Until then the VM says so and does not move live.
func TestAnInterfaceWithoutAnAnswerIsPluggedAgain(t *testing.T) {
	for name, arrived := range map[string]bool{"it was lost": false, "it had arrived": true} {
		t.Run(name, func(t *testing.T) {
			h, conn := getsEth1(t, eth1On("evpn"))
			conn.hold[mAttachInterface] = true
			h.reconcileOK(t)
			h.expectDiffers(t, runtimev1alpha1.ReasonInterfaceNotPlugged, "interface eth1", "deadline")
			h.expectOpenCalls(t, 1)
			if arrived {
				conn.deliver(t)
				h.expectCards(t, "eth0", "eth1")
			}

			conn.hold[mAttachInterface] = true
			h.setInstance(t, boundInstance(withEth1, migratingTo(testEndpoint)))
			h.reconcileOK(t)
			h.expectRefusedMove(t)

			h.setInstance(t, boundInstance(withEth1))
			h.saves(t)
			conn.hold[mAttachInterface] = false
			h.reconcileOK(t)
			h.expectOpenCalls(t, 0)
			h.expectCards(t, "eth0", "eth1")
			h.expectDiffers(t, "")
			for _, err := range conn.deliver(t) {
				if err != nil {
					t.Errorf("a late copy: %v", err)
				}
			}
			h.expectCards(t, "eth0", "eth1")
		})
	}
}

// TestTheInventoryKnowsThatACardIsIn: an AttachInterface took effect without an answer, and the
// runtime lists the interface. That settles the call, if the runtime promises its safe retry.
func TestTheInventoryKnowsThatACardIsIn(t *testing.T) {
	for _, promised := range []bool{true, false} {
		h, _ := getsEth1(t, eth1On("evpn"))
		h.machineConn = &lostAnswer{ClientConnInterface: h.machineConn, method: attachInterfaceMethod}
		conn := h.withSession(t).Conn(h.machineConn, "").(*sessionConn)
		h.reconcileOK(t)
		h.expectOpenCalls(t, 1)
		h.expectCards(t, "eth0", "eth1")
		var want []JournalOp
		if !promised {
			h.machines.SetCapability(capability.SafeRetry, "")
			want = []JournalOp{JournalAttachInterface}
		}
		h.reported(t, conn, boundInstance(withEth1))
		if got := unresolvedOps(h.r.journal); !slices.Equal(got, want) {
			t.Errorf("promised %t: %v without a known outcome, want %v", promised, got, want)
		}
	}
}

// TestNoCardIsPluggedDuringALiveMigration: the guest that arrives has the devices with which it
// left. The interface comes once the migration is over.
func TestNoCardIsPluggedDuringALiveMigration(t *testing.T) {
	h, _ := getsEth1(t, eth1On("evpn"))
	h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)
	h.setInstance(t, boundInstance(withEth1, migratingTo(testEndpoint)))
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{attachInterfaceMethod: 0})
	h.expectCards(t, "eth0")
	if reason, message := h.differs(); reason != runtimev1alpha1.ReasonInterfaceNotPlugged || !strings.Contains(message, "end of the live migration") {
		t.Errorf("it says %q: %q", reason, message)
	}
}

// TestACardThatMayStillComeKeepsTheVM: the instance does not name an interface any more whose
// grant is there, and nobody knows whether the guest has its card. The VM does not move live.
func TestACardThatMayStillComeKeepsTheVM(t *testing.T) {
	h, conn := getsEth1(t, eth1On("evpn"))
	conn.hold[mAttachInterface] = true
	h.reconcileOK(t)
	h.expectOpenCalls(t, 1)
	h.calls.failWith(detachInterfaceMethod, status.Error(codes.Unavailable, "no answer"))
	h.setInstance(t, boundInstance(migratingTo(testEndpoint)))
	h.reconcileOK(t)
	h.expectRefusedMove(t)
}

// TestAnInterfaceIsTakenAwayBeforeItWasPlugged: the call that plugs it may still come, and
// names a device of the host. So the interface stays on the network until a DetachInterface
// was answered, however long that takes. A late copy of the call is refused then.
func TestAnInterfaceIsTakenAwayBeforeItWasPlugged(t *testing.T) {
	h, conn := getsEth1(t, eth1On("evpn"))
	conn.hold[mAttachInterface] = true
	h.reconcileOK(t)
	h.expectOpenCalls(t, 1)
	id := eth1On("evpn").BackendAttachmentID()

	h.givesUp(t, "web.eth1", 10*ejectTime)
	h.setInstance(t, boundInstance())
	h.calls.failWith(detachInterfaceMethod, status.Error(codes.Unavailable, "no answer"))
	res, err := h.reconcile(t)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > h.r.resync {
		t.Errorf("looks again after %s", res.RequeueAfter)
	}
	h.expectDiffers(t, runtimev1alpha1.ReasonInterfaceStillPlugged, "eth1", "may still come")
	if !slices.Contains(h.network.AttachmentIDs(), id) {
		t.Fatal("eth1 is off the network, and a call may still plug its device")
	}

	h.calls.failWith(detachInterfaceMethod, nil)
	h.saves(t)
	h.reconcileOK(t)
	h.expectOpenCalls(t, 0)
	if slices.Contains(h.network.AttachmentIDs(), id) {
		t.Fatal("eth1 is still on the network")
	}
	h.expectDiffers(t, "")
	if errs := conn.deliver(t); len(errs) == 0 || status.Code(errs[0]) != codes.FailedPrecondition {
		t.Errorf("a late AttachInterface: %v, want it refused", errs)
	}
	h.expectCards(t, "eth0")
}

// givesUp has the grant copy name be deleted, ago before now.
func (h *harness) givesUp(t *testing.T, name string, ago time.Duration) {
	t.Helper()
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := h.r.Get(t.Context(), client.ObjectKey{Namespace: "ns", Name: name}, na); err != nil {
		t.Fatal(err)
	}
	if err := h.r.Delete(t.Context(), na); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(ago)
	h.r.now = func() time.Time { return now }
}

// TestAnInterfaceThatComesBack: eth1 was removed and added again, with epochs of its own. The
// guest keeps the card of the first one. The new one waits for its name, and nothing else does.
func TestAnInterfaceThatComesBack(t *testing.T) {
	again := eth1On("evpn")
	again.UID, again.Spec.AssignmentRef.GrantUID, again.Spec.Epoch = "again", "cn-web-eth1-again", 1007
	h, _ := getsEth1(t, again)
	before := Interface("eth1", "cn-web-eth1.1", nil)
	inst := boundInstance()
	ref, err := MachineRef(inst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: before}); err != nil {
		t.Fatal(err)
	}
	h.machines.NeverEject = true
	h.reconcileOK(t)
	h.expectDiffers(t, runtimev1alpha1.ReasonInterfaceNotPlugged, "eth1", "had its name before", "has not let go")
	h.expectCalls(t, map[string]int{attachInterfaceMethod: 0})

	h.machines.NeverEject = false
	h.reconcileOK(t)
	h.expectCards(t, "eth0", "eth1")
	h.expectDiffers(t, "")
	if got := h.calls.lastRequest(attachInterfaceMethod).(*machinev1alpha1.AttachInterfaceRequest).GetInterface().GetAttachmentId(); got != "cn-web-eth1-again.1007" {
		t.Errorf("the last AttachInterface is of %s", got)
	}
}

// cardTroubles are what a new interface of a guest that runs may wait for: how it comes about,
// and what the VM says.
var cardTroubles = map[string]struct {
	grant func(*runtimev1alpha1.NetworkAttachment)
	host  func(*harness)
	says  string
}{
	"its grant is not Ready": {grant: func(na *runtimev1alpha1.NetworkAttachment) { na.Status.Phase = runtimev1alpha1.GrantPhasePending }, says: "its grant"},
	"its plugin is out":      {grant: onPlugin("routed.test"), says: "routed.test"},
	"its plugin fails":       {host: failsForEth1(attachMethod, status.Error(codes.Unavailable, "no tunnel")), says: "no tunnel"},
	"its plugin refuses it":  {host: failsForEth1(attachMethod, eristatus.Conflict("another device has it")), says: "another device has it"},
	"its host has another binding of it": {grant: func(na *runtimev1alpha1.NetworkAttachment) {
		na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: []byte("before"), Epoch: na.Spec.Epoch}
	}, says: "binding"},
	"the VM is full": {host: func(h *harness) {
		h.calls.failWith(attachInterfaceMethod, eristatus.InsufficientCapacity("no free slot"))
	}, says: "no free slot"},
	"the runtime refuses it": {host: func(h *harness) {
		h.calls.failWith(attachInterfaceMethod, status.Error(codes.InvalidArgument, "no such model"))
	}, says: "no such model"},
	"the runtime cannot repeat the call": {host: func(h *harness) { h.machines.SetCapability(capability.SafeRetry, "CreateMachine,UpdatePower") }, says: nextPowerCycle},
}

// failsForEth1 has every call of method fail with err but those for eth0.
func failsForEth1(method string, err error) func(*harness) {
	return func(h *harness) { h.calls.failFor(method, "cn-web-eth1.1", err) }
}

func lateEth1(t *testing.T, name string) *harness {
	t.Helper()
	tt := cardTroubles[name]
	eth1 := eth1On("evpn")
	eth1.Finalizers = nil
	if tt.grant != nil {
		tt.grant(eth1)
	}
	h, _ := getsEth1(t, eth1)
	if tt.host != nil {
		tt.host(h)
	}
	return h
}

// TestTheTroubleOfANewInterfaceIsItsOwn: a VM runs, and is given an interface that it cannot
// get. It stays Ready and runs, its host says what the interface waits for, and looks again.
func TestTheTroubleOfANewInterfaceIsItsOwn(t *testing.T) {
	for _, name := range slices.Sorted(maps.Keys(cardTroubles)) {
		t.Run(name, func(t *testing.T) {
			h := lateEth1(t, name)
			for range 2 {
				res, err := h.reconcile(t)
				if err != nil {
					t.Fatalf("reconcile: %v", err)
				}
				h.expectDiffers(t, runtimev1alpha1.ReasonInterfaceNotPlugged, "interface eth1", cardTroubles[name].says)
				if res.RequeueAfter <= 0 || res.RequeueAfter > h.r.resync {
					t.Errorf("looks again after %s, want within the resync interval", res.RequeueAfter)
				}
			}
			h.expectCards(t, "eth0")
			h.expectCalls(t, map[string]int{updatePower: 0, deleteMethod: 0})
			if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c != nil {
				t.Errorf("it asks for the recovery of the VM: %+v", c)
			}

			h.setInstance(t, boundInstance(withEth1, migratingTo(testEndpoint)))
			h.reconcileOK(t)
			h.expectRefusedMove(t)
		})
	}
}

// TestAStaleNewInterfaceHoldsTheInstance: a plugin that answers that the epoch is over says
// something of the VM.
func TestAStaleNewInterfaceHoldsTheInstance(t *testing.T) {
	h := lateEth1(t, "its plugin fails")
	h.calls.failFor(attachMethod, "cn-web-eth1.1", eristatus.Fenced("cut off"))
	h.reconcileOK(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonSuperseded {
		t.Fatalf("Ready reason %s (%s), want Superseded", got, h.readyMessage())
	}
}

// TestAGuestThatEndedIsRecoveredWithoutItsNewInterface: a VM dies while an interface is on its
// way to it.
func TestAGuestThatEndedIsRecoveredWithoutItsNewInterface(t *testing.T) {
	h := lateEth1(t, "its grant is not Ready")
	h.reconcileOK(t)
	h.r.machines = machinesIn{h.r.machines, machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED}
	h.r.terminatedGrace = 0
	h.reconcileOK(t)
	if c := h.conditionApplied(runtimev1alpha1.ConditionRecoveryRequested); c == nil || *c.Status != metav1.ConditionTrue {
		t.Fatalf("RecoveryRequested %+v, want it asked for", c)
	}
}

// TestAVMStartsWithItsNewInterface: a VM that is off gets it before it is powered on, also
// where the runtime cannot plug it into one that runs. If it cannot get it, it does not start.
func TestAVMStartsWithItsNewInterface(t *testing.T) {
	for _, promises := range []string{"", "CreateMachine,UpdatePower,AttachInterface"} {
		t.Run("promises "+promises, func(t *testing.T) {
			h, _ := getsEth1(t, eth1On("evpn"))
			h.machines.SetCapability(capability.SafeRetry, promises)
			h.setInstance(t, boundInstance(withEth1, off))
			h.reconcileOK(t)
			h.expectCards(t, "eth0")
			if reason, message := h.differs(); reason != runtimev1alpha1.ReasonInterfaceNotPlugged || !strings.Contains(message, "next start") {
				t.Errorf("it says %q: %q", reason, message)
			}

			h.setInstance(t, boundInstance(withEth1))
			h.calls.failWith(attachInterfaceMethod, status.Error(codes.Unavailable, "busy"))
			_, _ = h.reconcile(t)
			h.expectNotReady(t)
			h.expectCalls(t, map[string]int{updatePower: 1})

			h.calls.failWith(attachInterfaceMethod, nil)
			h.reconcileOK(t)
			h.expectCalls(t, map[string]int{updatePower: 2})
			h.expectCards(t, "eth0", "eth1")
			h.expectDiffers(t, "")
		})
	}
}

// TestAQuarantineEndsWithTheRepeatedCard: while a call for the VM has no known outcome, its
// host repeats that one, and plugs nothing else.
func TestAQuarantineEndsWithTheRepeatedCard(t *testing.T) {
	h, conn := getsEth1(t, eth1On("evpn"))
	conn.hold[mAttachInterface] = true
	h.reconcileOK(t)
	h.expectOpenCalls(t, 1)
	h.allocation, h.hostView = reasons(runtimev1alpha1.QuarantineUnresolvedOperations), inventoried()
	eth2 := boundGrant(withFinalizer, onPlugin("evpn"), func(na *runtimev1alpha1.NetworkAttachment) {
		na.Name, na.UID, na.Spec.Interface, na.Spec.AssignmentRef.GrantUID = "web.eth2", "pool-web-eth2", "eth2", "cn-web-eth2"
	})
	if err := h.r.Create(t.Context(), eth2); err != nil {
		t.Fatal(err)
	}
	withEth2 := func(inst *runtimev1alpha1.MachineInstance) {
		withEth1(inst)
		inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth2", AttachmentName: "web.eth2"})
	}
	h.setInstance(t, boundInstance(withEth2))
	h.reconcileOK(t)
	h.expectOpenCalls(t, 0)
	h.expectCards(t, "eth0", "eth1")
	h.expectDiffers(t, runtimev1alpha1.ReasonInterfaceNotPlugged, "interface eth2", "quarantined")

	h.allocation = nil
	h.reconcileOK(t)
	h.expectCards(t, "eth0", "eth1", "eth2")
	h.expectDiffers(t, "")
}

// TestTheInventoryKnowsWhoseANewInterfaceIs: an interface that came to a running VM has epochs
// of its own. It is the VM's all the same: its slot is not charged twice, and a call for it that
// nobody answered holds this VM alone (HostAllocationSpec.HoldsHost).
func TestTheInventoryKnowsWhoseANewInterfaceIs(t *testing.T) {
	inst := gatedInstance(withEth1)
	eth1 := eth1On("evpn")
	ownedGrant(eth1)
	eth1.Spec.Epoch = 1006
	h := newHarness(t, inst, boundGrant(withFinalizer, ownedGrant), eth1)
	conn := h.withSession(t).Conn(h.machineConn, "").(*sessionConn)
	h.reconcileOK(t)
	h.expectCards(t, "eth0", "eth1")
	call, err := h.r.journal.Begin(JournalAttach, JournalKey{Kind: AttachmentNetwork, Attachment: eth1.BackendAttachmentID(), MachineUID: "m-web", Epoch: 1006, Name: "eth1", Plugin: "evpn"})
	if err == nil {
		err = h.r.journal.End(call, JournalUncertain, "")
	}
	if err != nil {
		t.Fatal(err)
	}

	inv := h.reported(t, conn, inst, boundGrant(withFinalizer, ownedGrant), eth1)
	if *inv.Explained != 1 {
		t.Errorf("%d machines explained, want 1", *inv.Explained)
	}
	for _, a := range inv.ForeignAttachments {
		if *a.Kind == AttachmentNetwork {
			t.Errorf("%s is said to be of no VM", *a.Target)
		}
	}
	if len(inv.UnresolvedOperations) != 1 {
		t.Fatalf("%d calls without an answer, want 1", len(inv.UnresolvedOperations))
	}
	if u := inv.UnresolvedOperations[0]; *u.MachineUID != "m-web" || *u.Epoch != inst.Spec.Epoch || *u.Attachment != eth1.Name {
		t.Errorf("the call is of %s at epoch %d, grant %s, want m-web at %d, %s", *u.MachineUID, *u.Epoch, *u.Attachment, inst.Spec.Epoch, eth1.Name)
	}
}
