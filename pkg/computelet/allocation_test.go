// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

var (
	detachMethod  = networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName
	promoteIface  = networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName
	deleteMachine = machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName
)

// gatedInstance is boundInstance with its Machine UID label, as the cell
// labels every bound copy.
func gatedInstance(mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	inst := boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Labels[runtimev1alpha1.LabelMachineUID] = "m-web" })
	for _, m := range mutate {
		m(inst)
	}
	return inst
}

// matching is a record of testHostUID that allocates inst, eth0 on evpn.
func matching(inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.HostAllocation {
	return &runtimev1alpha1.HostAllocation{Spec: runtimev1alpha1.HostAllocationSpec{HostUID: testHostUID, Entries: []runtimev1alpha1.AllocationEntry{{
		InstanceUID: inst.UID, Epoch: inst.Spec.Epoch, MachineUID: "m-web", Resources: inst.Spec.Class.Resources.DeepCopy(),
		State: runtimev1alpha1.AllocationBound, Interfaces: []runtimev1alpha1.AllocationInterface{{Name: "eth0", Plugin: "evpn"}},
	}}}}
}

// Record changes, for the gate tables.
var (
	otherHostUID   = func(r *runtimev1alpha1.HostAllocation) { r.Spec.HostUID = "old-uid" }
	noEntry        = func(r *runtimev1alpha1.HostAllocation) { r.Spec.Entries = nil }
	otherResources = func(r *runtimev1alpha1.HostAllocation) {
		r.Spec.Entries[0].Resources = gatedInstance(twoCPUs).Spec.Class.Resources
	}
	otherMachine    = func(r *runtimev1alpha1.HostAllocation) { r.Spec.Entries[0].MachineUID = "m-other" }
	otherEpoch      = func(r *runtimev1alpha1.HostAllocation) { r.Spec.Entries[0].Epoch++ }
	noSlot          = func(r *runtimev1alpha1.HostAllocation) { r.Spec.Entries[0].Interfaces = nil }
	otherPlugin     = func(r *runtimev1alpha1.HostAllocation) { r.Spec.Entries[0].Interfaces[0].Plugin = "other" }
	quarantined     = quarantine(runtimev1alpha1.QuarantineInventoryPending)
	restorePending  = func(r *runtimev1alpha1.HostAllocation) { r.Spec.RestorePending = true }
	overcommitted   = func(r *runtimev1alpha1.HostAllocation) { overcommit(r) }
	allocQuarantine = quarantine(runtimev1alpha1.QuarantineMissingReservation)
)

func twoCPUs(i *runtimev1alpha1.MachineInstance) {
	i.Spec.Class.Resources = i.Spec.Class.Resources.DeepCopy()
	i.Spec.Class.Resources["cpu"] = *i.Spec.Class.Resources.Cpu()
	q := i.Spec.Class.Resources["cpu"]
	q.Add(q)
	i.Spec.Class.Resources["cpu"] = q
}

func quarantine(reason runtimev1alpha1.QuarantineReason) func(*runtimev1alpha1.HostAllocation) {
	return func(r *runtimev1alpha1.HostAllocation) {
		r.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: reason, InventoryNonce: "n"}
	}
}

func overcommit(r *runtimev1alpha1.HostAllocation) {
	meta.SetStatusCondition(&r.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionOvercommitted, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonOvercommitted})
}

// TestAllocationCheck is the gate's decision (B7.4b.13 Steps 1 and 3,
// design §4.8 "The check" and N2): every gated operation is refused
// AllocationMissing without a record of the host's current incarnation,
// with the copy recorded under another, without an entry, or with one of
// other resources, Machine or epoch, and an interface's without its slot
// on its grant's plugin; AllocationQuarantined, whatever the operation,
// under an inventory quarantine or restorePending; and on an Overcommitted
// record, everything that adds consumption or acts on a migration target
// central has not advanced, while a committed target's Promote passes. An
// allocation quarantine admits a matching entry.
func TestAllocationCheck(t *testing.T) {
	active := gatedInstance()
	target := gatedInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget })
	committed := gatedInstance(promotable)
	type op struct {
		op    gatedOp
		iface string
		inst  *runtimev1alpha1.MachineInstance
	}
	every := []op{{opCreate, "", active}, {opAttach, "eth0", active}, {opStage, "", active}, {opPowerOn, "", active},
		{opPrepare, "", target}, {opPromote, "eth0", committed}, {opPromote, "", committed}}
	type row struct {
		name   string
		change func(*runtimev1alpha1.HostAllocation)
		absent bool
		host   string
		ops    []op
		reason string // "" passes
	}
	rows := []row{
		{"matching", nil, false, testHostUID, every, ""},
		{"no record", nil, true, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"the record of another incarnation", otherHostUID, false, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"the host replaced (the copy recorded with another UID)", otherHostUID, false, "old-uid", every, runtimev1alpha1.ReasonAllocationMissing},
		{"no entry", noEntry, false, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"other resources", otherResources, false, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"another Machine", otherMachine, false, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"another epoch", otherEpoch, false, testHostUID, every, runtimev1alpha1.ReasonAllocationMissing},
		{"no slot for the interface", noSlot, false, testHostUID, []op{{opAttach, "eth0", active}, {opPromote, "eth0", committed}}, runtimev1alpha1.ReasonAllocationMissing},
		{"the interface on another plugin", otherPlugin, false, testHostUID, []op{{opAttach, "eth0", active}, {opPromote, "eth0", committed}}, runtimev1alpha1.ReasonAllocationMissing},
		{"no slot, not an interface's operation", noSlot, false, testHostUID, []op{{opCreate, "", active}, {opPromote, "", committed}}, ""},
		{"an inventory quarantine", quarantined, false, testHostUID, every, runtimev1alpha1.ReasonAllocationQuarantined},
		{"ForeignMachines", quarantine(runtimev1alpha1.QuarantineForeignMachines), false, testHostUID, every, runtimev1alpha1.ReasonAllocationQuarantined},
		{"UnresolvedOperations", quarantine(runtimev1alpha1.QuarantineUnresolvedOperations), false, testHostUID, every, runtimev1alpha1.ReasonAllocationQuarantined},
		{"JournalMissing", quarantine(runtimev1alpha1.QuarantineJournalMissing), false, testHostUID, every, runtimev1alpha1.ReasonAllocationQuarantined},
		{"restorePending", restorePending, false, testHostUID, every, runtimev1alpha1.ReasonAllocationQuarantined},
		{"an allocation quarantine with a matching entry", allocQuarantine, false, testHostUID, every, ""},
		{"EntryMismatch with a matching entry", quarantine(runtimev1alpha1.QuarantineEntryMismatch), false, testHostUID, every, ""},
		{"Overcommitted: what adds consumption", overcommitted, false, testHostUID,
			[]op{{opCreate, "", active}, {opAttach, "eth0", active}, {opPowerOn, "", active}, {opPrepare, "", target}}, runtimev1alpha1.ReasonOvercommitted},
		{"Overcommitted: anything on a target central has not advanced", overcommitted, false, testHostUID,
			[]op{{opCreate, "", target}, {opAttach, "eth0", target}, {opStage, "", target}, {opPromote, "", target}}, runtimev1alpha1.ReasonOvercommitted},
		{"Overcommitted: a committed migration's Promote, and a Stage", overcommitted, false, testHostUID,
			[]op{{opPromote, "eth0", committed}, {opPromote, "", committed}, {opStage, "", active}}, ""},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			for _, o := range tc.ops {
				a := allocation{hostUID: "host-uid"}
				if tc.host != testHostUID {
					a.hostUID = "new-uid"
				}
				if !tc.absent {
					a.record = matching(o.inst)
					if tc.change != nil {
						tc.change(a.record)
					}
					if tc.host != testHostUID {
						a.record.Spec.HostUID = a.hostUID
					}
				}
				refusal := a.check(o.inst, o.op, o.iface, "evpn")
				got := ""
				if refusal != nil {
					got = refusal.Reason
				}
				if got != tc.reason {
					t.Errorf("%s (%s, %s): %q (%v), want %q", o.op, o.inst.Spec.Role, o.iface, got, refusal, tc.reason)
				}
			}
		})
	}
}

// gateApplies records the reconciler's applies and allocation reads in
// h.calls's order, so a test can tell what came first.
func (h *harness) gateOrder() {
	h.mu.Lock()
	defer h.mu.Unlock()
	prev := h.applyErr
	h.applyErr = func(obj runtime.ApplyConfiguration) error {
		switch o := obj.(type) {
		case *runtimeac.MachineInstanceApplyConfiguration:
			if slices.Contains(o.Finalizers, runtimev1alpha1.FinalizerComputelet) {
				_ = h.calls.called("finalizer:instance", nil)
			}
		case *runtimeac.NetworkAttachmentApplyConfiguration:
			if slices.Contains(o.Finalizers, runtimev1alpha1.FinalizerComputelet) {
				_ = h.calls.called("finalizer:grant", nil)
			}
		}
		if prev != nil {
			return prev(obj)
		}
		return nil
	}
	h.allocationRead = func() { _ = h.calls.called("read:allocation", nil) }
}

// The gate on the reconcile's call sites (B7.4b.13 Step 1): without a
// matching allocation, a new machine's Attach and CreateMachine are not
// made and the instance reports Ready=False/AllocationMissing, looked at
// again in 5 s; with one they are. What the machine has already is adopted
// without any record: its Attach and CreateMachine are repeated, and a
// power-off, a release and a source's Migrate are made with no record at
// all.
func TestGateOnTheCallSites(t *testing.T) {
	refuseAll := func(r *runtimev1alpha1.HostAllocation) { r.Spec.HostUID = "old-uid" }
	t.Run("a new machine without an allocation: nothing is attached or created", func(t *testing.T) {
		h := newHarness(t, gatedInstance(), boundGrant())
		h.allocation = refuseAll
		res, err := h.reconcile(t)
		if err != nil {
			t.Fatal(err)
		}
		if n := h.calls.count(attachMethod) + h.calls.count(createMachine); n != 0 {
			t.Fatalf("%d gated calls without an allocation: %v", n, h.calls.methods())
		}
		if got := h.readyReason(); got != runtimev1alpha1.ReasonAllocationMissing {
			t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAllocationMissing)
		}
		if res.RequeueAfter != gateRetry {
			t.Fatalf("RequeueAfter %v, want %v", res.RequeueAfter, gateRetry)
		}
	})
	t.Run("a machine without interfaces and without an allocation: not created", func(t *testing.T) {
		h := newHarness(t, gatedInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Interfaces = nil }))
		h.allocation = refuseAll
		if _, err := h.reconcile(t); err != nil {
			t.Fatal(err)
		}
		if n := h.calls.count(createMachine); n != 0 {
			t.Fatalf("%d CreateMachine calls without an allocation", n)
		}
	})
	t.Run("a volume the machine lacks, without an allocation: not staged; one it has: staged again", func(t *testing.T) {
		for _, has := range []bool{false, true} {
			h := newHarness(t, gatedInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected, withVolumeUID))
			h.withVolumePlugin(t)
			if has {
				h.running(t, "root")
			} else {
				h.acquire(t)
			}
			h.allocation = refuseAll
			_, _ = h.reconcile(t)
			if staged := h.calls.count(stageMethod) == 1; staged != has {
				t.Fatalf("the machine has the volume: %v; staged %v (%v)", has, staged, h.calls.methods())
			}
		}
	})
	t.Run("a new machine with its allocation: attached and created", func(t *testing.T) {
		h := newHarness(t, gatedInstance(), boundGrant())
		h.reconcileOK(t)
		if h.calls.count(attachMethod) != 1 || h.calls.count(createMachine) != 1 {
			t.Fatalf("calls %v, want Attach and CreateMachine", h.calls.methods())
		}
	})
	t.Run("the finalizers go on before the allocation is read, and it is read before the first gated call (Step 2)", func(t *testing.T) {
		h := newHarness(t, gatedInstance(), boundGrant())
		h.gateOrder()
		h.reconcileOK(t)
		order := h.calls.methods()
		at := func(m string) int { return slices.Index(order, m) }
		inOrder := at("finalizer:instance") >= 0 && at("finalizer:instance") < at("read:allocation") &&
			at("finalizer:grant") >= 0 && at("finalizer:grant") < at("read:allocation") && at("read:allocation") < at(attachMethod)
		if !inOrder {
			t.Fatalf("order %v", order)
		}
	})
	t.Run("adoption: what the machine has is attached and created again without any record", func(t *testing.T) {
		h := newHarness(t, gatedInstance(), boundGrant(withFinalizer))
		h.acquire(t)
		h.allocation = refuseAll
		h.reconcileOK(t)
		if h.calls.count(attachMethod) != 1 || h.calls.count(createMachine) != 1 {
			t.Fatalf("calls %v, want the adoption's Attach and CreateMachine", h.calls.methods())
		}
		if got := h.readyReason(); got == runtimev1alpha1.ReasonAllocationMissing {
			t.Fatal("an adopted machine was refused")
		}
	})
	t.Run("power on from off is gated, power off is not", func(t *testing.T) {
		for _, tc := range []struct {
			want runtimev1alpha1.Power
			made bool
		}{{runtimev1alpha1.PowerOn, false}, {runtimev1alpha1.PowerOff, true}} {
			h := newHarness(t, gatedInstance(powered(tc.want)), boundGrant(withFinalizer))
			h.acquire(t)
			from := machinev1alpha1.Power_POWER_OFF
			if tc.want == runtimev1alpha1.PowerOff {
				from = machinev1alpha1.Power_POWER_ON
			}
			h.power(t, from)
			h.allocation = refuseAll
			_, _ = h.reconcile(t)
			if made := h.calls.count(updatePower) == 1; made != tc.made {
				t.Errorf("power %s without an allocation: made %v, want %v (%v)", tc.want, made, tc.made, h.calls.methods())
			}
		}
	})
	t.Run("a release is made without any record", func(t *testing.T) {
		h := newHarness(t, gatedInstance(deleting), boundGrant(withFinalizer))
		h.acquire(t)
		h.allocation = refuseAll
		if _, err := h.reconcile(t); err != nil {
			t.Fatal(err)
		}
		if h.calls.count(deleteMachine) != 1 || h.calls.count(detachMethod) != 1 {
			t.Fatalf("calls %v, want DeleteMachine and Detach", h.calls.methods())
		}
	})
	t.Run("a source's Migrate is made without any record", func(t *testing.T) {
		h := newHarness(t, gatedInstance(migratingTo(testEndpoint)), boundGrant(withFinalizer))
		h.acquire(t)
		h.allocation = refuseAll
		h.reconcileOK(t)
		if h.calls.count(migrateMethod) != 1 {
			t.Fatalf("calls %v, want Migrate", h.calls.methods())
		}
	})
}

// The gate on a migration target (B7.4b.13 Steps 1 and 3): its
// PrepareMigration needs its entry; its Promote calls need it too, and are
// not made at all under an inventory quarantine, central's commit
// notwithstanding: the target stays the owner, and promotes once the
// quarantine clears. On an Overcommitted record a committed target's
// Promote calls are made, a target's PrepareMigration is not.
func TestGateOnAMigrationTarget(t *testing.T) {
	t.Run("PrepareMigration needs the target's entry", func(t *testing.T) {
		h := newHarness(t, gatedInstance(aTarget), boundGrant(atEpoch2))
		h.allocation = func(r *runtimev1alpha1.HostAllocation) {
			r.Spec.Entries = slices.DeleteFunc(r.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.Epoch == 2 })
		}
		h.target(t)
		_, _ = h.reconcile(t)
		if n := h.calls.count(prepareMethod); n != 0 {
			t.Fatalf("%d PrepareMigration calls without the target's entry", n)
		}
	})
	for _, tc := range []struct {
		name    string
		change  func(*runtimev1alpha1.HostAllocation)
		promote bool
		reason  string
	}{
		{"an inventory quarantine: no Promote", quarantined, false, runtimev1alpha1.ReasonAllocationQuarantined},
		{"restorePending: no Promote", restorePending, false, runtimev1alpha1.ReasonAllocationQuarantined},
		{"no entry: no Promote", noEntry, false, runtimev1alpha1.ReasonAllocationMissing},
		{"Overcommitted: the committed migration completes", overcommitted, true, ""},
		{"an allocation quarantine with its entry: it completes", allocQuarantine, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer))
			h.target(t)
			h.allocation = tc.change
			_, _ = h.reconcile(t)
			if made := h.calls.count(promoteMachine)+h.calls.count(promoteIface) > 0; made != tc.promote {
				t.Fatalf("Promote made %v, want %v: %v", made, tc.promote, h.calls.methods())
			}
			if tc.reason != "" && h.readyReason() != tc.reason {
				t.Fatalf("Ready reason %q, want %s", h.readyReason(), tc.reason)
			}
			if !tc.promote {
				// The quarantine clears: the promotion completes.
				h.allocation = nil
				h.reconcileOK(t)
				if h.calls.count(promoteMachine) != 1 {
					t.Fatalf("calls %v after the clear, want the Promote", h.calls.methods())
				}
			}
		})
	}
	t.Run("the runtime Promote is gated again after the interfaces' (design §4.22.2, step 10)", func(t *testing.T) {
		h := newHarness(t, gatedInstance(promotable), boundGrant(atEpoch2, withFinalizer))
		h.target(t)
		reads := 0
		h.allocation = func(r *runtimev1alpha1.HostAllocation) {
			reads++
			if reads > 1 {
				quarantined(r)
			}
		}
		_, _ = h.reconcile(t)
		if h.calls.count(promoteIface) != 1 || h.calls.count(promoteMachine) != 0 {
			t.Fatalf("calls %v, want the network Promote and no runtime Promote", h.calls.methods())
		}
	})
}
