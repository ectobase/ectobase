// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// The reconciliation exception of the allocation gate (design §4.8,
// §4.17; the user's decision of 2026-12-20): an inventory quarantine
// refuses every gated operation, so the repeat that would resolve an
// UnresolvedOperations quarantine was refused too. Under that quarantine
// alone the gate admits the exact repeat of an unresolved operation, with
// every activation check, and nothing else.

// reasons quarantines a record for reasons, the first its reason.
func reasons(rs ...runtimev1alpha1.QuarantineReason) func(*runtimev1alpha1.HostAllocation) {
	return func(r *runtimev1alpha1.HostAllocation) {
		r.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: rs[0], Reasons: rs, InventoryNonce: "n"}
	}
}

// inventoried is the Host of testHostUID reporting a complete inventory
// that explains every machine; mutate changes it.
func inventoried(mutate ...func(*runtimev1alpha1.Host)) func(*runtimev1alpha1.Host) {
	return func(h *runtimev1alpha1.Host) {
		h.Status.Inventory = &runtimev1alpha1.HostInventory{HostUID: testHostUID, SessionUID: "s1", Sequence: 3, Machines: 1, Explained: 1, AllocationNonce: "n"}
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete, Status: metav1.ConditionTrue, Reason: "Complete"})
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionFalse, Reason: "None"})
		for _, m := range mutate {
			m(h)
		}
	}
}

// TestReconciliationException is the gate's decision under an inventory
// quarantine: only UnresolvedOperations alone, on a host whose current,
// complete inventory reports no foreign machine, without restorePending,
// for an Active copy's Attach, Stage, CreateMachine or power-on that its
// entry still allows, is admitted, and then only as a repeat (retryOnly).
func TestReconciliationException(t *testing.T) {
	const uo, fm, ip = runtimev1alpha1.QuarantineUnresolvedOperations, runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineInventoryPending
	active := gatedInstance()
	target := gatedInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget })
	committed := gatedInstance(promotable)
	type op struct {
		op    gatedOp
		iface string
		inst  *runtimev1alpha1.MachineInstance
	}
	repeats := []op{{opCreate, "", active}, {opAttach, "eth0", active}, {opStage, "", active}, {opPowerOn, "", active}}
	others := []op{{opPrepare, "", target}, {opPromote, "eth0", committed}, {opPromote, "", committed}, {opAttach, "eth0", target}, {opCreate, "", target}}
	for _, tc := range []struct {
		name   string
		record []func(*runtimev1alpha1.HostAllocation)
		host   func(*runtimev1alpha1.Host)
		ops    []op
		reason string // "" admits the repeat
	}{
		{"UnresolvedOperations alone: the repeat", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(), repeats, ""},
		{"with an allocation reason too: the repeat of a matching entry",
			[]func(*runtimev1alpha1.HostAllocation){reasons(uo, runtimev1alpha1.QuarantineMissingReservation)}, inventoried(), repeats, ""},
		{"no other operation, nor a migration target's", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(), others,
			runtimev1alpha1.ReasonAllocationQuarantined},
		// No bypass for a foreign machine, an untrusted journal or a restore.
		{"ForeignMachines too", []func(*runtimev1alpha1.HostAllocation){reasons(fm, uo)}, inventoried(), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"InventoryPending too", []func(*runtimev1alpha1.HostAllocation){reasons(ip, uo)}, inventoried(), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		// JournalMissing too: even once the inventory is complete again, until
		// its fresh evidence removes the reason.
		{"JournalMissing too", []func(*runtimev1alpha1.HostAllocation){reasons(uo, runtimev1alpha1.QuarantineJournalMissing)}, inventoried(), repeats,
			runtimev1alpha1.ReasonAllocationQuarantined},
		{"restorePending", []func(*runtimev1alpha1.HostAllocation){reasons(uo), restorePending}, inventoried(), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"a foreign machine the record does not name yet", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(func(h *runtimev1alpha1.Host) {
			h.Status.Inventory.ForeignMachines = []runtimev1alpha1.ForeignMachine{{ID: "x", Name: "m-x", Reason: "NoCopy"}}
		}), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"ForeignMachines Unknown", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(func(h *runtimev1alpha1.Host) {
			h.Status.Conditions[1].Status = metav1.ConditionUnknown
		}), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"an incomplete inventory", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(func(h *runtimev1alpha1.Host) {
			h.Status.Conditions[0].Status = metav1.ConditionFalse
		}), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"an inventory of another incarnation", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, inventoried(func(h *runtimev1alpha1.Host) {
			h.Status.Inventory.HostUID = "old-uid"
		}), repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		{"no inventory", []func(*runtimev1alpha1.HostAllocation){reasons(uo)}, nil, repeats, runtimev1alpha1.ReasonAllocationQuarantined},
		// The activation checks still apply to the repeat.
		{"no entry", []func(*runtimev1alpha1.HostAllocation){reasons(uo), noEntry}, inventoried(), repeats, runtimev1alpha1.ReasonAllocationMissing},
		{"another epoch's entry", []func(*runtimev1alpha1.HostAllocation){reasons(uo), otherEpoch}, inventoried(), repeats, runtimev1alpha1.ReasonAllocationMissing},
		{"the record of another incarnation", []func(*runtimev1alpha1.HostAllocation){reasons(uo), otherHostUID}, inventoried(), repeats,
			runtimev1alpha1.ReasonAllocationMissing},
		{"no slot for the interface", []func(*runtimev1alpha1.HostAllocation){reasons(uo), noSlot}, inventoried(), []op{{opAttach, "eth0", active}},
			runtimev1alpha1.ReasonAllocationMissing},
		{"Overcommitted", []func(*runtimev1alpha1.HostAllocation){reasons(uo), overcommitted}, inventoried(),
			[]op{{opCreate, "", active}, {opAttach, "eth0", active}, {opPowerOn, "", active}}, runtimev1alpha1.ReasonOvercommitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, o := range tc.ops {
				host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: testHost, UID: testHostUID}}
				if tc.host != nil {
					tc.host(host)
				}
				a := allocation{hostUID: testHostUID, host: host, record: matching(o.inst)}
				for _, change := range tc.record {
					change(a.record)
				}
				retryOnly, refusal := a.decide(o.inst, o.op, o.iface, "evpn")
				got := ""
				if refusal != nil {
					got = refusal.Reason
				}
				if got != tc.reason || (got == "" && !retryOnly) {
					t.Errorf("%s (%s): refusal %q (%v), retryOnly %v; want %q", o.op, o.inst.Spec.Role, got, refusal, retryOnly, tc.reason)
				}
				if c := a.check(o.inst, o.op, o.iface, "evpn"); c == nil {
					t.Errorf("%s: check admitted it: only the gate's context tells the session a repeat", o.op)
				}
			}
		})
	}
}

// TestRetryOnlySession: under the gate's retry-only context the session
// makes a journaled call only as the exact repeat of an uncertain one, of
// the op the gate admitted, at an endpoint promising its safe retry; a
// call it refuses is not made, and reports the quarantine.
func TestRetryOnlySession(t *testing.T) {
	retry := func(op JournalOp) context.Context {
		return context.WithValue(context.Background(), retryOnlyKey{}, op)
	}
	setup := func(t *testing.T, ops ...string) (*fakeConn, networkpluginv1alpha1.NetworkPluginClient, *Journal) {
		s, j := newSession(t, initDir(t))
		f := promising(ops...)
		lossy := newLossy(f)
		c := networkpluginv1alpha1.NewNetworkPluginClient(s.Conn(lossy, func() string { return "evpn" }))
		lossy.hold[mAttach] = true
		_, _ = c.Attach(context.Background(), attachReq("i1")) // uncertain
		return f, c, j
	}
	refused := func(t *testing.T, err error) {
		t.Helper()
		var g *gateRefusal
		if !errors.As(err, &g) || g.Reason != runtimev1alpha1.ReasonAllocationQuarantined {
			t.Fatalf("got %v, want the quarantine's refusal", err)
		}
	}
	t.Run("the exact repeat is made, and resolves the operation", func(t *testing.T) {
		_, c, j := setup(t, capability.SafeRetryAttach)
		if _, err := c.Attach(retry(JournalAttach), attachReq("i1")); err != nil {
			t.Fatal(err)
		}
		if got := j.Unresolved(); len(got) != 0 {
			t.Fatalf("unresolved %+v", got)
		}
	})
	t.Run("a new attachment is not made", func(t *testing.T) {
		f, c, j := setup(t, capability.SafeRetryAttach)
		before := len(f.log())
		_, err := c.Attach(retry(JournalAttach), attachReq("i2"))
		refused(t, err)
		if got := f.log(); len(got) != before {
			t.Fatalf("calls %v: the refused Attach was made", got[before:])
		}
		if len(j.Unresolved()) != 1 {
			t.Fatal("the uncertain Attach stays")
		}
	})
	t.Run("the repeat at another epoch is not made", func(t *testing.T) {
		_, c, _ := setup(t, capability.SafeRetryAttach)
		other := attachReq("i1")
		other.Epoch = 2
		_, err := c.Attach(retry(JournalAttach), other)
		refused(t, err)
	})
	t.Run("not at an endpoint that does not promise its safe retry", func(t *testing.T) {
		_, c, j := setup(t)
		_, err := c.Attach(retry(JournalAttach), attachReq("i1"))
		refused(t, err)
		if len(j.Unresolved()) != 1 {
			t.Fatal("the uncertain Attach stays")
		}
	})
	t.Run("another op than the gate admitted is not made", func(t *testing.T) {
		_, c, _ := setup(t, capability.SafeRetryAttach)
		_, err := c.Attach(retry(JournalStage), attachReq("i1"))
		refused(t, err)
	})
	t.Run("a call the journal does not record is made", func(t *testing.T) {
		s, _ := newSession(t, initDir(t))
		f := &fakeConn{}
		m := machinev1alpha1.NewMachineRuntimeClient(s.Conn(f, nil))
		if _, err := m.GetMachine(retry(JournalCreateMachine), &machinev1alpha1.GetMachineRequest{Id: "i1"}); err != nil {
			t.Fatal(err)
		}
	})
}

// withSession routes the harness reconciler's MachineRuntime and evpn
// calls through a session of its journal, as the computelet does.
func (h *harness) withSession(t *testing.T) *Session {
	t.Helper()
	s := NewSession(h.r.journal)
	h.r.machines = machinev1alpha1.NewMachineRuntimeClient(s.Conn(h.machineConn, nil))
	conn := s.Conn(&countingConn{ClientConnInterface: h.networkConn, log: h.calls}, func() string { return "evpn" })
	h.r.eps.set(true, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}, map[string]pluginConn{"evpn": tapPlugin("evpn", conn)})
	return s
}

// TestQuarantineBeforeRetry (B7.4c: quarantine before retry → safe progress
// possible): an Attach whose deadline expired is Uncertain, and the host
// is quarantined UnresolvedOperations before its repeat. The reconcile
// still makes the exact repeat, which resolves it; it makes nothing new:
// the machine it would create next is refused, the copy reports the
// quarantine, and is looked at again.
func TestQuarantineBeforeRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		record   func(*runtimev1alpha1.HostAllocation)
		promise  bool
		resolved bool
	}{
		{"UnresolvedOperations: the repeat resolves it", reasons(runtimev1alpha1.QuarantineUnresolvedOperations), true, true},
		{"UnresolvedOperations at a plugin promising nothing: no repeat", reasons(runtimev1alpha1.QuarantineUnresolvedOperations), false, false},
		{"ForeignMachines too: no repeat", reasons(runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineUnresolvedOperations), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, gatedInstance(), boundGrant())
			h.withSession(t)
			if !tc.promise {
				h.network.SetCapability(capability.SafeRetry, "")
			}
			h.calls.failWith(attachMethod, status.Error(codes.DeadlineExceeded, "the call's deadline expired"))
			_, _ = h.reconcile(t)
			if got := unresolvedOps(h.r.journal); len(got) != 1 || got[0] != JournalAttach {
				t.Fatalf("unresolved %v, want the Attach", got)
			}
			h.calls.failWith(attachMethod, nil)
			h.allocation = tc.record
			h.hostView = inventoried()
			res, err := h.reconcile(t)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(h.r.journal.Unresolved()) == 0; got != tc.resolved {
				t.Fatalf("resolved %v, want %v (%v)", got, tc.resolved, h.r.journal.Unresolved())
			}
			wantAttaches := 1
			if tc.resolved {
				wantAttaches = 2
			}
			if n := h.calls.count(attachMethod); n != wantAttaches {
				t.Fatalf("%d Attach calls, want %d (%v)", n, wantAttaches, h.calls.methods())
			}
			if n := h.calls.count(createMachine); n != 0 {
				t.Fatalf("%d CreateMachine calls under the quarantine: a new machine is never made", n)
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonAllocationQuarantined {
				t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAllocationQuarantined)
			}
			if res.RequeueAfter != gateRetry {
				t.Fatalf("RequeueAfter %v, want %v", res.RequeueAfter, gateRetry)
			}
		})
	}
}
