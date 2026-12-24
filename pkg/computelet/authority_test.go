// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

var (
	deleteMethod  = machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName
	noAuthorities = map[string]*runtimev1alpha1.CellAuthority{
		"none":    nil,
		"expired": {ValidUntil: &metav1.Time{Time: time.Now().Add(-time.Minute).Truncate(time.Second)}},
		// Still ahead of the clock, but by less than the skew and margin.
		"within the skew": {ValidUntil: &metav1.Time{Time: time.Now().Add(2 * time.Second).Truncate(time.Second)}},
		"revoked":         {RevokedLoss: "loss-1", Message: "central declared the cell lost"},
	}
)

// TestAuthorityRefusesEveryGatedOperation is E1's table: without the cell's
// execution authority, each of the six gated operations is refused
// AuthorityUnavailable, on a record that admits them all, and whatever
// else the record says.
func TestAuthorityRefusesEveryGatedOperation(t *testing.T) {
	active := gatedInstance()
	target := gatedInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget })
	committed := gatedInstance(promotable)
	ops := []struct {
		op    gatedOp
		iface string
		inst  *runtimev1alpha1.MachineInstance
	}{{opCreate, "", active}, {opAttach, "eth0", active}, {opStage, "", active}, {opPowerOn, "", active},
		{opPrepare, "", target}, {opPromote, "eth0", committed}, {opPromote, "", committed}}
	for _, o := range ops {
		for _, change := range []func(*runtimev1alpha1.HostAllocation){nil, quarantine(runtimev1alpha1.QuarantineUnresolvedOperations), overcommitted} {
			a := allocation{hostUID: testHostUID, host: generated(), record: matching(o.inst), authority: "the cell's execution authority expired"}
			if change != nil {
				change(a.record)
			}
			if refusal := a.check(o.inst, o.op, o.iface, "evpn"); refusal == nil || refusal.Reason != runtimev1alpha1.ReasonAuthorityUnavailable {
				t.Errorf("%s (%s): %v, want %s", o.op, o.inst.Spec.Role, refusal, runtimev1alpha1.ReasonAuthorityUnavailable)
			}
		}
		a := allocation{hostUID: testHostUID, host: generated(), record: matching(o.inst)}
		if refusal := a.check(o.inst, o.op, o.iface, "evpn"); refusal != nil {
			t.Errorf("%s (%s) with authority: %v, want it made", o.op, o.inst.Spec.Role, refusal)
		}
	}
}

// TestNoActivationWithoutAuthority: a copy that would be created is not,
// none of its interfaces is attached, and its Ready says
// AuthorityUnavailable, until the cell holds authority again; nothing is
// rejected or released meanwhile.
func TestNoActivationWithoutAuthority(t *testing.T) {
	for name, a := range noAuthorities {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(), boundGrant())
			h.setAuthority(a)
			res, err := h.reconcile(t)
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if res.RequeueAfter <= 0 {
				t.Errorf("reconcile %+v, want a retry", res)
			}
			if n := h.calls.count(createMachine) + h.calls.count(attachMethod); n != 0 {
				t.Errorf("%d CreateMachine or Attach calls without authority, want none", n)
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonAuthorityUnavailable {
				t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAuthorityUnavailable)
			}
			h.expectEmpty(t)

			h.setAuthority(&runtimev1alpha1.CellAuthority{ValidUntil: &metav1.Time{Time: time.Now().Add(time.Hour).Truncate(time.Second)}})
			h.reconcileOK(t)
			if h.calls.count(createMachine) != 1 {
				t.Errorf("CreateMachine called %d times once the cell holds authority, want once", h.calls.count(createMachine))
			}
		})
	}
}

// TestPowerOnWithoutAuthority: a stopped machine whose copy asks for power
// is not powered on without authority.
func TestPowerOnWithoutAuthority(t *testing.T) {
	h := newHarness(t, boundInstance(), boundGrant(withFinalizer))
	h.running(t)
	h.power(t, machinev1alpha1.Power_POWER_OFF)
	h.setAuthority(nil)
	h.reconcileOK(t)
	if n := h.calls.count(updatePower); n != 0 {
		t.Errorf("UpdatePower called %d times without authority, want none", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonAuthorityUnavailable {
		t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAuthorityUnavailable)
	}
}

// TestAMachineThatIsGoneIsNotMadeAgainWithoutAuthority: a copy that ran and whose
// machine its runtime has no more, under the same generation of the host, is
// started again like a new one: with authority only.
func TestAMachineThatIsGoneIsNotMadeAgainWithoutAuthority(t *testing.T) {
	ran := func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Host, i.Status.State = "host-1", runtimev1alpha1.InstanceStateRunning
	}
	h := newHarness(t, boundInstance(ran), boundGrant(withFinalizer))
	h.running(t)
	h.reconcileOK(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
		t.Fatalf("Ready reason %q, want the machine running", got)
	}
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: ref}); err != nil {
		t.Fatal(err)
	}
	h.setAuthority(nil)
	before := h.calls.count(createMachine)
	h.reconcileOK(t)
	if n := h.calls.count(createMachine) - before; n != 0 {
		t.Errorf("%d CreateMachine calls without authority, want none", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonAuthorityUnavailable {
		t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAuthorityUnavailable)
	}
}

// TestKeepingAndCleanupNeedNoAuthority: adopting a running machine,
// powering one off and deleting a copy's machine all go on without
// authority: only new execution needs it.
func TestKeepingAndCleanupNeedNoAuthority(t *testing.T) {
	t.Run("adoption", func(t *testing.T) {
		h := newHarness(t, boundInstance(), boundGrant(withFinalizer))
		h.running(t)
		h.setAuthority(&runtimev1alpha1.CellAuthority{RevokedLoss: "loss-1"})
		h.reconcileOK(t)
		if got := h.readyReason(); got == runtimev1alpha1.ReasonAuthorityUnavailable {
			t.Errorf("a running machine reports %s", got)
		}
		// Adoption repeats what the machine has (idempotent, ungated by
		// design §4.8), and powers nothing on.
		if n := h.calls.count(updatePower); n != 0 {
			t.Errorf("%d UpdatePower calls adopting a running machine", n)
		}
	})
	t.Run("power off", func(t *testing.T) {
		h := newHarness(t, boundInstance(func(i *runtimev1alpha1.MachineInstance) { i.Spec.Power = runtimev1alpha1.PowerOff }), boundGrant(withFinalizer))
		h.running(t)
		h.setAuthority(&runtimev1alpha1.CellAuthority{RevokedLoss: "loss-1"})
		h.reconcileOK(t)
		if n := h.calls.count(updatePower); n != 1 {
			t.Errorf("UpdatePower called %d times to power off without authority, want once", n)
		}
	})
	t.Run("delete", func(t *testing.T) {
		h := newHarness(t, boundInstance(deleting), boundGrant(withFinalizer))
		h.running(t)
		h.setAuthority(nil)
		h.reconcileOK(t)
		if n := h.calls.count(deleteMethod); n != 1 {
			t.Errorf("DeleteMachine called %d times without authority, want once", n)
		}
		h.expectEmpty(t)
	})
}

// TestADeletedCopyIsNeverActivated: the broker deletes a stale copy before
// it renews the cell's authority, but this computelet's cache still shows
// the copy live. The authority is valid; the copy, read past the cache
// after it, is being deleted: nothing is created.
func TestADeletedCopyIsNeverActivated(t *testing.T) {
	h := newHarness(t, boundInstance(), boundGrant())
	h.apiserver(t, boundInstance(deleting), boundGrant())
	h.reconcileOK(t)
	if n := h.calls.count(createMachine) + h.calls.count(attachMethod); n != 0 {
		t.Errorf("%d CreateMachine or Attach calls for a copy the apiserver shows deleted, want none", n)
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonAuthorityUnavailable {
		t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonAuthorityUnavailable)
	}
}
