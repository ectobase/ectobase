// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"maps"
	"strconv"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
)

// liveRuntime are the capabilities of a MachineRuntime with the whole
// live-migration protocol, which the unit harness's runtime has.
var liveRuntime = map[string]string{
	capability.LiveMigration:                "true",
	capability.MigrationDurableCancellation: "true",
	capability.MigrationPausedReceive:       "true",
}

// LG.4: the runtime side refuses as the label does (TestMigrationLabels pins
// the label's conjunction): over all eight combinations of the three keys,
// a refusal unless all are "true", naming each missing key; and a refusal
// before any check passed.
func TestLiveMigrationRefusalNeedsTheWholeProtocol(t *testing.T) {
	keys := []string{capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive}
	for mask := range 1 << len(keys) {
		caps := map[string]string{}
		var missing []string
		for i, k := range keys {
			caps[k] = strconv.FormatBool(mask&(1<<i) != 0)
			if mask&(1<<i) == 0 {
				missing = append(missing, k)
			}
		}
		eps := &endpoints{}
		eps.setRuntime(caps)
		why := eps.LiveMigrationRefusal()
		if (why == "") != (len(missing) == 0) {
			t.Errorf("caps %v: LiveMigrationRefusal %q", caps, why)
		}
		for _, k := range missing {
			if !strings.Contains(why, k) {
				t.Errorf("caps %v: LiveMigrationRefusal %q does not name %s", caps, why, k)
			}
		}
	}
	if why := (&endpoints{}).LiveMigrationRefusal(); !strings.Contains(why, "unknown") {
		t.Errorf("before any check passed: %q, want a refusal", why)
	}
}

// LG.4, the runtime side: a target placed by a Host label that lagged its
// MachineRuntime is refused before anything is created or prepared for it,
// and reports MigrationTargetReady=False/LiveMigrationUnsupported, which
// central rolls back on (TargetRefused).
func TestATargetWhoseRuntimeLacksTheProtocolIsRefused(t *testing.T) {
	for _, missing := range []string{capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive} {
		t.Run(missing, func(t *testing.T) {
			target := func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Epoch, i.Spec.Role = 2, runtimev1alpha1.RoleMigrationTarget
				i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: receivedAttempt}
			}
			h := newHarness(t, gatedInstance(target), boundGrant(atEpoch2, withFinalizer))
			h.machines.Link(fake.NewMigrationLink())
			caps := maps.Clone(liveRuntime)
			caps[missing] = "false"
			h.r.eps.setRuntime(caps)
			_, _ = h.reconcile(t)
			for _, m := range []string{prepareMethod, createMachine} {
				if n := h.calls.count(m); n != 0 {
					t.Fatalf("%d %s calls on a runtime without %s, want none", n, m, missing)
				}
			}
			c := h.conditionApplied(runtimev1alpha1.ConditionMigrationTargetReady)
			if c == nil || *c.Status != metav1.ConditionFalse || *c.Reason != runtimev1alpha1.ReasonLiveMigrationUnsupported || !strings.Contains(*c.Message, missing) {
				t.Fatalf("MigrationTargetReady %+v, want False/%s naming %s", c, runtimev1alpha1.ReasonLiveMigrationUnsupported, missing)
			}
		})
	}
}

// LG.4, the runtime side: a source whose MachineRuntime lacks the protocol
// is never sent Migrate, and reports nothing about the attempt; with the
// protocol back, the same attempt migrates.
func TestASourceWhoseRuntimeLacksTheProtocolSendsNoMigrate(t *testing.T) {
	for _, missing := range []string{capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive} {
		t.Run(missing, func(t *testing.T) {
			h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
			h.acquire(t)
			caps := maps.Clone(liveRuntime)
			delete(caps, missing)
			h.r.eps.setRuntime(caps)
			_, err := h.reconcile(t)
			if err == nil || !strings.Contains(err.Error(), missing) {
				t.Fatalf("reconcile: %v, want a refusal naming %s", err, missing)
			}
			if n := h.calls.count(migrateMethod); n != 0 {
				t.Fatalf("%d Migrate calls on a runtime without %s, want none", n, missing)
			}
			if _, ok := h.r.journal.AttemptCalls(testAttempt); ok {
				t.Fatal("the attempt was journalled, though no Migrate was sent")
			}

			h.r.eps.setRuntime(liveRuntime)
			h.reconcileOK(t)
			if n := h.calls.count(migrateMethod); n != 1 {
				t.Fatalf("%d Migrate calls once the runtime has the protocol, want 1", n)
			}
		})
	}
}
