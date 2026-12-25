// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

var (
	earlier = metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	later   = metav1.NewTime(time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC))
)

func cond(t string, status metav1.ConditionStatus, reason string, gen int64, at metav1.Time) metav1.Condition {
	return metav1.Condition{Type: t, Status: status, Reason: reason, Message: reason, ObservedGeneration: gen, LastTransitionTime: at}
}

func centralInstance(gen int64, conditions ...metav1.Condition) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1", UID: "c-uid", Generation: gen},
		Status:     runtimev1alpha1.MachineInstanceStatus{Conditions: conditions},
	}
}

func poolCopy(gen int64, conditions ...metav1.Condition) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1", UID: "p-uid", Generation: gen},
		Status: runtimev1alpha1.MachineInstanceStatus{
			Host:       "host-1",
			State:      runtimev1alpha1.InstanceStateRunning,
			Conditions: conditions,
		},
	}
}

func TestCentralStatusFirstDelivery(t *testing.T) {
	assertJSON(t, CentralStatus(centralInstance(2), nil, later), `{
		"kind": "MachineInstance",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {"name": "web.e1", "namespace": "tenant-a", "uid": "c-uid"},
		"status": {"host": "", "state": "", "conditions": [{
			"type": "Delivered", "status": "True", "reason": "Delivered",
			"message": "delivered to its pool cluster", "observedGeneration": 2,
			"lastTransitionTime": "2026-12-05T11:00:00Z"
		}]}
	}`)
}

func TestCentralStatusReflectsCurrentConditions(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier))
	copied := poolCopy(5,
		cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 5, earlier),
		cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 5, later))

	got := CentralStatus(central, copied, later)
	if got == nil {
		t.Fatal("CentralStatus = nil, want a status")
	}
	if *got.Status.Host != "host-1" || *got.Status.State != runtimev1alpha1.InstanceStateRunning {
		t.Fatalf("host %q state %q, want host-1 Running", *got.Status.Host, *got.Status.State)
	}
	if len(got.Status.Conditions) != 3 {
		t.Fatalf("got %d conditions, want Delivered, HostScheduled and Ready", len(got.Status.Conditions))
	}
	for _, c := range got.Status.Conditions {
		if *c.ObservedGeneration != 2 {
			t.Errorf("%s observedGeneration = %d, want central's 2", *c.Type, *c.ObservedGeneration)
		}
		if *c.Type == runtimev1alpha1.ConditionDelivered && !c.LastTransitionTime.Equal(&earlier) {
			t.Errorf("Delivered lastTransitionTime = %v, want it kept at %v", c.LastTransitionTime, earlier)
		}
	}
}

func TestCentralStatusKeepsTheLastReflectionOfAStaleCondition(t *testing.T) {
	shown := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 1, earlier)
	central := centralInstance(2,
		cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier),
		shown)
	// The copy's Ready was computed for generation 4, before the spec change
	// that took the copy to generation 5.
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonPending, 4, later))

	got := CentralStatus(central, copied, later)
	if got == nil {
		t.Fatal("CentralStatus = nil, want a status (Delivered is stale)")
	}
	for _, c := range got.Status.Conditions {
		if *c.Type == runtimev1alpha1.ConditionReady {
			if *c.Status != metav1.ConditionTrue || *c.ObservedGeneration != 1 {
				t.Fatalf("Ready = %s at generation %d, want central's last reflection (True at 1)", *c.Status, *c.ObservedGeneration)
			}
			return
		}
	}
	t.Fatal("Ready was dropped; the broker owns it and must keep applying it")
}

func TestCentralStatusUnchanged(t *testing.T) {
	ready := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 3, earlier)
	central := centralInstance(3,
		metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
			Message: "delivered to its pool cluster", ObservedGeneration: 3, LastTransitionTime: earlier},
		ready)
	central.Status.Host, central.Status.State = "host-1", runtimev1alpha1.InstanceStateRunning
	copied := poolCopy(7, cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 7, earlier))

	if got := CentralStatus(central, copied, later); got != nil {
		t.Fatalf("CentralStatus = %+v, want nil: central already shows it", got)
	}
	if meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionHostScheduled) != nil {
		t.Fatal("test setup: central must not show HostScheduled")
	}
}

// shownCentral returns a central instance that shows everything the broker
// would reflect from copied, which reports Ready at its generation 7.
func shownCentral(host string, state runtimev1alpha1.InstanceState) (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.MachineInstance) {
	central := centralInstance(3,
		metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
			Message: "delivered to its pool cluster", ObservedGeneration: 3, LastTransitionTime: earlier},
		cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 3, earlier))
	central.Status.Host, central.Status.State = host, state
	copied := poolCopy(7, cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 7, earlier))
	return central, copied
}

func TestCentralStatusReflectsAChangeOfHostOrStateAlone(t *testing.T) {
	running := runtimev1alpha1.InstanceStateRunning
	tests := []struct {
		name                    string
		centralHost, copyHost   string
		centralState, copyState runtimev1alpha1.InstanceState
	}{
		{"only the host differs", "host-2", "host-1", running, running},
		{"only the state differs", "host-1", "host-1", runtimev1alpha1.InstanceStatePending, running},
		{"the copy clears its host", "host-1", "", running, running},
		{"the copy clears its state", "host-1", "host-1", running, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			central, copied := shownCentral(tc.centralHost, tc.centralState)
			copied.Status.Host, copied.Status.State = tc.copyHost, tc.copyState
			got := CentralStatus(central, copied, later)
			if got == nil {
				t.Fatal("CentralStatus = nil, want the copy's host and state reflected")
			}
			// Both are always written, empty ones included, so a cleared
			// host or state is written as cleared.
			if got.Status.Host == nil || *got.Status.Host != tc.copyHost {
				t.Errorf("host = %v, want %q written", got.Status.Host, tc.copyHost)
			}
			if got.Status.State == nil || *got.Status.State != tc.copyState {
				t.Errorf("state = %v, want %q written", got.Status.State, tc.copyState)
			}
		})
	}
}

func TestCentralStatusReflectsAChangedConditionMessageOrTransition(t *testing.T) {
	tests := map[string]func(c *metav1.Condition){
		"message":            func(c *metav1.Condition) { c.Message = "changed" },
		"lastTransitionTime": func(c *metav1.Condition) { c.LastTransitionTime = later },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
			if CentralStatus(central, copied, later) != nil {
				t.Fatal("test setup: central must already show the copy")
			}
			mutate(&copied.Status.Conditions[0])
			got := CentralStatus(central, copied, later)
			if got == nil {
				t.Fatalf("CentralStatus = nil, want Ready reflected with its new %s", name)
			}
			for _, c := range got.Status.Conditions {
				if *c.Type == runtimev1alpha1.ConditionReady {
					if *c.Message != copied.Status.Conditions[0].Message || !c.LastTransitionTime.Equal(&copied.Status.Conditions[0].LastTransitionTime) {
						t.Fatalf("Ready = %+v, want the copy's", c)
					}
					return
				}
			}
			t.Fatal("Ready not reflected")
		})
	}
}

func TestReflectedCopy(t *testing.T) {
	applied := func(uid types.UID, gen int64) *runtimeac.MachineInstanceApplyConfiguration {
		a := runtimeac.MachineInstance("web.e1", "tenant-a")
		a.UID, a.Generation = &uid, &gen
		return a
	}
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 5, earlier))

	t.Run("nothing on a first delivery", func(t *testing.T) {
		if got := reflectedCopy(nil, applied("p-uid", 1)); got != nil {
			t.Fatalf("got %+v, want nil", got)
		}
	})

	t.Run("judged at the generation the apply left the copy at", func(t *testing.T) {
		got := reflectedCopy(copied, applied("p-uid", 6))
		if got == nil || got.Generation != 6 {
			t.Fatalf("got %+v, want the copy at generation 6", got)
		}
		if copied.Generation != 5 {
			t.Fatalf("the copy as read was changed to generation %d", copied.Generation)
		}
		// So the copy's Ready, computed for generation 5, is stale and
		// central keeps its last reflection.
		central := centralInstance(2, cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonPending, 2, earlier))
		for _, c := range CentralStatus(central, got, later).Status.Conditions {
			if *c.Type == runtimev1alpha1.ConditionReady && *c.Status != metav1.ConditionFalse {
				t.Fatalf("a stale Ready was reflected: %s", *c.Status)
			}
		}
	})

	t.Run("nothing when the copy was re-created between the read and the apply", func(t *testing.T) {
		if got := reflectedCopy(copied, applied("new-uid", 1)); got != nil {
			t.Fatalf("got %+v, want nil: the re-created copy reports nothing yet", got)
		}
	})
}

// TestCentralStatusReflectsRecoveryRequested pins that a recovery request
// the hostwatch put on the copy reaches central, stamped with central's
// generation, as HostScheduled and Ready do.
func TestCentralStatusReflectsRecoveryRequested(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 2, earlier))
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, 5, later))

	got := CentralStatus(central, copied, later)
	if got == nil {
		t.Fatal("CentralStatus = nil, want the request reflected")
	}
	var reflected bool
	for _, c := range got.Status.Conditions {
		if *c.Type != runtimev1alpha1.ConditionRecoveryRequested {
			continue
		}
		reflected = true
		if *c.Status != metav1.ConditionTrue || *c.Reason != runtimev1alpha1.ReasonHostLost || *c.ObservedGeneration != 2 {
			t.Errorf("RecoveryRequested = %s/%s at %d, want True/HostLost at central's 2", *c.Status, *c.Reason, *c.ObservedGeneration)
		}
	}
	if !reflected {
		t.Fatal("RecoveryRequested was not reflected")
	}

	stale := poolCopy(6, cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, 5, later))
	if got := CentralStatus(central, stale, later); got != nil {
		for _, c := range got.Status.Conditions {
			if *c.Type == runtimev1alpha1.ConditionRecoveryRequested {
				t.Fatal("a request not current for the copy was reflected")
			}
		}
	}
}

func TestCentralStatusReflectsTheMigrationReportAndHostFacts(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier))
	copied := poolCopy(5,
		cond(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonDrain, 5, later),
		cond(runtimev1alpha1.ConditionPromoted, metav1.ConditionTrue, runtimev1alpha1.ReasonPromoted, 5, later))
	copied.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationSucceeded, DurableWrites: true}
	facts := &HostFacts{Capabilities: []string{runtimev1alpha1.HostCapabilityLiveMigration}, MigrationGroup: "g1", Draining: true, Addresses: []string{"10.0.0.1", "fd00::1"},
		Ref: &runtimev1alpha1.HostReference{Name: "host-1", UID: "h1", Generation: "x"}}

	got := CentralStatusWith(central, copied, facts, later)
	if got == nil {
		t.Fatal("CentralStatusWith = nil, want a status")
	}
	if *got.Status.Migration.TargetEndpoint != "fake://t" || *got.Status.Migration.Phase != runtimev1alpha1.InstanceMigrationSucceeded || !*got.Status.Migration.DurableWrites {
		t.Errorf("migration = %+v", got.Status.Migration)
	}
	if !slices.Equal(got.Status.HostCapabilities, []string{runtimev1alpha1.HostCapabilityLiveMigration}) ||
		*got.Status.HostMigrationGroup != "g1" || !*got.Status.HostDraining {
		t.Errorf("host facts: %v %v %v", got.Status.HostCapabilities, got.Status.HostMigrationGroup, got.Status.HostDraining)
	}
	if ref := got.Status.HostRef; ref == nil || *ref.Name != "host-1" || *ref.UID != "h1" {
		t.Errorf("host ref = %+v, want the host's", ref)
	}
	if !slices.Equal(got.Status.HostAddresses, []string{"10.0.0.1", "fd00::1"}) {
		t.Errorf("host addresses = %v, want the host's", got.Status.HostAddresses)
	}
	types := map[string]bool{}
	for _, c := range got.Status.Conditions {
		types[*c.Type] = true
	}
	if !types[runtimev1alpha1.ConditionMigrationRequested] || !types[runtimev1alpha1.ConditionPromoted] {
		t.Errorf("conditions %v, want MigrationRequested and Promoted reflected", types)
	}
}

func TestCentralStatusWithdrawsAMigrationRequestTheCopyNoLongerHas(t *testing.T) {
	asked := cond(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonDrain, 3, earlier)
	ready := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 3, earlier)
	central := centralInstance(3, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 3, earlier), asked, ready)
	central.Status.HostDraining = true
	copied := poolCopy(7) // the drain ended: no MigrationRequested, and no Ready at all

	got := CentralStatusWith(central, copied, &HostFacts{}, later)
	if got == nil {
		t.Fatal("CentralStatusWith = nil, want the request withdrawn")
	}
	for _, c := range got.Status.Conditions {
		if *c.Type == runtimev1alpha1.ConditionMigrationRequested {
			t.Fatal("MigrationRequested is still reflected")
		}
	}
	readyKept := false
	for _, c := range got.Status.Conditions {
		readyKept = readyKept || *c.Type == runtimev1alpha1.ConditionReady
	}
	if !readyKept {
		t.Error("Ready keeps central's last reflection while the copy has none, as before")
	}
	if got.Status.HostDraining != nil {
		t.Error("an empty fact is left out, which removes it")
	}
	if got.Status.HostAddresses != nil {
		t.Error("empty host addresses are left out, which removes them")
	}
}

// A lost host returned, and its cell took back what it had said of the recovery: a request,
// or that it holds one back. Central is not to wait for that host, or take it for lost, any
// longer. But it keeps what it knows while nobody took it back.
func TestCentralStatusWithdrawsWhatWasSaidOfALostHost(t *testing.T) {
	bound, anew := poolCopy(7), poolCopy(7)
	bound.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "host-1", UID: "h1", Generation: "x"}
	for _, tt := range []struct {
		name   string
		status metav1.ConditionStatus
		reason string
		copied *runtimev1alpha1.MachineInstance
		kept   bool
	}{
		{"a request", metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, bound, false},
		{"the brake's word", metav1.ConditionFalse, runtimev1alpha1.ReasonHostsLost, bound, false},
		{"a copy made anew, on no host yet", metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, anew, true},
		{"a copy that is not known", metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, nil, true},
		{"the computelet's request, which nobody takes back", metav1.ConditionTrue, runtimev1alpha1.ReasonTerminated, bound, true},
	} {
		central := centralInstance(3, cond(runtimev1alpha1.ConditionRecoveryRequested, tt.status, tt.reason, 3, earlier))
		got := CentralStatusWith(central, tt.copied, nil, later)
		if got == nil {
			t.Fatalf("%s: CentralStatusWith = nil", tt.name)
		}
		if kept := slices.ContainsFunc(got.Status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool {
			return *c.Type == runtimev1alpha1.ConditionRecoveryRequested && *c.Reason == tt.reason
		}); kept != tt.kept {
			t.Errorf("%s: central keeps RecoveryRequested: %t, want %t", tt.name, kept, tt.kept)
		}
	}
}

func TestCentralStatusKeepsTheLastHostFactsWhileUnknown(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.HostCapabilities, central.Status.HostMigrationGroup = []string{runtimev1alpha1.HostCapabilityLiveMigration}, "g1"
	central.Status.HostAddresses = []string{"10.0.0.1"}
	central.Status.HostRef = &runtimev1alpha1.HostReference{Name: "host-1", UID: "h1", Generation: "x"}
	if got := CentralStatusWith(central, copied, nil, later); got != nil {
		t.Fatalf("unknown facts keep central's reflection: %+v", got)
	}
}

func TestFactsOf(t *testing.T) {
	h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
		runtimev1alpha1.LabelLiveMigration: "true", runtimev1alpha1.LabelMigrationGroup: "g1",
	}}, Spec: runtimev1alpha1.HostSpec{Drain: true}}
	got := FactsOf(h)
	if !slices.Equal(got.Capabilities, []string{runtimev1alpha1.HostCapabilityLiveMigration}) || got.MigrationGroup != "g1" || !got.Draining {
		t.Fatalf("FactsOf = %+v", got)
	}
	if got := FactsOf(&runtimev1alpha1.Host{}); len(got.Capabilities) != 0 || got.MigrationGroup != "" || got.Draining || got.Addresses != nil {
		t.Fatalf("a plain host: %+v", got)
	}
}

func TestCentralStatusClearsAMigrationReportTheCopyCleared(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationRunning}
	got := CentralStatusWith(central, copied, nil, later)
	if got == nil {
		t.Fatal("CentralStatusWith = nil, want the report cleared")
	}
	if got.Status.Migration != nil {
		t.Fatalf("migration = %+v, want it left out, which removes it", got.Status.Migration)
	}
}

// Central refuses a message of more than 1024 bytes, and with it the whole report. So the
// broker cuts it, once: what central shows then is not written again.
func TestReportsCutLongMessages(t *testing.T) {
	long := strings.Repeat("ü", runtimev1alpha1.MaxReportedMessageLength)
	cut := cutMessage("x" + long)
	if len(cut) > runtimev1alpha1.MaxReportedMessageLength || !utf8.ValidString(cut) || !strings.HasPrefix(cut, "xüü") || !strings.HasSuffix(cut, "ü [cut]") {
		t.Errorf("cut to %d bytes: %q", len(cut), cut)
	}
	if fits := long[:runtimev1alpha1.MaxReportedMessageLength]; cutMessage(fits) != fits {
		t.Error("a message that fits was cut")
	}

	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	copied.Status.Conditions[0].Message = long
	copied.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Phase: runtimev1alpha1.InstanceMigrationFailed, Message: long}
	got := CentralStatusWith(central, copied, nil, later)
	if got == nil || *got.Status.Migration.Message != cutMessage(long) || *got.Status.Conditions[1].Message != cutMessage(long) {
		t.Fatalf("CentralStatusWith = %+v, want both messages cut", got)
	}
	if copied.Status.Migration.Message != long || copied.Status.Conditions[0].Message != long {
		t.Error("the copy itself was cut")
	}
	meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionReady).Message = cutMessage(long)
	central.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Phase: runtimev1alpha1.InstanceMigrationFailed, Message: cutMessage(long)}
	if got := CentralStatusWith(central, copied, nil, later); got != nil {
		t.Fatalf("the same report was written again: %+v", got.Status)
	}

	assignment := func(message string) *runtimev1alpha1.MachineInstance {
		a := poolCopy(1)
		a.Spec.Role = runtimev1alpha1.RoleAssignment
		a.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2, Handover: &runtimev1alpha1.ExecutionHandover{AttemptID: "a", State: runtimev1alpha1.HandoverReceiving, Message: message}}
		return a
	}
	central = assignment("")
	if got := AssignmentStatus(central, assignment(long), nil, nil, later); got == nil || *got.Status.Execution.Handover.Message != cutMessage(long) {
		t.Fatalf("AssignmentStatus = %+v, want the handover's message cut", got)
	}
}

func TestCentralStatusReflectsAChangeOfTheMigrationReportAlone(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationRunning}
	copied.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: runtimev1alpha1.InstanceMigrationSucceeded}
	got := CentralStatusWith(central, copied, nil, later)
	if got == nil {
		t.Fatal("CentralStatusWith = nil, want the new phase written")
	}
	if *got.Status.Migration.Phase != runtimev1alpha1.InstanceMigrationSucceeded {
		t.Fatalf("migration = %+v, want the copy's", got.Status.Migration)
	}
	copied.Status.Migration.Phase = runtimev1alpha1.InstanceMigrationRunning
	if got := CentralStatusWith(central, copied, nil, later); got != nil {
		t.Fatalf("an unchanged report was written again: %+v", got.Status)
	}
}

// TestCentralStatusReflectsAChangeOfHostAddresses: a change of the host's
// addresses alone is reflected.
func TestCentralStatusReflectsAChangeOfHostAddresses(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.HostAddresses = []string{"10.0.0.1"}
	if got := CentralStatusWith(central, copied, &HostFacts{Addresses: []string{"10.0.0.1"}}, later); got != nil {
		t.Fatalf("unchanged addresses: %+v, want nothing to write", got)
	}
	got := CentralStatusWith(central, copied, &HostFacts{Addresses: []string{"10.0.0.2"}}, later)
	if got == nil || !slices.Equal(got.Status.HostAddresses, []string{"10.0.0.2"}) {
		t.Fatalf("CentralStatusWith = %+v, want the new addresses", got)
	}
}

// TestCentralStatusReflectsTheEndOfAGeneration: the hostwatch's answer alone is
// reflected, and stays when a copy made anew does not have it: what is over stays over.
func TestCentralStatusReflectsTheEndOfAGeneration(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	copied.Status.EndedHostGeneration = "x"
	got := CentralStatusWith(central, copied, nil, later)
	if got == nil || got.Status.EndedHostGeneration == nil || *got.Status.EndedHostGeneration != "x" {
		t.Fatalf("CentralStatusWith = %+v, want the answer", got)
	}
	central.Status.EndedHostGeneration, copied.Status.EndedHostGeneration = "x", ""
	copied.Status.Host = "host-2"
	got = CentralStatusWith(central, copied, nil, later)
	if got == nil || got.Status.EndedHostGeneration == nil || *got.Status.EndedHostGeneration != "x" {
		t.Fatalf("CentralStatusWith = %+v, want the answer kept", got)
	}
}
