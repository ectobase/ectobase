// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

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

func TestPlaceStatusFirstDelivery(t *testing.T) {
	assertJSON(t, PlaceStatus(centralInstance(2), nil, nil, later), `{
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

func TestPlaceStatusReflectsCurrentConditions(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier))
	copied := poolCopy(5,
		cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 5, earlier),
		cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionFalse, runtimev1alpha1.ReasonHostsLost, 5, later),
		// Nothing runs at a place: these are not for central.
		cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 5, later),
		cond(runtimev1alpha1.ConditionMigrationRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonDrain, 5, later))

	got := PlaceStatus(central, copied, nil, later)
	if got == nil {
		t.Fatal("PlaceStatus = nil, want a status")
	}
	if *got.Status.Host != "host-1" || *got.Status.State != runtimev1alpha1.InstanceStateRunning {
		t.Fatalf("host %q state %q, want host-1 Running", *got.Status.Host, *got.Status.State)
	}
	if len(got.Status.Conditions) != 3 {
		t.Fatalf("got %d conditions, want Delivered, HostScheduled and RecoveryRequested", len(got.Status.Conditions))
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

func TestPlaceStatusKeepsTheLastReflectionOfAStaleCondition(t *testing.T) {
	shown := cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 1, earlier)
	central := centralInstance(2,
		cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier),
		shown)
	// The copy's HostScheduled was computed for generation 4, before the spec change
	// that took the copy to generation 5.
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, 4, later))

	got := PlaceStatus(central, copied, nil, later)
	if got == nil {
		t.Fatal("PlaceStatus = nil, want a status (Delivered is stale)")
	}
	for _, c := range got.Status.Conditions {
		if *c.Type == runtimev1alpha1.ConditionHostScheduled {
			if *c.Status != metav1.ConditionTrue || *c.ObservedGeneration != 1 {
				t.Fatalf("HostScheduled = %s at generation %d, want central's last reflection (True at 1)", *c.Status, *c.ObservedGeneration)
			}
			return
		}
	}
	t.Fatal("HostScheduled was dropped; the cell agent owns it and must keep applying it")
}

func TestPlaceStatusUnchanged(t *testing.T) {
	ready := cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 3, earlier)
	central := centralInstance(3,
		metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
			Message: "delivered to its pool cluster", ObservedGeneration: 3, LastTransitionTime: earlier},
		ready)
	central.Status.Host, central.Status.State = "host-1", runtimev1alpha1.InstanceStateRunning
	copied := poolCopy(7, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 7, earlier))

	if got := PlaceStatus(central, copied, nil, later); got != nil {
		t.Fatalf("PlaceStatus = %+v, want nil: central already shows it", got)
	}
}

// shownCentral returns a central instance that shows everything the cell agent
// would reflect from copied, which reports HostScheduled at its generation 7.
func shownCentral(host string, state runtimev1alpha1.InstanceState) (*runtimev1alpha1.MachineInstance, *runtimev1alpha1.MachineInstance) {
	central := centralInstance(3,
		metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
			Message: "delivered to its pool cluster", ObservedGeneration: 3, LastTransitionTime: earlier},
		cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 3, earlier))
	central.Status.Host, central.Status.State = host, state
	copied := poolCopy(7, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 7, earlier))
	return central, copied
}

func TestPlaceStatusReflectsAChangeOfHostOrStateAlone(t *testing.T) {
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
			got := PlaceStatus(central, copied, nil, later)
			if got == nil {
				t.Fatal("PlaceStatus = nil, want the copy's host and state reflected")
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

func TestPlaceStatusReflectsAChangedConditionMessageOrTransition(t *testing.T) {
	tests := map[string]func(c *metav1.Condition){
		"message":            func(c *metav1.Condition) { c.Message = "changed" },
		"lastTransitionTime": func(c *metav1.Condition) { c.LastTransitionTime = later },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
			if PlaceStatus(central, copied, nil, later) != nil {
				t.Fatal("test setup: central must already show the copy")
			}
			mutate(&copied.Status.Conditions[0])
			got := PlaceStatus(central, copied, nil, later)
			if got == nil {
				t.Fatalf("PlaceStatus = nil, want HostScheduled reflected with its new %s", name)
			}
			for _, c := range got.Status.Conditions {
				if *c.Type == runtimev1alpha1.ConditionHostScheduled {
					if *c.Message != copied.Status.Conditions[0].Message || !c.LastTransitionTime.Equal(&copied.Status.Conditions[0].LastTransitionTime) {
						t.Fatalf("HostScheduled = %+v, want the copy's", c)
					}
					return
				}
			}
			t.Fatal("HostScheduled not reflected")
		})
	}
}

func TestReflectedCopy(t *testing.T) {
	applied := func(uid types.UID, gen int64) *runtimeac.MachineInstanceApplyConfiguration {
		a := runtimeac.MachineInstance("web.e1", "tenant-a")
		a.UID, a.Generation = &uid, &gen
		return a
	}
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 5, earlier))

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
		// So the copy's HostScheduled, computed for generation 5, is stale and
		// central keeps its last reflection.
		central := centralInstance(2, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, 2, earlier))
		for _, c := range PlaceStatus(central, got, nil, later).Status.Conditions {
			if *c.Type == runtimev1alpha1.ConditionHostScheduled && *c.Status != metav1.ConditionFalse {
				t.Fatalf("a stale HostScheduled was reflected: %s", *c.Status)
			}
		}
	})

	t.Run("nothing when the copy was re-created between the read and the apply", func(t *testing.T) {
		if got := reflectedCopy(copied, applied("new-uid", 1)); got != nil {
			t.Fatalf("got %+v, want nil: the re-created copy reports nothing yet", got)
		}
	})
}

// TestPlaceStatusReflectsRecoveryRequested pins that a recovery request
// the hostwatch put on the copy reaches central, stamped with central's
// generation, as HostScheduled does.
func TestPlaceStatusReflectsRecoveryRequested(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 2, earlier))
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionRecoveryRequested, metav1.ConditionTrue, runtimev1alpha1.ReasonHostLost, 5, later))

	got := PlaceStatus(central, copied, nil, later)
	if got == nil {
		t.Fatal("PlaceStatus = nil, want the request reflected")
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
	if got := PlaceStatus(central, stale, nil, later); got != nil {
		for _, c := range got.Status.Conditions {
			if *c.Type == runtimev1alpha1.ConditionRecoveryRequested {
				t.Fatal("a request not current for the copy was reflected")
			}
		}
	}
}

func TestPlaceStatusReflectsTheHostFacts(t *testing.T) {
	central := centralInstance(2, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 1, earlier))
	copied := poolCopy(5)
	facts := &HostFacts{Capabilities: []string{runtimev1alpha1.HostCapabilityLiveMigration}, MigrationGroup: "g1", Draining: true, Addresses: []string{"10.0.0.1", "fd00::1"},
		Ref: &runtimev1alpha1.HostReference{Name: "host-1", UID: "h1", Generation: "x"}}

	got := PlaceStatus(central, copied, facts, later)
	if got == nil {
		t.Fatal("PlaceStatus = nil, want a status")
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
}

// What the copy says nothing of stays as central shows it, and what its host has no more goes.
func TestPlaceStatusKeepsAConditionTheCopyDoesNotHave(t *testing.T) {
	central := centralInstance(3, cond(runtimev1alpha1.ConditionDelivered, metav1.ConditionTrue, runtimev1alpha1.ReasonDelivered, 3, earlier),
		cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 3, earlier))
	central.Status.HostDraining, central.Status.HostAddresses = true, []string{"10.0.0.1"}

	got := PlaceStatus(central, poolCopy(7), &HostFacts{}, later)
	if got == nil {
		t.Fatal("PlaceStatus = nil, want the end of the drain written")
	}
	if !slices.ContainsFunc(got.Status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool {
		return *c.Type == runtimev1alpha1.ConditionHostScheduled
	}) {
		t.Error("HostScheduled does not keep central's last reflection while the copy has none")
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
func TestPlaceStatusWithdrawsWhatWasSaidOfALostHost(t *testing.T) {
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
		got := PlaceStatus(central, tt.copied, nil, later)
		if got == nil {
			t.Fatalf("%s: PlaceStatus = nil", tt.name)
		}
		if kept := slices.ContainsFunc(got.Status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool {
			return *c.Type == runtimev1alpha1.ConditionRecoveryRequested && *c.Reason == tt.reason
		}); kept != tt.kept {
			t.Errorf("%s: central keeps RecoveryRequested: %t, want %t", tt.name, kept, tt.kept)
		}
	}
}

func TestPlaceStatusKeepsTheLastHostFactsWhileUnknown(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.HostCapabilities, central.Status.HostMigrationGroup = []string{runtimev1alpha1.HostCapabilityLiveMigration}, "g1"
	central.Status.HostAddresses = []string{"10.0.0.1"}
	central.Status.HostRef = &runtimev1alpha1.HostReference{Name: "host-1", UID: "h1", Generation: "x"}
	if got := PlaceStatus(central, copied, nil, later); got != nil {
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

// Central refuses a message of more than 1024 bytes, and with it the whole report. So the
// cell agent cuts it, once: what central shows then is not written again.
func TestReportsCutLongMessages(t *testing.T) {
	long := strings.Repeat("ü", runtimev1alpha1.MaxReportedMessageLength)
	do := "; then annotate it" // what to do often comes last
	for _, m := range []string{"x" + long + do, long + do, "x" + long + do + "!", long + do + "!"} {
		cut := cutMessage(m)
		if len(cut) > runtimev1alpha1.MaxReportedMessageLength || len(cut) < runtimev1alpha1.MaxReportedMessageLength-2 || !utf8.ValidString(cut) ||
			!strings.HasPrefix(cut, m[:101]) && !strings.HasPrefix(cut, m[:100]) || !strings.HasSuffix(cut, m[len(m)-101:]) && !strings.HasSuffix(cut, m[len(m)-100:]) ||
			!strings.Contains(cut, "ü [...] ü") {
			t.Errorf("cut to %d bytes: %q", len(cut), cut)
		}
	}
	if fits := long[:runtimev1alpha1.MaxReportedMessageLength]; cutMessage(fits) != fits {
		t.Error("a message that fits was cut")
	}

	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	copied.Status.Conditions[0].Message = long
	got := PlaceStatus(central, copied, nil, later)
	if got == nil || *got.Status.Conditions[1].Message != cutMessage(long) {
		t.Fatalf("PlaceStatus = %+v, want the message cut", got)
	}
	if copied.Status.Conditions[0].Message != long {
		t.Error("the copy itself was cut")
	}
	meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionHostScheduled).Message = cutMessage(long)
	if got := PlaceStatus(central, copied, nil, later); got != nil {
		t.Fatalf("the same report was written again: %+v", got.Status)
	}

	assignment := func(message string) *runtimev1alpha1.MachineInstance {
		a := poolCopy(1)
		a.Spec.Role = runtimev1alpha1.RoleAssignment
		a.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2, Handover: &runtimev1alpha1.ExecutionHandover{AttemptID: "a", State: runtimev1alpha1.HandoverReceiving, Message: message}}
		return a
	}
	central = assignment("")
	if got := AssignmentStatus(central, assignment(long), nil, nil, "", later); got == nil || *got.Status.Execution.Handover.Message != cutMessage(long) {
		t.Fatalf("AssignmentStatus = %+v, want the handover's message cut", got)
	}
}

// TestAssignmentStatusReportsTheDisks: central gets what the execution says of its disks, with
// messages that it takes, and nothing twice. A new execution has said nothing yet, so what the
// last one said goes. What is not known here stays.
func TestAssignmentStatusReportsTheDisks(t *testing.T) {
	disk := func(message string) []runtimev1alpha1.InstanceVolumeStatus {
		return []runtimev1alpha1.InstanceVolumeStatus{{Name: "data", VolumeUID: "v", Epoch: 3, Attached: true, Message: message}}
	}
	central := poolCopy(1)
	central.Spec.Role = runtimev1alpha1.RoleAssignment
	central.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2}
	copied, runs := central.DeepCopy(), poolCopy(1)
	long := strings.Repeat("x", 2*runtimev1alpha1.MaxReportedMessageLength)
	runs.Status.Volumes = disk(long)
	got := AssignmentStatus(central, copied, runs, nil, "", later)
	if got == nil || len(got.Status.Volumes) != 1 {
		t.Fatalf("AssignmentStatus = %+v, want the disk", got)
	}
	v := got.Status.Volumes[0]
	if *v.Name != "data" || *v.VolumeUID != "v" || *v.Epoch != 3 || !*v.Attached || *v.Message != cutMessage(long) {
		t.Errorf("the disk: %+v", v)
	}
	if runs.Status.Volumes[0].Message != long {
		t.Error("the execution itself was changed")
	}

	central.Status.Volumes = disk(cutMessage(long))
	if got := AssignmentStatus(central, copied, runs, nil, "", later); got != nil && len(got.Status.Volumes) != 1 {
		t.Errorf("the disk is gone: %+v", got.Status)
	}
	if got := AssignmentStatus(central, copied, poolCopy(1), nil, "", later); got == nil || len(got.Status.Volumes) != 0 {
		t.Errorf("a new execution: %+v, want no disk", got)
	}
	if got := AssignmentStatus(central, nil, nil, nil, "", later); got != nil && len(got.Status.Volumes) != 1 {
		t.Errorf("a copy that is not known: %+v, want the disk kept", got)
	}
}

// TestPlaceStatusReflectsAChangeOfHostAddresses: a change of the host's
// addresses alone is reflected.
func TestPlaceStatusReflectsAChangeOfHostAddresses(t *testing.T) {
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.HostAddresses = []string{"10.0.0.1"}
	if got := PlaceStatus(central, copied, &HostFacts{Addresses: []string{"10.0.0.1"}}, later); got != nil {
		t.Fatalf("unchanged addresses: %+v, want nothing to write", got)
	}
	got := PlaceStatus(central, copied, &HostFacts{Addresses: []string{"10.0.0.2"}}, later)
	if got == nil || !slices.Equal(got.Status.HostAddresses, []string{"10.0.0.2"}) {
		t.Fatalf("PlaceStatus = %+v, want the new addresses", got)
	}
}

// TestAssignmentStatusReportsTheInterfaces: central hears that the VM has other interfaces than
// its Machine: from its host, and from the cell itself of one that it has not given to the VM.
// The word goes with what it says, and with the execution.
func TestAssignmentStatusReportsTheInterfaces(t *testing.T) {
	const plugged = runtimev1alpha1.ConditionInterfacesPlugged
	named := func(names ...string) (out []runtimev1alpha1.InstanceInterface) {
		for _, n := range names {
			out = append(out, runtimev1alpha1.InstanceInterface{Name: n, AttachmentName: n})
		}
		return out
	}
	still := cond(plugged, metav1.ConditionFalse, runtimev1alpha1.ReasonInterfaceStillPlugged, 1, earlier)
	ready := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Ready", 1, earlier)
	for name, tt := range map[string]struct {
		has    []runtimev1alpha1.InstanceInterface
		says   []metav1.Condition
		shown  *metav1.Condition
		state  runtimev1alpha1.InstanceState
		no     string // "copy" or "execution": it is not there
		reason string
	}{
		"it has all":                              {has: named("eth0", "eth1"), says: []metav1.Condition{ready}},
		"it has all again":                        {has: named("eth0", "eth1"), says: []metav1.Condition{ready}, shown: &still},
		"the cell has not given it one":           {has: named("eth0"), says: []metav1.Condition{ready}, reason: runtimev1alpha1.ReasonInterfaceNotPlugged},
		"its host says that they differ":          {has: named("eth0", "eth1"), says: []metav1.Condition{ready, still}, reason: runtimev1alpha1.ReasonInterfaceStillPlugged},
		"its host has not seen the change yet":    {has: named("eth0", "eth1"), shown: &still, reason: runtimev1alpha1.ReasonInterfaceStillPlugged},
		"it does not run":                         {has: named("eth0"), state: runtimev1alpha1.InstanceStateStopped, shown: &still},
		"the execution is over":                   {no: "execution", shown: &still},
		"nobody knows what the cell has any more": {no: "copy", shown: &still, reason: runtimev1alpha1.ReasonInterfaceStillPlugged},
	} {
		t.Run(name, func(t *testing.T) {
			central := poolCopy(1)
			central.Spec.Role, central.Spec.Interfaces = runtimev1alpha1.RoleAssignment, named("eth0", "eth1")
			central.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2}
			copied, runs := central.DeepCopy(), poolCopy(1)
			runs.Spec.Interfaces, runs.Status.Conditions = tt.has, tt.says
			if runs.Status.State = tt.state; tt.state == "" {
				runs.Status.State = runtimev1alpha1.InstanceStateRunning
			}
			if tt.shown != nil {
				central.Status.Conditions = append(central.Status.Conditions, *tt.shown)
			}
			switch tt.no {
			case "copy":
				copied, runs = nil, nil
			case "execution":
				runs = nil
			}
			got := AssignmentStatus(central, copied, runs, nil, "", later)
			reason := ""
			if got == nil {
				t.Fatal("nothing to write")
			}
			for _, c := range got.Status.Conditions {
				if *c.Type == plugged {
					if reason = *c.Reason; *c.ObservedGeneration != central.Generation || c.LastTransitionTime.IsZero() {
						t.Errorf("it is of generation %d, since %v", *c.ObservedGeneration, c.LastTransitionTime)
					}
				}
			}
			if reason != tt.reason {
				t.Errorf("InterfacesPlugged is False with %q, want %q", reason, tt.reason)
			}
		})
	}
}
