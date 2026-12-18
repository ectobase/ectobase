// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

var (
	t0 = metav1.NewTime(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC))
	t1 = metav1.NewTime(time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC))
)

func TestReadyFor(t *testing.T) {
	tests := []struct {
		power  runtimev1alpha1.Power
		state  runtimev1alpha1.InstanceState
		status metav1.ConditionStatus
		reason string
	}{
		{runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateRunning, metav1.ConditionTrue, runtimev1alpha1.ReasonReady},
		{runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStateStopped, metav1.ConditionFalse, runtimev1alpha1.ReasonPending},
		{runtimev1alpha1.PowerOn, runtimev1alpha1.InstanceStatePending, metav1.ConditionFalse, runtimev1alpha1.ReasonPending},
		{runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateStopped, metav1.ConditionTrue, runtimev1alpha1.ReasonReady},
		{runtimev1alpha1.PowerOff, runtimev1alpha1.InstanceStateRunning, metav1.ConditionFalse, runtimev1alpha1.ReasonPending},
	}
	for _, tt := range tests {
		c := ReadyFor(tt.power, tt.state)
		if c.Type != runtimev1alpha1.ConditionReady || c.Status != tt.status || c.Reason != tt.reason {
			t.Errorf("ReadyFor(%s, %s) = %s/%s/%s, want Ready/%s/%s", tt.power, tt.state, c.Type, c.Status, c.Reason, tt.status, tt.reason)
		}
	}
}

func TestInstanceStatus(t *testing.T) {
	inst := testInstance()
	running := runtimev1alpha1.InstanceStateRunning

	first := InstanceStatus(inst, "host-1", running, ReadyFor(runtimev1alpha1.PowerOn, running), t0)
	if first == nil {
		t.Fatal("InstanceStatus = nil for an instance that shows nothing")
	}
	assertStatus(t, first.Status.Host, first.Status.State, "host-1", running)
	c := first.Status.Conditions[0]
	if *c.Type != runtimev1alpha1.ConditionReady || *c.Status != metav1.ConditionTrue || *c.ObservedGeneration != 4 || !c.LastTransitionTime.Equal(&t0) {
		t.Fatalf("Ready = %+v, want True at generation 4 since t0", c)
	}
	if *first.UID != inst.UID || *first.Name != "web.e3" || *first.Namespace != "tenant-a" {
		t.Fatal("the status apply must target the instance, guarded by its UID")
	}

	inst.Status = runtimev1alpha1.MachineInstanceStatus{
		Host:  "host-1",
		State: running,
		Conditions: []metav1.Condition{{
			Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
			Message: ReadyFor(runtimev1alpha1.PowerOn, running).Message, ObservedGeneration: 4, LastTransitionTime: t0,
		}},
	}
	if got := InstanceStatus(inst, "host-1", running, ReadyFor(runtimev1alpha1.PowerOn, running), t1); got != nil {
		t.Fatalf("InstanceStatus = %+v for an unchanged status, want nil", got)
	}

	conflict := metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonConflict, Message: "taken"}
	flipped := InstanceStatus(inst, "host-1", running, conflict, t1)
	if flipped == nil || !flipped.Status.Conditions[0].LastTransitionTime.Equal(&t1) {
		t.Fatal("a status flip must move lastTransitionTime to now")
	}

	inst.Generation = 5
	moved := InstanceStatus(inst, "host-1", running, ReadyFor(runtimev1alpha1.PowerOn, running), t1)
	if moved == nil || *moved.Status.Conditions[0].ObservedGeneration != 5 || !moved.Status.Conditions[0].LastTransitionTime.Equal(&t0) {
		t.Fatal("a new generation with the same status must be written, keeping lastTransitionTime")
	}

	// Every owned field is written, empty ones included.
	waiting := metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonWaitingForGrants}
	empty := InstanceStatus(inst, "host-1", "", waiting, t1)
	if empty == nil {
		t.Fatal("InstanceStatus = nil for a changed status")
	}
	assertStatus(t, empty.Status.Host, empty.Status.State, "host-1", "")
}

func assertStatus(t *testing.T, host *string, state *runtimev1alpha1.InstanceState, wantHost string, wantState runtimev1alpha1.InstanceState) {
	t.Helper()
	if host == nil || *host != wantHost || state == nil || *state != wantState {
		t.Fatalf("host %v state %v, want %s %s", host, state, wantHost, wantState)
	}
}

func TestHeld(t *testing.T) {
	ready := func(reason string, gen int64) []metav1.Condition {
		return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, ObservedGeneration: gen}}
	}
	tests := []struct {
		name       string
		conditions []metav1.Condition
		want       bool
	}{
		{"no condition", nil, false},
		{"superseded", ready(runtimev1alpha1.ReasonSuperseded, 1), true},
		{"invalid at this generation", ready(runtimev1alpha1.ReasonInvalid, 4), true},
		{"invalid at an older generation", ready(runtimev1alpha1.ReasonInvalid, 3), false},
		{"conflict", ready(runtimev1alpha1.ReasonConflict, 4), false},
		{"pending", ready(runtimev1alpha1.ReasonPending, 4), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst := testInstance()
			inst.Status.Conditions = tt.conditions
			if got := Held(inst); got != tt.want {
				t.Fatalf("Held = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHostReady(t *testing.T) {
	if c := HostReady(nil); c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonReady {
		t.Errorf("HostReady(nil) = %s/%s, want True/Ready", c.Status, c.Reason)
	}
	c := HostReady(errors.New("MachineRuntime endpoint: contract version \"v0\""))
	if c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonEndpointsUnavailable || c.Message == "" {
		t.Errorf("HostReady(err) = %s/%s %q, want False/EndpointsUnavailable with the error", c.Status, c.Reason, c.Message)
	}
}

// TestRejected: a copy its computelet rejected, its host unable to fit its
// machine, is Ready=False/NoFit as reported by the host it is bound to, at
// whatever generation: a spec change before its host scheduler takes the
// binding back must not make the computelet acquire again on a host that
// tombstoned the copy's ids. Bound anew to another host, it is not.
func TestRejected(t *testing.T) {
	ready := func(reason string, gen int64) []metav1.Condition {
		return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, ObservedGeneration: gen}}
	}
	for _, tt := range []struct {
		name       string
		conditions []metav1.Condition
		host       string
		want       bool
	}{
		{"no condition", nil, "host-1", false},
		{"NoFit at this generation", ready(runtimev1alpha1.ReasonNoFit, 4), "host-1", true},
		{"NoFit at an older generation, still bound to the host that reported it", ready(runtimev1alpha1.ReasonNoFit, 3), "host-1", true},
		{"NoFit reported by another host: bound anew", ready(runtimev1alpha1.ReasonNoFit, 3), "host-0", false},
		{"NoFit with no host reported", ready(runtimev1alpha1.ReasonNoFit, 4), "", false},
		{"in-place insufficient capacity", ready(runtimev1alpha1.ReasonInsufficientCapacity, 4), "host-1", false},
		{"pending", ready(runtimev1alpha1.ReasonPending, 4), "host-1", false},
	} {
		inst := testInstance()
		inst.Status.Conditions, inst.Status.Host = tt.conditions, tt.host
		if got := Rejected(inst); got != tt.want {
			t.Errorf("%s: Rejected = %v, want %v", tt.name, got, tt.want)
		}
	}
}
