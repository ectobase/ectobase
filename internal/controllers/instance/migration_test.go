// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func attempt(mode computev1alpha1.MigrationMode, phase computev1alpha1.MigrationPhase, target int64) *computev1alpha1.MachineMigrationStatus {
	return &computev1alpha1.MachineMigrationStatus{TargetEpoch: target, LastAttemptEpoch: target, Phase: phase, Mode: mode, Trigger: computev1alpha1.MigrationTriggerManual}
}

func TestMigrationTarget(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	if got := MigrationTarget(m); got != 0 {
		t.Errorf("no migration: %d", got)
	}
	for _, tt := range []struct {
		mode  computev1alpha1.MigrationMode
		phase computev1alpha1.MigrationPhase
		want  int64
	}{
		{computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhasePreparing, 3},
		{computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 3},
		{computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseSwitchingOver, 3},
		{computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseRollingBack, 0},
		{computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhasePreparing, 3},
		{computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3},
		{computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 3},
		{computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseRollingBack, 0},
	} {
		m.Status.Migration = attempt(tt.mode, tt.phase, 3)
		if got := MigrationTarget(m); got != tt.want {
			t.Errorf("%s, %s: %d, want %d", tt.mode, tt.phase, got, tt.want)
		}
		m.Status.Migration = attempt(tt.mode, tt.phase, 2)
		if got := MigrationTarget(m); got != 0 {
			t.Errorf("%s, %s: after the advance the target is the current epoch: %d", tt.mode, tt.phase, got)
		}
	}
}

// TestKeptTarget pins that a rollback keeps the range prepared at an endpoint that it
// handed to the source off the prune until the lifecycle controller knows the source's
// outcome (it clears handedOff): the transfer may have succeeded, and that cell would then
// have the only running copy of the Machine.
func TestKeptTarget(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	if got := KeptTarget(m); got != 0 {
		t.Errorf("no migration: %d", got)
	}
	handedOff := func(st *computev1alpha1.MachineMigrationStatus) *computev1alpha1.MachineMigrationStatus {
		st.HandedOff = "fake://web.e3"
		return st
	}
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		want int64
	}{
		{"preparing", attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhasePreparing, 3), 3},
		{"migrating", handedOff(attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 3)), 3},
		{"rolling back before the hand-off", attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseRollingBack, 3), 0},
		{"rolling back, the outcome unknown", handedOff(attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseRollingBack, 3)), 3},
		{"offline, preparing", attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhasePreparing, 3), 3},
		{"offline, rolling back", attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseRollingBack, 3), 0},
		{"after the advance", handedOff(attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseSwitchingOver, 2)), 0},
	} {
		m.Status.Migration = tt.st
		if got := KeptTarget(m); got != tt.want {
			t.Errorf("%s: %d, want %d", tt.name, got, tt.want)
		}
		if tt.st.Phase == computev1alpha1.MigrationPhaseRollingBack {
			if got := MigrationTarget(m); got != 0 {
				t.Errorf("%s: a rolling-back target is not expanded again: %d", tt.name, got)
			}
		}
	}
}

func TestStopsToMove(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		want bool
	}{
		{name: "no migration"},
		{name: "stopping", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3), want: true},
		{name: "preparing: it runs until there is a place", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhasePreparing, 3)},
		{name: "released, switching over: nothing runs any more", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 3)},
		{name: "rolling back", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseRollingBack, 3)},
		{name: "advanced", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 2)},
		{name: "live", st: attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 3)},
	} {
		m.Status.Migration = tt.st
		if got := StopsToMove(m); got != tt.want {
			t.Errorf("%s: %v", tt.name, got)
		}
	}
}

func TestExpandInstanceWithOptions(t *testing.T) {
	class := testClass()
	class.Migration = &runtimev1alpha1.InstanceClassMigration{}
	got := ExpandInstance(testMachine(), 3, class, InstanceOptions{
		Role: runtimev1alpha1.RoleReservation, PowerOff: true, PreviousCell: &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}, MigrationGroup: "g1", ReceiveAttemptID: "a-1", AvoidCells: []string{"cell-a"},
	})
	s := got.Spec
	if *s.Role != runtimev1alpha1.RoleReservation || *s.Power != runtimev1alpha1.PowerOff || *s.PreviousCellRef.Name != "cell-b" || *s.PreviousCellRef.UID != "c2" ||
		*s.MigrationGroup != "g1" || !slices.Equal(s.AvoidCells, []string{"cell-a"}) || *s.Migration.ReceiveAttemptID != "a-1" {
		t.Fatalf("spec = %+v", s)
	}
	raw, err := json.Marshal(s.Class)
	if err != nil || !strings.Contains(string(raw), `"migration":{}`) {
		t.Fatalf("a class that never migrates keeps its empty migration stanza: %s, %v", raw, err)
	}

	plain := ExpandInstance(testMachine(), 1, testClass(), InstanceOptions{Role: runtimev1alpha1.RoleAssignment}).Spec
	if *plain.Role != runtimev1alpha1.RoleAssignment || plain.PreviousCellRef != nil || plain.AvoidCells != nil || plain.MigrationGroup != nil || plain.TargetHostRef != nil || plain.Class.Migration != nil || plain.Migration != nil {
		t.Fatalf("no options: %+v", plain)
	}
}
