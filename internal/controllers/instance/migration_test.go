// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"encoding/json"
	"strings"
	"testing"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func attempt(mode computev1alpha1.MigrationMode, phase computev1alpha1.MigrationPhase, target int64) *computev1alpha1.MachineMigrationStatus {
	return &computev1alpha1.MachineMigrationStatus{TargetEpoch: target, LastAttemptEpoch: target, Phase: phase, Mode: mode, Trigger: computev1alpha1.MigrationTriggerManual}
}

func TestLiveTarget(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	if got := LiveTarget(m); got != 0 {
		t.Errorf("no migration: %d", got)
	}
	for phase, want := range map[computev1alpha1.MigrationPhase]int64{
		computev1alpha1.MigrationPhasePreparing:     3,
		computev1alpha1.MigrationPhaseMigrating:     3,
		computev1alpha1.MigrationPhaseSwitchingOver: 3,
		computev1alpha1.MigrationPhaseRollingBack:   0,
	} {
		m.Status.Migration = attempt(computev1alpha1.MigrationModeLive, phase, 3)
		if got := LiveTarget(m); got != want {
			t.Errorf("%s: %d, want %d", phase, got, want)
		}
	}
	m.Status.Migration = attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3)
	if got := LiveTarget(m); got != 0 {
		t.Errorf("an offline attempt has no target before its advance: %d", got)
	}
	m.Status.Migration = attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseSwitchingOver, 2)
	if got := LiveTarget(m); got != 0 {
		t.Errorf("after the advance the target is the current epoch: %d", got)
	}
}

// TestKeptTarget pins that a rollback keeps a target it handed an endpoint
// to off the prune until the lifecycle controller knows the source's
// outcome (it clears handedOff): the transfer may have succeeded, and the
// target would then be the only running copy of the Machine.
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
		{"offline", attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseRollingBack, 3), 0},
		{"after the advance", handedOff(attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseSwitchingOver, 2)), 0},
	} {
		m.Status.Migration = tt.st
		if got := KeptTarget(m); got != tt.want {
			t.Errorf("%s: %d, want %d", tt.name, got, tt.want)
		}
		if tt.st.Phase == computev1alpha1.MigrationPhaseRollingBack {
			if got := LiveTarget(m); got != 0 {
				t.Errorf("%s: a rolling-back target is not expanded again: %d", tt.name, got)
			}
		}
	}
}

func TestOfflinePowerOff(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		want bool
	}{
		{name: "no migration"},
		{name: "stopping", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3), want: true},
		{name: "fenced, switching over", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 3), want: true},
		{name: "rolling back", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseRollingBack, 3)},
		{name: "advanced", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 2)},
		{name: "live", st: attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 3)},
	} {
		m.Status.Migration = tt.st
		if got := OfflinePowerOff(m); got != tt.want {
			t.Errorf("%s: %v", tt.name, got)
		}
	}
}

// TestKeepsOlderEpochs pins that an offline attempt keeps its source only
// until its advance: kept bound, the source would keep the new epoch off the
// only host with room for good, a Machine stopped and fenced with nothing to
// time it out.
func TestKeepsOlderEpochs(t *testing.T) {
	m := testMachine()
	m.Status.Epoch = 2
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		want bool
	}{
		{name: "no migration"},
		{name: "ended", st: &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 2}},
		{name: "live, migrating", st: attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 3), want: true},
		{name: "live, advanced", st: attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseSwitchingOver, 2), want: true},
		{name: "offline, stopping", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3), want: true},
		{name: "offline, fenced, not advanced", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 3), want: true},
		{name: "offline, advanced", st: attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver, 2)},
	} {
		m.Status.Migration = tt.st
		if got := KeepsOlderEpochs(m); got != tt.want {
			t.Errorf("%s: %v", tt.name, got)
		}
	}
}

func TestExpandInstanceWithOptions(t *testing.T) {
	class := testClass()
	class.Migration = &runtimev1alpha1.InstanceClassMigration{}
	got := ExpandInstanceWith(testMachine(), 3, class, InstanceOptions{
		Role: runtimev1alpha1.RoleMigrationTarget, PowerOff: true, PreviousCell: &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}, MigrationGroup: "g1", TargetHost: "host-9", ReceiveAttemptID: "a-1",
	})
	s := got.Spec
	if *s.Role != runtimev1alpha1.RoleMigrationTarget || *s.Power != runtimev1alpha1.PowerOff || *s.PreviousCellRef.Name != "cell-b" || *s.PreviousCellRef.UID != "c2" ||
		*s.MigrationGroup != "g1" || *s.TargetHostRef.Name != "host-9" || *s.Migration.ReceiveAttemptID != "a-1" {
		t.Fatalf("spec = %+v", s)
	}
	raw, err := json.Marshal(s.Class)
	if err != nil || !strings.Contains(string(raw), `"migration":{}`) {
		t.Fatalf("a class that never migrates keeps its empty migration stanza: %s, %v", raw, err)
	}

	plain := ExpandInstanceWith(testMachine(), 1, testClass(), InstanceOptions{}).Spec
	if *plain.Role != runtimev1alpha1.RoleActive || plain.MigrationGroup != nil || plain.TargetHostRef != nil || plain.Class.Migration != nil || plain.Migration != nil {
		t.Fatalf("no options: %+v", plain)
	}
}

// TestDurableWritesComeWithTheRole: a live target gets what its source's host
// said in the write that turns it Active, and keeps it when the attempt ended.
func TestDurableWritesComeWithTheRole(t *testing.T) {
	committed := &computev1alpha1.MachineMigrationStatus{TargetEpoch: 3, Phase: computev1alpha1.MigrationPhaseSwitchingOver, DurableWrites: true}
	target := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 3, Role: runtimev1alpha1.RoleMigrationTarget}}
	active := target.DeepCopy()
	active.Spec.Role = runtimev1alpha1.RoleActive
	said := active.DeepCopy()
	said.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a-1", DurableWrites: true}
	other := *committed
	other.TargetEpoch = 4
	for _, tt := range []struct {
		name string
		st   *computev1alpha1.MachineMigrationStatus
		inst *runtimev1alpha1.MachineInstance
		want bool
	}{
		{"the target at the commit", committed, target, true},
		{"the target of another attempt", &other, target, false},
		{"no attempt", nil, target, false},
		{"Active without it: never added", committed, active, false},
		{"Active with it, the attempt over", nil, said, true},
	} {
		m := testMachine()
		m.Status.Migration = tt.st
		if got := durableWrites(m, tt.inst); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
	opts := InstanceOptions{ReceiveAttemptID: "a-1", DurableWrites: true}
	if mig := ExpandInstanceWith(testMachine(), 3, testClass(), opts).Spec.Migration; mig == nil || mig.DurableWrites == nil || !*mig.DurableWrites {
		t.Errorf("spec.migration = %+v, want durableWrites", mig)
	}
}

func TestExpandGrantsWithMode(t *testing.T) {
	nets, vols := ExpandGrantsWith(testMachine(), 3, "i-uid", testVolumes(), testNetworks(), runtimev1alpha1.GrantModeMigrationTarget)
	for _, na := range nets {
		if *na.Spec.Mode != runtimev1alpha1.GrantModeMigrationTarget {
			t.Errorf("%s: %s", *na.Name, *na.Spec.Mode)
		}
	}
	for _, va := range vols {
		if *va.Spec.Mode != runtimev1alpha1.GrantModeMigrationTarget {
			t.Errorf("%s: %s", *va.Name, *va.Spec.Mode)
		}
	}
}
