// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"encoding/json"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

// TestTargetOfRelease pins which end of an epoch leaves a target: only that of
// the offline move that goes there. With every other end, and with the Machine,
// the target goes.
func TestTargetOfRelease(t *testing.T) {
	stopping := attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 3)
	released := func(epoch int64, reason computev1alpha1.MachineReleaseReason) *computev1alpha1.MachineRelease {
		return &computev1alpha1.MachineRelease{Epoch: epoch, Reason: reason}
	}
	for _, tt := range []struct {
		name    string
		st      *computev1alpha1.MachineMigrationStatus
		rel     *computev1alpha1.MachineRelease
		deleted bool
		want    int64
	}{
		{name: "not released", st: stopping},
		{name: "released for the move", st: stopping, rel: released(2, computev1alpha1.ReleaseReasonMigration), want: 3},
		{name: "released for a recovery", st: stopping, rel: released(2, computev1alpha1.ReleaseReasonTerminated)},
		{name: "an earlier epoch's release", st: stopping, rel: released(1, computev1alpha1.ReleaseReasonMigration)},
		{name: "the attempt ended", st: &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 3}, rel: released(2, computev1alpha1.ReleaseReasonMigration)},
		{name: "the Machine is deleted", st: stopping, rel: released(2, computev1alpha1.ReleaseReasonMigration), deleted: true},
	} {
		m := testMachine()
		m.Status.Epoch, m.Status.Migration, m.Status.Release = 2, tt.st, tt.rel
		if tt.deleted {
			now := metav1.Now()
			m.DeletionTimestamp = &now
		}
		if got := TargetOfRelease(m); got != tt.want {
			t.Errorf("%s: %d, want %d", tt.name, got, tt.want)
		}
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
