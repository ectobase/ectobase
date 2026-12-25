// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func TestMigrationProgress(t *testing.T) {
	st := &computev1alpha1.MachineMigrationStatus{TargetEpoch: 3, SourceEpoch: 2, Mode: live}
	for phase, want := range map[computev1alpha1.MigrationPhase]string{
		computev1alpha1.MigrationPhasePreparing:     "preparing epoch 3",
		computev1alpha1.MigrationPhaseMigrating:     "migrating live to epoch 3",
		computev1alpha1.MigrationPhaseSwitchingOver: "switching over to epoch 3",
		computev1alpha1.MigrationPhaseRollingBack:   "rolling back epoch 3",
		computev1alpha1.MigrationPhaseStopping:      "stopping epoch 2",
	} {
		st.Phase = phase
		c := MigrationProgress(st)
		if c.Status != metav1.ConditionFalse || c.Reason != string(phase) || !strings.Contains(c.Message, want) {
			t.Errorf("%s: %+v", phase, c)
		}
	}
	st.Phase, st.Message = computev1alpha1.MigrationPhaseStopping, "fencing epoch 2"
	if c := MigrationProgress(st); !strings.Contains(c.Message, "fencing epoch 2") {
		t.Errorf("the attempt's message is carried: %q", c.Message)
	}

	const why = "live refused: class c does not allow Live"
	st = &computev1alpha1.MachineMigrationStatus{TargetEpoch: 3, SourceEpoch: 2, Mode: offline, OfflineReason: why}
	for phase, want := range map[computev1alpha1.MigrationPhase]string{
		computev1alpha1.MigrationPhaseStopping:      "stopping epoch 2 to move it offline to epoch 3 (" + why + ")",
		computev1alpha1.MigrationPhaseSwitchingOver: "switching over to epoch 3 (offline, " + why + ")",
	} {
		st.Phase = phase
		if c := MigrationProgress(st); c.Message != want {
			t.Errorf("%s names why the attempt went offline: %q, want %q", phase, c.Message, want)
		}
	}
}

// While an attempt prepares, its message says why no host takes the target, until one does.
func TestMigrationWaiting(t *testing.T) {
	st := &computev1alpha1.MachineMigrationStatus{TargetEpoch: 3, SourceEpoch: 2, Mode: offline, Phase: computev1alpha1.MigrationPhasePreparing}
	target := func(host string, conditions ...metav1.Condition) *runtimev1alpha1.MachineInstance {
		return &runtimev1alpha1.MachineInstance{Status: runtimev1alpha1.MachineInstanceStatus{Host: host, Conditions: conditions}}
	}
	says := func(kind string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
		return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message}
	}
	const cell, host = runtimev1alpha1.ConditionScheduled, runtimev1alpha1.ConditionHostScheduled
	placed := says(cell, metav1.ConditionTrue, runtimev1alpha1.ReasonScheduled, "placed on cell cell-b")
	noFit := says(host, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, "no host has room")
	const plain = "preparing epoch 3 on a target host"
	for name, tt := range map[string]struct {
		target *runtimev1alpha1.MachineInstance
		want   string
	}{
		"no target yet":         {nil, plain},
		"nothing said yet":      {target(""), plain},
		"in a cell, no more":    {target("", placed), plain},
		"no cell":               {target("", says(cell, metav1.ConditionFalse, runtimev1alpha1.ReasonUnschedulable, "no cell fits")), plain + "; no place for the target yet: Unschedulable: no cell fits"},
		"no room in the cell":   {target("", placed, noFit), plain + "; no place for the target yet: NoFit: no host has room"},
		"a provider not ready":  {target("", placed, says(host, metav1.ConditionFalse, runtimev1alpha1.ReasonProviderIneligible, "provider VolumePool ceph-a: ProviderNotReady")), plain + "; no place for the target yet: ProviderIneligible: provider VolumePool ceph-a: ProviderNotReady"},
		"it has its host":       {target("host-2", placed, says(host, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host host-2")), plain},
		"its host, an old word": {target("host-2", placed, noFit), plain},
	} {
		if c := MigrationWaiting(st, tt.target); c.Message != tt.want || c.Reason != computev1alpha1.ReasonPreparing || c.Status != metav1.ConditionFalse {
			t.Errorf("%s: %+v, want %q", name, c, tt.want)
		}
	}
	st.Phase = computev1alpha1.MigrationPhaseMigrating
	if c := MigrationWaiting(st, target("", noFit)); c != MigrationProgress(st) {
		t.Errorf("no longer preparing: %+v", c)
	}
}

func TestMigrationSucceeded(t *testing.T) {
	if c := MigrationSucceeded(&computev1alpha1.MachineMigrationStatus{Mode: offline}, 3, ""); c.Status != metav1.ConditionTrue ||
		c.Reason != computev1alpha1.ReasonSucceeded || !strings.HasPrefix(c.Message, "offline") {
		t.Errorf("offline: %+v", c)
	}
	const why = "live refused: network attachment net.e1.eth0 is of network class evpn-pinned, which does not allow live migration"
	withWhy := &computev1alpha1.MachineMigrationStatus{Mode: offline, OfflineReason: why}
	if c := MigrationSucceeded(withWhy, 3, ""); c.Message != "offline ("+why+"): the Machine runs at epoch 3" {
		t.Errorf("offline, naming why: %q", c.Message)
	}
	if c := MigrationSucceeded(withWhy, 3, "HostLost"); c.Message != "offline ("+why+"): switched over to epoch 3, which is being recovered (HostLost)" {
		t.Errorf("offline, naming why, recovered after the switchover: %q", c.Message)
	}
	if c := MigrationSucceeded(&computev1alpha1.MachineMigrationStatus{Mode: live}, 3, "HostLost"); !strings.Contains(c.Message, "being recovered (HostLost)") {
		t.Errorf("recovered after the switchover: %+v", c)
	}
}

func TestMigrationStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(now.Add(-time.Hour))
	m := migratingMachine(nil)
	st := &computev1alpha1.MachineMigrationStatus{
		TargetEpoch: 3, LastAttemptEpoch: 3, SourceEpoch: 2, Phase: computev1alpha1.MigrationPhasePreparing,
		Mode: live, Trigger: computev1alpha1.MigrationTriggerManual, StartTime: &earlier,
	}
	c := MigrationProgress(st)

	got := MigrationStatus(m, st, &c, now)
	if got == nil || *got.UID != m.UID || *got.ResourceVersion != "41" {
		t.Fatalf("the apply is guarded by the UID and the resourceVersion read: %+v", got)
	}
	if *got.Status.Migration.TargetEpoch != 3 || *got.Status.Migration.Phase != computev1alpha1.MigrationPhasePreparing || !got.Status.Migration.StartTime.Equal(&earlier) {
		t.Errorf("migration: %+v", got.Status.Migration)
	}
	if len(got.Status.Conditions) != 1 || *got.Status.Conditions[0].ObservedGeneration != 3 || !got.Status.Conditions[0].LastTransitionTime.Equal(&now) {
		t.Errorf("condition: %+v", got.Status.Conditions)
	}
	if got.Status.Epoch != nil {
		t.Error("the epoch belongs to the lifecycle controller's other field manager")
	}

	shown := m.DeepCopy()
	shown.Status.Migration = st.DeepCopy()
	stamped := c
	stamped.Type, stamped.ObservedGeneration, stamped.LastTransitionTime = computev1alpha1.ConditionMigration, 3, earlier
	meta.SetStatusCondition(&shown.Status.Conditions, stamped)
	if got := MigrationStatus(shown, st, &c, now); got != nil {
		t.Errorf("nothing to write when the Machine shows it: %+v", got)
	}
	if got := MigrationStatus(shown, st, nil, now); got == nil || len(got.Status.Conditions) != 0 {
		t.Errorf("a condition left out is written as removed: %+v", got)
	}
	moved := *st
	moved.Phase = computev1alpha1.MigrationPhaseMigrating
	mc := MigrationProgress(&moved)
	got = MigrationStatus(shown, &moved, &mc, now)
	if got == nil || !got.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Errorf("a condition whose status holds keeps its transition time: %+v", got)
	}

	// What an ended attempt keeps is written too: the Auto fallback and the
	// burned epochs depend on it.
	ended := &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 3, SourceEpoch: 2, LiveAttempts: 2, TargetTimedOut: true, EndTime: &now}
	rc := MigrationRolledBack("cancelled")
	got = MigrationStatus(shown, ended, &rc, now)
	if got == nil || got.Status.Migration == nil {
		t.Fatalf("an ended attempt: %+v", got)
	}
	kept := got.Status.Migration
	switch {
	case kept.LastAttemptEpoch == nil || *kept.LastAttemptEpoch != 3:
		t.Errorf("lastAttemptEpoch: %v", kept.LastAttemptEpoch)
	case kept.SourceEpoch == nil || *kept.SourceEpoch != 2:
		t.Errorf("sourceEpoch: %v", kept.SourceEpoch)
	case kept.LiveAttempts == nil || *kept.LiveAttempts != 2:
		t.Errorf("liveAttempts: %v", kept.LiveAttempts)
	case kept.TargetTimedOut == nil || !*kept.TargetTimedOut:
		t.Errorf("targetTimedOut: %v", kept.TargetTimedOut)
	case kept.EndTime == nil || !kept.EndTime.Equal(&now):
		t.Errorf("endTime: %v", kept.EndTime)
	case kept.TargetEpoch != nil || kept.Phase != nil || kept.Mode != nil || kept.Trigger != nil || kept.StartTime != nil:
		t.Errorf("an ended attempt's own fields are left out: %+v", kept)
	}
}

// TestMigrationApplyCarriesEveryField pins that migrationApply writes every
// field of an attempt in progress: one left out would be removed.
func TestMigrationApplyCarriesEveryField(t *testing.T) {
	start := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	st := &computev1alpha1.MachineMigrationStatus{
		TargetEpoch: 3, LastAttemptEpoch: 3, SourceEpoch: 2, Phase: computev1alpha1.MigrationPhaseMigrating, Mode: live,
		Trigger: computev1alpha1.MigrationTriggerDrain, TargetCell: "cell-b", TargetHost: "host-9", SourceHost: "host-1",
		StartTime: &start, Message: "m", LiveAttempts: 1, TargetTimedOut: true, EndTime: &start, DurableWrites: true,
		Unplaced: &computev1alpha1.MigrationUnplaced{Since: start, AvoidCells: []string{"cell-b"}},
	}
	a := migrationApply(st)
	back := computev1alpha1.MachineMigrationStatus{
		TargetEpoch: *a.TargetEpoch, LastAttemptEpoch: *a.LastAttemptEpoch, SourceEpoch: *a.SourceEpoch, Phase: *a.Phase, Mode: *a.Mode,
		Trigger: *a.Trigger, TargetCell: *a.TargetCell, TargetHost: *a.TargetHost, SourceHost: *a.SourceHost,
		StartTime: a.StartTime, Message: *a.Message, LiveAttempts: *a.LiveAttempts, TargetTimedOut: *a.TargetTimedOut, EndTime: a.EndTime, DurableWrites: *a.DurableWrites,
		Unplaced: &computev1alpha1.MigrationUnplaced{Since: *a.Unplaced.Since, AvoidCells: a.Unplaced.AvoidCells},
	}
	if !reflect.DeepEqual(back, *st) {
		t.Errorf("migrationApply = %+v, want %+v", back, *st)
	}
}

func TestEpochStatus(t *testing.T) {
	m := migratingMachine(nil)
	got := EpochStatus(m, 3)
	if *got.Status.Epoch != 3 || len(got.Status.Conditions) != 0 || *got.ResourceVersion != "41" || *got.UID != m.UID {
		t.Errorf("no Recovery condition: %+v", got)
	}
	recovered := metav1.Condition{Type: computev1alpha1.ConditionRecovery, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonRecovered,
		Message: "the Machine runs at epoch 2", ObservedGeneration: 1, LastTransitionTime: metav1.Now()}
	m.Status.Conditions = []metav1.Condition{recovered}
	got = EpochStatus(m, 3)
	if len(got.Status.Conditions) != 1 || *got.Status.Conditions[0].Reason != computev1alpha1.ReasonRecovered || *got.Status.Conditions[0].ObservedGeneration != 1 {
		t.Errorf("the Recovery condition is carried as the Machine shows it: %+v", got.Status.Conditions)
	}
}

// TestEpochRange pins that every write of the epoch carries the end of its
// range: a new one with a delegated Machine's next epoch, else what it shows.
func TestEpochRange(t *testing.T) {
	now := metav1.Now()
	for name, tc := range map[string]struct{ epoch, upTo, next, want int64 }{
		"the epoch after a delegated one is delegated": {1, 1001, 1002, 2002},
		"the same epoch keeps its range":               {1, 1001, 1, 1001},
		"never delegated":                              {1, 0, 2, 0},
		"not delegated, above an earlier range":        {1002, 1001, 1003, 1001},
	} {
		m := migratingMachine(nil)
		m.Status.Epoch, m.Status.DelegatedUpToEpoch = tc.epoch, tc.upTo
		for writer, got := range map[string]*int64{
			"EpochStatus":    EpochStatus(m, tc.next).Status.DelegatedUpToEpoch,
			"RecoveryStatus": RecoveryStatus(m, tc.next, AdvancingTo(fenced1, 2), now).Status.DelegatedUpToEpoch,
		} {
			if ptr.Deref(got, 0) != tc.want {
				t.Errorf("%s: %s wrote %d, want %d", name, writer, ptr.Deref(got, 0), tc.want)
			}
		}
	}
}

// TestSourceCannotAnswer pins when a rollback waiting for its source's
// answer tells the operator to recover the Machine: the source instance is
// gone, or its computelet holds it (Superseded, or Invalid at its generation)
// and so reports nothing more.
func TestSourceCannotAnswer(t *testing.T) {
	ready := func(status metav1.ConditionStatus, reason string, observed int64) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Generation: 4}}
		if reason != "" {
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: status, Reason: reason, ObservedGeneration: observed}}
		}
		return inst
	}
	remedy := computev1alpha1.AnnotationRecover + "=2"
	for _, tt := range []struct {
		name   string
		source *runtimev1alpha1.MachineInstance
		want   []string
	}{
		{name: "gone", want: []string{"the source instance is gone", remedy}},
		{name: "superseded", source: ready(metav1.ConditionFalse, runtimev1alpha1.ReasonSuperseded, 3), want: []string{"Superseded", remedy}},
		{name: "invalid", source: ready(metav1.ConditionFalse, runtimev1alpha1.ReasonInvalid, 4), want: []string{"Invalid", remedy}},
		{name: "invalid at an older generation", source: ready(metav1.ConditionFalse, runtimev1alpha1.ReasonInvalid, 3)},
		{name: "not ready for another reason", source: ready(metav1.ConditionFalse, runtimev1alpha1.ReasonConflict, 4)},
		{name: "ready", source: ready(metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 4)},
		{name: "no report", source: ready("", "", 0)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := SourceCannotAnswer(tt.source, 2)
			if len(tt.want) == 0 {
				if got != "" {
					t.Fatalf("SourceCannotAnswer = %q, want none", got)
				}
				return
			}
			for _, w := range tt.want {
				if !strings.Contains(got, w) {
					t.Errorf("SourceCannotAnswer = %q, want it to contain %q", got, w)
				}
			}
		})
	}
}
