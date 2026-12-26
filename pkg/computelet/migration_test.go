// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// TestMigrationLabels: live-migration=true only when the runtime supports
// live migration, cancels its attempts durably ([af] §4.22.1) and receives
// paused (§4.22.2), every combination of the three; the migration group is
// labelled whatever they say.
func TestMigrationLabels(t *testing.T) {
	if got := MigrationLabels(nil); len(got) != 0 {
		t.Errorf("no capability: %v, want none", got)
	}
	keys := []string{capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive}
	for mask := range 1 << len(keys) {
		caps := map[string]string{capability.MigrationGroup: "epyc-9004.ch-46"}
		for i, k := range keys {
			caps[k] = strconv.FormatBool(mask&(1<<i) != 0)
		}
		want := map[string]string{runtimev1alpha1.LabelMigrationGroup: "epyc-9004.ch-46"}
		if mask == 1<<len(keys)-1 {
			want[runtimev1alpha1.LabelLiveMigration] = "true"
		}
		if got := MigrationLabels(caps); !maps.Equal(got, want) {
			t.Errorf("%v: %v, want %v", caps, got, want)
		}
	}
}

func TestGroupLabelValue(t *testing.T) {
	if got := GroupLabelValue("g1"); got != "g1" {
		t.Errorf("a valid label value is kept: %q", got)
	}
	long := strings.Repeat("x", 80) + " vendor=amd/model=9654"
	got := GroupLabelValue(long)
	if !strings.HasPrefix(got, "h-") || len(got) != 22 || len(validation.IsValidLabelValue(got)) > 0 {
		t.Errorf("an invalid value is hashed into a short label value: %q", got)
	}
	if GroupLabelValue(long) != got || GroupLabelValue(long+"!") == got {
		t.Error("the hash is stable for a value and differs between values")
	}
}

func TestInstanceGrantMode(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleExecution}}
	if got := InstanceGrantMode(inst); got != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		t.Errorf("Execution: %v", got)
	}
	inst.Spec.Role = runtimev1alpha1.RoleMigrationTarget
	if got := InstanceGrantMode(inst); got != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Errorf("MigrationTarget: %v", got)
	}
}

// A target's interfaces and machine are acquired in MIGRATION_TARGET mode.
func TestRequestsTakeTheInstancesMode(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e2", UID: "ci"},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 2, Role: runtimev1alpha1.RoleMigrationTarget,
			AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: "a-uid"},
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		},
	}
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{Epoch: 2, AssignmentRef: ofAssignment("cn")}}
	attach, err := AttachRequest(inst, "eth0", na, nil)
	if err != nil || attach.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Errorf("Attach: %v, %v", attach.GetMode(), err)
	}
	create, err := CreateMachineRequest(inst, nil, nil)
	if err != nil || create.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		t.Errorf("CreateMachine: %v, %v", create.GetMode(), err)
	}
}

func TestMigrationReport(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC))
	earlier := metav1.NewTime(now.Add(-time.Hour))
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2", UID: "i-uid", Generation: 4}}
	mig := &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://ci-web"}

	got := MigrationReport(inst, mig, false, now)
	if got == nil || *got.UID != "i-uid" || *got.Status.Migration.Endpoint != "fake://ci-web" || len(got.Status.Conditions) != 0 {
		t.Fatalf("a target's endpoint, guarded by the UID: %+v", got)
	}
	inst.Status.Migration = mig.DeepCopy()
	if got := MigrationReport(inst, mig, false, now); got != nil {
		t.Fatalf("nothing to write when the instance shows it: %+v", got)
	}

	got = MigrationReport(inst, mig, true, now)
	if got == nil || len(got.Status.Conditions) != 1 {
		t.Fatalf("Promoted: %+v", got)
	}
	c := got.Status.Conditions[0]
	if *c.Type != runtimev1alpha1.ConditionPromoted || *c.Status != metav1.ConditionTrue || *c.ObservedGeneration != 4 || !c.LastTransitionTime.Equal(&now) {
		t.Fatalf("Promoted condition: %+v", c)
	}
	inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonPromoted, Message: *c.Message, ObservedGeneration: 4, LastTransitionTime: earlier}}
	if got := MigrationReport(inst, mig, true, now); got != nil {
		t.Fatalf("Promoted shown already: %+v", got)
	}
	got = MigrationReport(inst, nil, true, now)
	if got == nil || got.Status.Migration != nil || !got.Status.Conditions[0].LastTransitionTime.Equal(&earlier) {
		t.Fatalf("a report left out goes; Promoted keeps its transition time: %+v", got)
	}
}

func TestMigrationOf(t *testing.T) {
	if MigrationOf(nil) != nil || MigrationOf(&machinev1alpha1.MigrationStatus{}) != nil {
		t.Error("no migration, or an unspecified phase, reports nothing")
	}
	for phase, want := range map[machinev1alpha1.MigrationPhase]runtimev1alpha1.InstanceMigrationPhase{
		machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:   runtimev1alpha1.InstanceMigrationRunning,
		machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED: runtimev1alpha1.InstanceMigrationSucceeded,
		machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED:    runtimev1alpha1.InstanceMigrationFailed,
		machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED: runtimev1alpha1.InstanceMigrationCancelled,
	} {
		got := MigrationOf(&machinev1alpha1.MigrationStatus{Phase: phase, TargetEndpoint: "fake://t", Message: "m"})
		if got == nil || *got != (runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://t", Phase: want, Message: "m"}) {
			t.Errorf("%v: %+v", phase, got)
		}
	}
}

// TestWithDurableWrites: a migration that Succeeded says what its machine says of
// the guest's writes, and goes on saying it.
func TestWithDurableWrites(t *testing.T) {
	report := func(phase runtimev1alpha1.InstanceMigrationPhase, attempt string, durable bool) *runtimev1alpha1.InstanceMigrationStatus {
		return &runtimev1alpha1.InstanceMigrationStatus{Phase: phase, AttemptID: attempt, DurableWrites: durable}
	}
	succeeded, running := runtimev1alpha1.InstanceMigrationSucceeded, runtimev1alpha1.InstanceMigrationRunning
	machine := &machinev1alpha1.Machine{DurableWrites: true}
	for _, tt := range []struct {
		name     string
		r, shown *runtimev1alpha1.InstanceMigrationStatus
		machine  *machinev1alpha1.Machine
		want     bool
	}{
		{"succeeded", report(succeeded, "a", false), report(running, "a", false), machine, true},
		{"succeeded, the machine does not say it", report(succeeded, "a", false), nil, &machinev1alpha1.Machine{}, false},
		{"still running", report(running, "a", false), nil, machine, false},
		{"said, and the machine is gone", report(succeeded, "a", false), report(succeeded, "a", true), nil, true},
		{"not said before", report(succeeded, "a", false), report(succeeded, "a", false), machine, false},
		{"another attempt's word", report(succeeded, "b", false), report(succeeded, "a", true), nil, false},
	} {
		got := withDurableWrites(tt.r, tt.shown, tt.machine)
		if got.DurableWrites != tt.want {
			t.Errorf("%s: durableWrites %v, want %v", tt.name, got.DurableWrites, tt.want)
		}
		if obj := MigrationReport(&runtimev1alpha1.MachineInstance{}, got, false, metav1.Now()); (obj.Status.Migration.DurableWrites != nil) != tt.want {
			t.Errorf("%s: the report written is %+v", tt.name, obj.Status.Migration)
		}
	}
	if withDurableWrites(nil, nil, machine) != nil {
		t.Error("no report")
	}
}

func TestTargetEndpoint(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{}
	if got := TargetEndpoint(inst); got != "" {
		t.Errorf("none: %q", got)
	}
	inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://t"}
	if got := TargetEndpoint(inst); got != "fake://t" {
		t.Errorf("set: %q", got)
	}
}

func TestNeedsPromote(t *testing.T) {
	target := func(role runtimev1alpha1.Role, endpoint string, promoted bool) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: role}}
		if endpoint != "" {
			inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: endpoint}
		}
		if promoted {
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue}}
		}
		return inst
	}
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		want bool
	}{
		{name: "a target still", inst: target(runtimev1alpha1.RoleMigrationTarget, "fake://t", false)},
		{name: "a target turned Execution", inst: target(runtimev1alpha1.RoleExecution, "fake://t", false), want: true},
		{name: "promoted already", inst: target(runtimev1alpha1.RoleExecution, "fake://t", true)},
		{name: "an execution that was never a target", inst: target(runtimev1alpha1.RoleExecution, "", false)},
	} {
		if got := NeedsPromote(tt.inst); got != tt.want {
			t.Errorf("%s: %v", tt.name, got)
		}
	}
}

func TestPromoteInterfaceRequest(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{UID: "m"}, Epoch: 2}}
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{Epoch: 2, AssignmentRef: ofAssignment("cn")}}
	req, err := PromoteInterfaceRequest(inst, "eth0", na)
	if err != nil || req.GetAttachmentId() != "cn.2" || req.GetSubject().GetMachineId() != "m" || req.GetSubject().GetInterface() != "eth0" || req.GetEpoch() != 2 {
		t.Fatalf("PromoteInterfaceRequest = %v, %v", req, err)
	}
	if _, err := PromoteInterfaceRequest(inst, "eth0", &runtimev1alpha1.NetworkAttachment{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a grant of no assignment: %v", err)
	}
}
