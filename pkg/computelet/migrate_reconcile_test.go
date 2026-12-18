// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
)

// These tests drive a live migration's source and target through the
// reconciler, against the fake host, in states the pool envtest reaches
// only by chance.

const testEndpoint = "fake://target"

var (
	updatePower     = machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName
	migrateMethod   = machinev1alpha1.MachineRuntime_Migrate_FullMethodName
	cancelMethod    = machinev1alpha1.MachineRuntime_CancelMigration_FullMethodName
	detachVolume    = machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName
	prepareMethod   = machinev1alpha1.MachineRuntime_PrepareMigration_FullMethodName
	promoteMachine  = machinev1alpha1.MachineRuntime_Promote_FullMethodName
	createMachine   = machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName
	migrationPhases = map[fake.MigrationOutcome]machinev1alpha1.MigrationPhase{
		fake.MigrationSucceeds:      machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED,
		fake.MigrationFails:         machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED,
		fake.MigrationNeverFinishes: machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING,
	}
)

// migratingTo makes boundInstance a source asked to migrate to endpoint.
func migratingTo(endpoint string) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) {
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint}
	}
}

// reporting makes boundInstance show the migration report r.
func reporting(r runtimev1alpha1.InstanceMigrationStatus) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) { inst.Status.Migration = &r }
}

// connected gives a volume grant copy a volume context realize can decode.
func connected(va *runtimev1alpha1.VolumeAttachment) {
	va.Status.Context = fakes.VolumeContext(va.Spec.VolumeRef.Name)
}

func powered(p runtimev1alpha1.Power) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Power = p }
}

// migrate makes the fake host's machine of boundInstance migrate to endpoint,
// ending as outcome says.
func (h *harness) migrate(t *testing.T, endpoint string, outcome fake.MigrationOutcome) {
	t.Helper()
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	h.machines.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return outcome })
	resp, err := h.machineC.Migrate(context.Background(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resp.GetMigration().GetPhase(), migrationPhases[outcome]; got != want {
		t.Fatalf("the fake's migration is %v, want %v", got, want)
	}
}

// cancel cancels the fake host's running migration of boundInstance.
func (h *harness) cancel(t *testing.T) {
	t.Helper()
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CancelMigration(context.Background(), &machinev1alpha1.CancelMigrationRequest{Ref: ref}); err != nil {
		t.Fatal(err)
	}
}

// power sets the fake host's machine of boundInstance to p behind the
// reconciler's back, as the hypervisor stopping it would.
func (h *harness) power(t *testing.T, p machinev1alpha1.Power) {
	t.Helper()
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.UpdatePower(context.Background(), &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: p}); err != nil {
		t.Fatal(err)
	}
}

func (h *harness) reconcileOK(t *testing.T) {
	t.Helper()
	if _, err := h.reconcile(t); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

// A source whose migration succeeded has handed its Machine to the target:
// powering it on again would run a second copy (migration spec §4). Its
// power is left alone while a migration to its target endpoint may still
// run, and for good once one succeeded; only a migration that ended Failed
// or Cancelled gives the instance its power back.
func TestSourcePowerFollowsItsMigration(t *testing.T) {
	tests := []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		// setup brings the fake host's machine, stopped by its hypervisor
		// afterwards, into the test's state.
		setup     func(*testing.T, *harness)
		corrected bool
	}{
		{
			name:  "succeeded, the target endpoint still set",
			inst:  boundInstance(migratingTo(testEndpoint)),
			setup: func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationSucceeds) },
		},
		{
			name:  "succeeded, the target endpoint withdrawn",
			inst:  boundInstance(),
			setup: func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationSucceeds) },
		},
		{
			name: "succeeded as the instance reports, the machine reporting no migration",
			inst: boundInstance(reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, Phase: runtimev1alpha1.InstanceMigrationSucceeded,
			})),
			setup: func(*testing.T, *harness) {},
		},
		{
			name:  "handed off, the migration not started yet",
			inst:  boundInstance(migratingTo(testEndpoint)),
			setup: func(*testing.T, *harness) {},
		},
		{
			name:      "failed",
			inst:      boundInstance(migratingTo(testEndpoint)),
			setup:     func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationFails) },
			corrected: true,
		},
		{
			name: "cancelled",
			inst: boundInstance(migratingTo(testEndpoint)),
			setup: func(t *testing.T, h *harness) {
				h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)
				h.cancel(t)
			},
			corrected: true,
		},
		{
			name: "refused, which the instance reports Failed",
			inst: boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: "refused",
			})),
			setup:     func(*testing.T, *harness) {},
			corrected: true,
		},
		{
			name:      "no migration",
			inst:      boundInstance(),
			setup:     func(*testing.T, *harness) {},
			corrected: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, tt.inst, boundGrant())
			h.acquire(t)
			tt.setup(t, h)
			h.power(t, machinev1alpha1.Power_POWER_OFF)

			h.reconcileOK(t)
			h.reconcileOK(t)
			if got := h.calls.count(updatePower); (got > 0) != tt.corrected {
				t.Errorf("%d UpdatePower calls, want power corrected=%v", got, tt.corrected)
			}
		})
	}
}

// A running or succeeded migration holds the machine as it is: no power
// change and no hot-unplug reaches it, so the source neither changes under
// the hypervisor's transfer nor loses a disk the target took over. A
// migration that ended Failed lets both through again.
func TestMigrationHoldsPowerAndVolumes(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
		outcome  fake.MigrationOutcome
		held     bool
	}{
		{name: "running", endpoint: testEndpoint, outcome: fake.MigrationNeverFinishes, held: true},
		{name: "running, the target endpoint withdrawn", outcome: fake.MigrationNeverFinishes, held: true},
		{name: "succeeded", endpoint: testEndpoint, outcome: fake.MigrationSucceeds, held: true},
		{name: "succeeded, the target endpoint withdrawn", outcome: fake.MigrationSucceeds, held: true},
		{name: "failed", endpoint: testEndpoint, outcome: fake.MigrationFails},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutate := []func(*runtimev1alpha1.MachineInstance){withVolumes("root"), powered(runtimev1alpha1.PowerOff)}
			if tt.endpoint != "" {
				mutate = append(mutate, migratingTo(tt.endpoint))
			}
			h := newHarness(t, boundInstance(mutate...), boundGrant(withFinalizer), volumeGrant("root", connected), volumeGrant("data", connected))
			h.running(t, "root", "data")
			h.migrate(t, testEndpoint, tt.outcome)

			// One pass: a withdrawn endpoint's running migration is cancelled
			// at its end, which lets the next pass through.
			h.reconcileOK(t)
			unplugged := h.calls.count(detachVolume) > 0
			applied, _ := h.volumeFinalizerApplied("web.data")
			if tt.held && (unplugged || applied || len(h.plugged(t)) != 2) {
				t.Errorf("the removed volume was unplugged (DetachVolume %v, its copy let go %v) under a %s migration", unplugged, applied, tt.name)
			}
			if !tt.held && (!unplugged || !applied) {
				t.Errorf("the removed volume stayed plugged (DetachVolume %v, its copy let go %v) after the migration failed", unplugged, applied)
			}
			if got := h.calls.count(updatePower) > 0; got == tt.held {
				t.Errorf("power changed %v, want %v", got, !tt.held)
			}
		})
	}
}

// The ERI has no watch, and the lifecycle controller switches over only once
// the source reports its migration Succeeded: a source observes its
// migration every migration poll interval while it runs, and falls
// back to the resync interval once it ended.
func TestMigrationPollsWhileItRuns(t *testing.T) {
	tests := []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		// setup brings the fake host's machine into the test's state.
		setup  func(*testing.T, *harness)
		polled bool
	}{
		{
			name: "handed off: the pass starts it",
			inst: boundInstance(migratingTo(testEndpoint)),
			setup: func(_ *testing.T, h *harness) {
				h.machines.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
			},
			polled: true,
		},
		{
			name:   "running",
			inst:   boundInstance(migratingTo(testEndpoint)),
			setup:  func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationNeverFinishes) },
			polled: true,
		},
		{
			name:  "succeeded",
			inst:  boundInstance(migratingTo(testEndpoint)),
			setup: func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationSucceeds) },
		},
		{
			name:  "failed",
			inst:  boundInstance(migratingTo(testEndpoint)),
			setup: func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationFails) },
		},
		{
			name: "refused, which the instance reports Failed",
			inst: boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: "refused",
			})),
			setup: func(*testing.T, *harness) {},
		},
		{
			name:  "withdrawn while it runs: cancelled by the pass",
			inst:  boundInstance(migratingTo(testEndpoint), func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Migration.Withdrawn = true }),
			setup: func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationNeverFinishes) },
		},
		{
			name:  "no migration",
			inst:  boundInstance(),
			setup: func(*testing.T, *harness) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, tt.inst, boundGrant())
			h.r.migrationPoll = 300 * time.Millisecond
			h.acquire(t)
			tt.setup(t, h)

			res, err := h.reconcile(t)
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			want := h.r.resync
			if tt.polled {
				want = h.r.migrationPoll
			}
			if res.RequeueAfter != want {
				t.Errorf("RequeueAfter = %v, want %v (polled=%v)", res.RequeueAfter, want, tt.polled)
			}
		})
	}
}

// promotable makes boundInstance a migration target at epoch 2 whose role
// turned Active: it reported its endpoint, and is not promoted yet.
func promotable(inst *runtimev1alpha1.MachineInstance) {
	inst.Spec.Epoch, inst.Spec.Role = 2, runtimev1alpha1.RoleActive
	inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://ci-web"}
}

// atEpoch2 puts web.eth0 at the target's epoch.
func atEpoch2(na *runtimev1alpha1.NetworkAttachment) { na.Spec.Epoch = 2 }

// target makes the fake host hold what the target's reconcile acquired for
// a promotable boundInstance, in MIGRATION_TARGET mode: the attachment of
// web.eth0 and the machine, with the given disks plugged, the first as its
// boot volume.
func (h *harness) target(t *testing.T, disks ...string) {
	t.Helper()
	inst := boundInstance(promotable)
	inst.Spec.Role = runtimev1alpha1.RoleMigrationTarget
	attach, err := AttachRequest(inst, "eth0", boundGrant(atEpoch2), []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP})
	if err != nil {
		t.Fatal(err)
	}
	attached, err := h.networkC.Attach(context.Background(), attach)
	if err != nil {
		t.Fatal(err)
	}
	var vols []*machinev1alpha1.Volume
	for i, d := range disks {
		vol := &machinev1alpha1.Volume{Name: d, Device: &corev1alpha1.VolumeDevice{
			Kind: &corev1alpha1.VolumeDevice_EmptyDisk{EmptyDisk: &corev1alpha1.EmptyDisk{SizeBytes: 1}},
		}}
		if i == 0 {
			vol.BootOrder = BootOrder
		}
		vols = append(vols, vol)
	}
	create, err := CreateMachineRequest(inst, []*machinev1alpha1.Interface{Interface("eth0", attached)}, vols)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CreateMachine(context.Background(), create); err != nil {
		t.Fatal(err)
	}
}

// On the flip to Active, the promotion goes first: a hot-unplug the target
// cannot make, or a removed boot volume, must not keep the Machine a
// target, which only its promotion lets run.
func TestPromoteGoesBeforeHotUnplug(t *testing.T) {
	tests := []struct {
		name    string
		volumes []string
		failing bool
	}{
		{name: "the target refuses DetachVolume", volumes: []string{"root"}, failing: true},
		{name: "the boot volume was removed", volumes: []string{"data"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, boundInstance(promotable, withVolumes(tt.volumes...)), boundGrant(atEpoch2, withFinalizer),
				volumeGrant("root", connected), volumeGrant("data", connected))
			h.target(t, "root", "data")
			if tt.failing {
				h.calls.failWith(detachVolume, status.Error(codes.Unavailable, "the target refuses"))
			}

			if _, err := h.reconcile(t); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := h.calls.count(promoteMachine); got != 1 {
				t.Errorf("%d machine Promote calls, want 1", got)
			}
			got, err := h.machineC.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: "ci-web"})
			if err != nil {
				t.Fatal(err)
			}
			if mode := got.GetMachine().GetMode(); mode != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
				t.Errorf("the machine is %v, want it promoted", mode)
			}
		})
	}
}

// migrationReport is the last migration report the reconciler applied, and
// whether it applied one.
func (h *harness) migrationReport() (*runtimeac.InstanceMigrationStatusApplyConfiguration, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var report *runtimeac.InstanceMigrationStatusApplyConfiguration
	applied := false
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil && inst.Status.Conditions == nil {
			report, applied = inst.Status.Migration, true
		}
	}
	return report, applied
}

// A refused Migrate is reported Failed in the instance's status alone: the
// machine reports no migration to the endpoint. That report is what keeps
// Migrate from being called again, which could start the migration after
// the lifecycle controller saw it Failed.
func TestEndedMigrationIsNotStartedAgain(t *testing.T) {
	for _, phase := range []runtimev1alpha1.InstanceMigrationPhase{
		runtimev1alpha1.InstanceMigrationFailed, runtimev1alpha1.InstanceMigrationCancelled, runtimev1alpha1.InstanceMigrationSucceeded,
	} {
		t.Run(string(phase), func(t *testing.T) {
			h := newHarness(t, boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, Phase: phase, Message: "refused",
			})), boundGrant())
			h.acquire(t)
			// An earlier attempt's migration, which the machine still reports.
			h.migrate(t, "fake://earlier", fake.MigrationFails)

			h.reconcileOK(t)
			h.reconcileOK(t)
			if got := h.calls.count(migrateMethod); got != 0 {
				t.Errorf("%d Migrate calls, want none", got)
			}
			if report, applied := h.migrationReport(); applied {
				t.Errorf("the report %+v replaced the instance's, which the machine knows nothing of", report)
			}
		})
	}
}

// aTarget makes boundInstance a MigrationTarget at epoch 2.
func aTarget(inst *runtimev1alpha1.MachineInstance) {
	inst.Spec.Epoch, inst.Spec.Role = 2, runtimev1alpha1.RoleMigrationTarget
}

// A target prepares once: the ERI does not promise PrepareMigration is
// idempotent, and a repeated one may tear down the receiver the source
// migrates to. The endpoint it reported, which outlives a computelet restart,
// says it prepared.
func TestTargetIsPreparedOnce(t *testing.T) {
	h := newHarness(t, boundInstance(aTarget, reporting(runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://ci-web"})), boundGrant(atEpoch2))
	for range 3 {
		h.reconcileOK(t)
	}
	if got := h.calls.count(prepareMethod); got != 0 {
		t.Errorf("%d PrepareMigration calls for a target that reported its endpoint, want none", got)
	}
	if got := h.calls.count(createMachine); got == 0 {
		t.Error("the prepared target was not realized")
	}
}

// A Migrate the host answers STALE_EPOCH or FENCED is reported Failed, and
// the instance Superseded, as fail does for any call: it is held, and
// Migrate is not called again.
func TestSupersededMigrateIsHeld(t *testing.T) {
	for name, refusal := range map[string]error{
		"STALE_EPOCH": eristatus.StaleEpoch("a newer epoch holds the machine"),
		"FENCED":      eristatus.Fenced("the machine is fenced"),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
			h.acquire(t)
			h.calls.failWith(migrateMethod, refusal)

			res, err := h.reconcile(t)
			if err != nil || res.RequeueAfter != 0 {
				t.Errorf("reconcile = %+v, %v, want neither a retry nor a requeue", res, err)
			}
			if got := h.readyReason(); got != runtimev1alpha1.ReasonSuperseded {
				t.Errorf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonSuperseded)
			}
			report, _ := h.migrationReport()
			if report == nil || *report.TargetEndpoint != testEndpoint || *report.Phase != runtimev1alpha1.InstanceMigrationFailed {
				t.Errorf("migration report %+v, want the migration to %s Failed", report, testEndpoint)
			}
		})
	}
}

// A target endpoint replaced while the migration to the old one still runs
// cancels that migration first: a Migrate to another endpoint while one runs
// is refused (CONFLICT), which would report the new migration Failed.
func TestReplacedEndpointCancelsTheRunningMigrationFirst(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo("fake://new")), boundGrant())
	h.acquire(t)
	h.migrate(t, "fake://old", fake.MigrationNeverFinishes)

	h.reconcileOK(t)
	if got := h.calls.count(cancelMethod); got != 1 {
		t.Errorf("%d CancelMigration calls, want 1", got)
	}
	got, err := h.machineC.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: "ci-web"})
	if err != nil {
		t.Fatal(err)
	}
	if m := got.GetMachine().GetMigration(); m.GetTargetEndpoint() != "fake://new" || m.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
		t.Errorf("the machine's migration is %v to %q, want it Running to fake://new", m.GetPhase(), m.GetTargetEndpoint())
	}
	report, _ := h.migrationReport()
	if report == nil || *report.TargetEndpoint != "fake://new" || *report.Phase != runtimev1alpha1.InstanceMigrationRunning {
		t.Errorf("migration report %+v, want the migration to fake://new Running", report)
	}
}

// A target takes its instance's finalizer before it calls the host: without
// it, nothing would release what PrepareMigration readied.
func TestTargetTakesItsFinalizerFirst(t *testing.T) {
	h := newHarness(t, boundInstance(aTarget), boundGrant(atEpoch2))
	h.applyErr = goneOn("MachineInstance", apierrors.NewNotFound(schema.GroupResource{Group: runtimev1alpha1.GroupName, Resource: "machineinstances"}, "web"))

	h.reconcileOK(t)
	if got := h.calls.count(prepareMethod) + h.calls.count(createMachine); got != 0 {
		t.Errorf("%d CreateMachine and PrepareMigration calls for a target whose finalizer could not be added, want none", got)
	}
	h.expectEmpty(t)
}

// A target held Superseded, or Invalid at its generation, calls the host no
// more, as an Active instance does not.
func TestHeldTargetCallsNothing(t *testing.T) {
	for _, reason := range []string{runtimev1alpha1.ReasonSuperseded, runtimev1alpha1.ReasonInvalid} {
		t.Run(reason, func(t *testing.T) {
			inst := boundInstance(aTarget)
			inst.Generation = 3
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse,
				Reason: reason, ObservedGeneration: 3, LastTransitionTime: metav1.Now()}}
			h := newHarness(t, inst, boundGrant(atEpoch2))

			h.reconcileOK(t)
			if got := h.calls.count(createMachine) + h.calls.count(prepareMethod); got != 0 {
				t.Errorf("%d CreateMachine and PrepareMigration calls for a held target, want none", got)
			}
			if applied, _ := h.finalizerApplied("web.eth0"); applied {
				t.Error("a held target took its grant copy")
			}
		})
	}
}

func unheld(va *runtimev1alpha1.VolumeAttachment) { va.Finalizers = nil }

// Promote puts the finalizer on every grant copy before its first call, as
// realize does: a copy replaced since the target took it is otherwise
// promoted unheld.
func TestPromoteHoldsEveryGrantCopy(t *testing.T) {
	h := newHarness(t, boundInstance(promotable, withVolumes("root")), boundGrant(atEpoch2), volumeGrant("root", connected, unheld))
	h.target(t, "root")
	h.calls.failWith(promoteMachine, status.Error(codes.Unavailable, "injected"))

	if _, err := h.reconcile(t); err == nil {
		t.Fatal("reconcile succeeded although Promote failed")
	}
	if applied, set := h.finalizerApplied("web.eth0"); !applied || !set {
		t.Errorf("web.eth0's finalizer applied=%v set=%v, want it set", applied, set)
	}
	if applied, set := h.volumeFinalizerApplied("web.root"); !applied || !set {
		t.Errorf("web.root's finalizer applied=%v set=%v, want it set", applied, set)
	}
	if got := h.calls.count(createMachine); got != 0 {
		t.Errorf("%d CreateMachine calls before the promotion, want none", got)
	}
}

// withdrawn makes boundInstance a source whose target endpoint was taken
// back by a rollback.
func withdrawn(endpoint string) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) {
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, Withdrawn: true}
	}
}

// A target endpoint withdrawn (a rollback) gets a definitive answer from
// the source: a migration to it that still runs is cancelled and reported
// Cancelled; one that won the race is reported Succeeded and not cancelled;
// a machine with no migration to it is reported Cancelled with
// NotStartedMessage, written only now that the computelet has seen the endpoint
// withdrawn. Migrate is never called for a withdrawn endpoint. The lifecycle
// controller keeps the target until one of these answers, so it never
// deletes the only running copy of the Machine.
func TestWithdrawnEndpointGetsADefinitiveAnswer(t *testing.T) {
	for _, tt := range []struct {
		name    string
		setup   func(*testing.T, *harness)
		phase   runtimev1alpha1.InstanceMigrationPhase
		message string
		cancels int
	}{
		{"running", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationNeverFinishes) },
			runtimev1alpha1.InstanceMigrationCancelled, "cancelled by CancelMigration", 1},
		{"succeeded", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationSucceeds) },
			runtimev1alpha1.InstanceMigrationSucceeded, "", 0},
		{"failed", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationFails) },
			runtimev1alpha1.InstanceMigrationFailed, "the fake's migration hook failed the migration", 0},
		{"never started", func(*testing.T, *harness) {},
			runtimev1alpha1.InstanceMigrationCancelled, runtimev1alpha1.NotStartedMessage, 0},
		{"only an earlier attempt's migration", func(t *testing.T, h *harness) { h.migrate(t, "fake://earlier", fake.MigrationFails) },
			runtimev1alpha1.InstanceMigrationCancelled, runtimev1alpha1.NotStartedMessage, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withdrawn(testEndpoint)), boundGrant())
			h.acquire(t)
			tt.setup(t, h)
			migrates := h.calls.count(migrateMethod)

			h.reconcileOK(t)
			if got := h.calls.count(migrateMethod) - migrates; got != 0 {
				t.Errorf("%d Migrate calls for a withdrawn endpoint, want none", got)
			}
			if got := h.calls.count(cancelMethod); got != tt.cancels {
				t.Errorf("%d CancelMigration calls, want %d", got, tt.cancels)
			}
			report, _ := h.migrationReport()
			if report == nil || *report.TargetEndpoint != testEndpoint || *report.Phase != tt.phase ||
				(tt.message != "" && (report.Message == nil || *report.Message != tt.message)) {
				t.Errorf("migration report %+v, want the migration to %s %s (%q)", report, testEndpoint, tt.phase, tt.message)
			}
		})
	}
}

// A withdrawn endpoint's answer is final: once reported, a pass that reads
// the endpoint still handed off (a stale cache) never starts a migration to
// it.
func TestWithdrawnAnswerIsFinal(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
		TargetEndpoint: testEndpoint, Phase: runtimev1alpha1.InstanceMigrationCancelled, Message: runtimev1alpha1.NotStartedMessage,
	})), boundGrant())
	h.acquire(t)
	h.reconcileOK(t)
	if got := h.calls.count(migrateMethod); got != 0 {
		t.Errorf("%d Migrate calls after the endpoint was answered not started, want none", got)
	}
}
