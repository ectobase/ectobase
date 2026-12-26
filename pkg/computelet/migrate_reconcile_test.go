// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// attemptFor is the attempt id a test migrates to endpoint as: testAttempt
// to testEndpoint, and one of its own to any other.
func attemptFor(endpoint string) string {
	if endpoint == testEndpoint {
		return testAttempt
	}
	return "attempt-" + strings.NewReplacer(":", "", "/", "").Replace(endpoint)
}

// testAttempt is the attempt a test migrates to testEndpoint as.
const testAttempt = "attempt-1"

// receivedAttempt is the attempt a test's migration target receives.
const receivedAttempt = "attempt-received"

var (
	updatePower     = machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName
	migrateMethod   = machinev1alpha1.MachineRuntime_Migrate_FullMethodName
	cancelMethod    = machinev1alpha1.MachineRuntime_CancelMigration_FullMethodName
	detachVolume    = machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName
	prepareMethod   = machinev1alpha1.MachineRuntime_PrepareMigration_FullMethodName
	promoteMachine  = machinev1alpha1.MachineRuntime_Promote_FullMethodName
	createMachine   = machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName
	deleteMethod    = machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName
	migrationPhases = map[fake.MigrationOutcome]machinev1alpha1.MigrationPhase{
		fake.MigrationSucceeds:           machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED,
		fake.MigrationFails:              machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED,
		fake.MigrationFailsAfterTransfer: machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED,
		fake.MigrationNeverFinishes:      machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING,
	}
)

// migratingTo makes boundInstance a source asked to migrate to endpoint.
func migratingTo(endpoint string) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) {
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attemptFor(endpoint)}
	}
}

// reporting makes boundInstance show the migration report r.
func reporting(r runtimev1alpha1.InstanceMigrationStatus) func(*runtimev1alpha1.MachineInstance) {
	return func(inst *runtimev1alpha1.MachineInstance) { inst.Status.Migration = &r }
}

// connected gives a volume grant copy a volume context realize can decode.
func connected(va *runtimev1alpha1.VolumeAttachment) {
	va.Status.Context = fakes.VolumeContext(va.Spec.VolumeRef.Name)
	va.Status.PromotedEpoch, va.Status.Handover = va.Spec.Epoch, &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true}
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
	resp, err := h.machineC.Migrate(context.Background(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: endpoint, AttemptId: attemptFor(endpoint)})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resp.GetMigration().GetPhase(), migrationPhases[outcome]; got != want {
		t.Fatalf("the fake's migration is %v, want %v", got, want)
	}
}

// cancel cancels the fake host's migration of boundInstance to testEndpoint.
func (h *harness) cancel(t *testing.T) {
	t.Helper()
	ref, err := MachineRef(boundInstance())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CancelMigration(context.Background(), &machinev1alpha1.CancelMigrationRequest{Ref: ref, AttemptId: testAttempt, TargetEndpoint: testEndpoint}); err != nil {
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
			name: "refused and tombstoned, which the instance reports durably Failed",
			inst: boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, AttemptID: testAttempt, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: "refused", Durable: true,
			})),
			setup:     func(*testing.T, *harness) {},
			corrected: true,
		},
		{
			// A host that holds no outcome may still transfer the machine.
			name: "reported Failed, not durably",
			inst: boundInstance(migratingTo(testEndpoint), reporting(runtimev1alpha1.InstanceMigrationStatus{
				TargetEndpoint: testEndpoint, AttemptID: testAttempt, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: "refused",
			})),
			setup: func(*testing.T, *harness) {},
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
// turned to Execution: it reported its endpoint, and is not promoted yet.
func promotable(inst *runtimev1alpha1.MachineInstance) {
	inst.Spec.Epoch, inst.Spec.Role = 2, runtimev1alpha1.RoleExecution
	inst.Status.Migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://ci-web"}
	inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: receivedAttempt}
}

// ofPromotable and ofATarget make a volume's grant one of that instance (see boundTo).
func ofPromotable(va *runtimev1alpha1.VolumeAttachment) { boundTo(boundInstance(promotable))(va) }
func ofATarget(va *runtimev1alpha1.VolumeAttachment)    { boundTo(boundInstance(aTarget))(va) }

// atEpoch2 puts web.eth0 at the target's epoch, bound where testHost's
// Attach plumbs it and committed with that binding (see handoffPending).
func atEpoch2(na *runtimev1alpha1.NetworkAttachment) {
	na.Spec.Epoch = 2
	host := fake.NewNetworkPlugin()
	host.Node = testNode
	na.Status.Binding = &runtimev1alpha1.NetworkBinding{Data: host.Binding(na.BackendAttachmentID()), Epoch: 2}
	na.Status.CommittedBinding = na.Status.Binding.DeepCopy()
}

// target makes the fake host hold what the target's reconcile acquired for
// a promotable boundInstance, in MIGRATION_TARGET mode: the attachment of
// web.eth0, the staged volumes disks (its own without any), and the machine, with them plugged, the
// first as its boot volume, prepared for receivedAttempt and received paused, as a
// host with paused receive holds a target whose source succeeded.
func (h *harness) target(t *testing.T, disks ...string) {
	t.Helper()
	if len(disks) == 0 {
		disks = []string{itsDisk}
	}
	h.machines.Link(fake.NewMigrationLink())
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
			Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: "/dev/fake/" + d},
		}}
		if i == 0 {
			vol.BootOrder = BootOrder
		}
		vols = append(vols, vol)
		h.staged(t, inst, volumeGrant(d, connected, boundTo(inst)))
	}
	create, err := CreateMachineRequest(inst, []*machinev1alpha1.Interface{Interface("eth0", attach.GetAttachmentId(), attached)}, vols)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CreateMachine(context.Background(), create); err != nil {
		t.Fatal(err)
	}
	ref, err := MachineRef(inst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.PrepareMigration(context.Background(), &machinev1alpha1.PrepareMigrationRequest{Ref: ref, AttemptId: receivedAttempt}); err != nil {
		t.Fatal(err)
	}
	if !h.machines.Receive(ref.GetId(), receivedAttempt) {
		t.Fatal("the target did not receive")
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
				volumeGrant("root", connected, ofPromotable), volumeGrant("data", connected, ofPromotable))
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
				TargetEndpoint: testEndpoint, AttemptID: testAttempt, Phase: phase, Message: "refused", Durable: true,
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

// endpointRuntime answers PrepareMigration with an endpoint of its own.
type endpointRuntime struct {
	machinev1alpha1.MachineRuntimeClient
	endpoint string
}

func (r endpointRuntime) PrepareMigration(context.Context, *machinev1alpha1.PrepareMigrationRequest, ...grpc.CallOption) (*machinev1alpha1.PrepareMigrationResponse, error) {
	return &machinev1alpha1.PrepareMigrationResponse{Endpoint: r.endpoint}, nil
}

// Central refuses the whole report of a cell with a longer endpoint, so the host does not
// report one, and says why it is not ready.
func TestTargetWithTooLongAnEndpointIsNotPrepared(t *testing.T) {
	for n, reported := range map[int]bool{runtimev1alpha1.MaxEndpointLength: true, runtimev1alpha1.MaxEndpointLength + 1: false} {
		h := newHarness(t, boundInstance(aTarget), boundGrant(atEpoch2))
		h.r.machines = endpointRuntime{h.r.machines, strings.Repeat("x", n)}
		_, _ = h.reconcile(t)
		report, _ := h.migrationReport()
		if got := report != nil && report.Endpoint != nil; got != reported {
			t.Errorf("an endpoint of %d bytes was reported: %t, want %t", n, got, reported)
		}
		if said := strings.Contains(h.readyMessage(), "at most 512 are allowed"); said == reported {
			t.Errorf("an endpoint of %d bytes: Ready says %q", n, h.readyMessage())
		}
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
	h := newHarness(t, boundInstance(promotable, withVolumes("root")), boundGrant(atEpoch2), volumeGrant("root", connected, ofPromotable, unheld))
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
		inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attemptFor(endpoint), Withdrawn: true}
	}
}

// A withdrawn attempt (a rollback) is answered from CancelMigration of it,
// which the host holds durably ([af] §4.22.1): a migration that still runs
// is cancelled and reported Cancelled; one that won the race is reported
// Succeeded; a failed one Failed. A machine that shows no migration of the
// attempt is never taken as "not started": CancelMigration leaves a
// tombstone, so a Migrate of it still on its way cannot start it, and that
// is the durable answer. Migrate is never called for a withdrawn endpoint.
// The lifecycle controller keeps the target until one of these answers, so
// it never deletes the only running copy of the Machine.
func TestWithdrawnEndpointGetsADefinitiveAnswer(t *testing.T) {
	for _, tt := range []struct {
		name    string
		setup   func(*testing.T, *harness)
		phase   runtimev1alpha1.InstanceMigrationPhase
		message string
		durable bool
	}{
		{"running", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationNeverFinishes) },
			runtimev1alpha1.InstanceMigrationCancelled, "cancelled by CancelMigration", true},
		{"succeeded", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationSucceeds) },
			runtimev1alpha1.InstanceMigrationSucceeded, "", true},
		{"failed", func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationFails) },
			runtimev1alpha1.InstanceMigrationFailed, "the fake's migration hook failed the migration", true},
		{"never started", func(*testing.T, *harness) {},
			runtimev1alpha1.InstanceMigrationCancelled, "cancelled by CancelMigration before it started", true},
		{"only an earlier attempt's migration", func(t *testing.T, h *harness) { h.migrate(t, "fake://earlier", fake.MigrationFails) },
			runtimev1alpha1.InstanceMigrationCancelled, "cancelled by CancelMigration before it started", true},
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
			if got := h.calls.count(cancelMethod); got != 1 {
				t.Errorf("%d CancelMigration calls, want 1", got)
			}
			report, _ := h.migrationReport()
			if report == nil || *report.TargetEndpoint != testEndpoint || *report.AttemptID != testAttempt || *report.Phase != tt.phase ||
				(tt.message != "" && (report.Message == nil || *report.Message != tt.message)) || (report.Durable != nil && *report.Durable) != tt.durable {
				t.Errorf("migration report %+v, want attempt %s to %s %s (%q), durable %v", report, testAttempt, testEndpoint, tt.phase, tt.message, tt.durable)
			}
		})
	}
}

// A withdrawn attempt's answer is final: once reported, a pass that reads
// the endpoint still handed off (a stale cache) never starts it, and a pass
// that reads it withdrawn calls nothing more.
func TestWithdrawnAnswerIsFinal(t *testing.T) {
	answer := reporting(runtimev1alpha1.InstanceMigrationStatus{
		TargetEndpoint: testEndpoint, AttemptID: testAttempt, Phase: runtimev1alpha1.InstanceMigrationCancelled,
		Message: "cancelled by CancelMigration before it started", Durable: true,
	})
	for name, inst := range map[string]*runtimev1alpha1.MachineInstance{
		"handed off (a stale cache)": boundInstance(migratingTo(testEndpoint), answer),
		"withdrawn":                  boundInstance(withdrawn(testEndpoint), answer),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, inst, boundGrant())
			h.acquire(t)
			h.reconcileOK(t)
			if got := h.calls.count(migrateMethod) + h.calls.count(cancelMethod); got != 0 {
				t.Errorf("%d Migrate or CancelMigration calls after the attempt was answered, want none", got)
			}
		})
	}
}

// MCMigrationRB as a unit spec ([af] §4.22.1, spec 44): a Migrate whose
// answer the computelet never got (its call timed out, the host has not run
// it yet), then the endpoint withdrawn. The machine shows no migration, and
// the answer comes from CancelMigration, which tombstones the attempt: the
// late Migrate, once the host runs it, is refused, and the source runs on.
func TestWithdrawnAfterALostMigrate(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
	h.acquire(t)
	h.r.callTimeout = 100 * time.Millisecond
	release := h.machines.HoldMigrate()
	defer release()
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("the reconcile whose Migrate times out succeeded")
	}
	if ops, _ := h.r.journal.AttemptCalls(testAttempt); ops[JournalMigrate].State != JournalUncertain {
		t.Errorf("the timed-out Migrate is journalled %+v, want Uncertain", ops[JournalMigrate])
	}

	h.setInstance(t, boundInstance(withdrawn(testEndpoint)))
	h.reconcileOK(t)
	report, _ := h.migrationReport()
	if report == nil || *report.Phase != runtimev1alpha1.InstanceMigrationCancelled || report.Durable == nil || !*report.Durable {
		t.Fatalf("migration report %+v, want the attempt durably Cancelled", report)
	}

	release()
	ref, _ := MachineRef(boundInstance())
	if _, err := h.machineC.Migrate(context.Background(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: testEndpoint, AttemptId: testAttempt}); eristatus.Reason(err) != eristatus.ReasonCancelled {
		t.Errorf("the late Migrate: %v, want CANCELLED", err)
	}
	got, err := h.machineC.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if m := got.GetMachine(); m.GetMigration() != nil || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Errorf("the source is %v with migration %v, want RUNNING with none", m.GetState(), m.GetMigration())
	}
}

// A CancelMigration whose answer is lost changes nothing reported: the next
// pass repeats it, and reports the established outcome (spec 42).
func TestWithdrawnCancelAnswerLost(t *testing.T) {
	h := newHarness(t, boundInstance(withdrawn(testEndpoint)), boundGrant())
	h.acquire(t)
	h.migrate(t, testEndpoint, fake.MigrationNeverFinishes)
	h.machines.DropAnswers("CancelMigration", 1)
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("the reconcile whose CancelMigration answer is lost succeeded")
	}
	if report, applied := h.migrationReport(); applied {
		t.Fatalf("a report %+v without an answer", report)
	}
	h.reconcileOK(t)
	if got := h.calls.count(cancelMethod); got != 2 {
		t.Errorf("%d CancelMigration calls, want 2", got)
	}
	report, _ := h.migrationReport()
	if report == nil || *report.Phase != runtimev1alpha1.InstanceMigrationCancelled || report.Durable == nil || !*report.Durable {
		t.Errorf("migration report %+v, want the established durable Cancelled", report)
	}
}

// A refused Migrate is tombstoned before it is reported: a Migrate of the
// attempt still on its way can no longer start it, so its Failed report is
// durable, which lets the lifecycle controller roll back.
func TestRefusedMigrateIsTombstoned(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
	h.acquire(t)
	h.calls.failWith(migrateMethod, eristatus.Unsupported("the machine does not run"))
	h.reconcileOK(t)
	if got := h.calls.count(cancelMethod); got != 1 {
		t.Errorf("%d CancelMigration calls, want 1", got)
	}
	report, _ := h.migrationReport()
	if report == nil || *report.Phase != runtimev1alpha1.InstanceMigrationFailed || report.Durable == nil || !*report.Durable ||
		(report.TransferStarted != nil && *report.TransferStarted) {
		t.Errorf("migration report %+v, want a durable Failed before the transfer", report)
	}
	if ops, _ := h.r.journal.AttemptCalls(testAttempt); ops[JournalMigrate].State != JournalFailed || ops[JournalCancelMigration].Phase != "MIGRATION_PHASE_CANCELLED" {
		t.Errorf("journal %+v, want Migrate Failed and CancelMigration answered CANCELLED", ops)
	}
}

// Every Migrate is journalled before it is issued: a journal that cannot
// record it stops the call.
func TestMigrateIsJournalledFirst(t *testing.T) {
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
	h.acquire(t)
	// A journal on disk that was never verified records nothing; one
	// whose append fails (a full filesystem) neither.
	unwritable := openVerified(t, initDir(t), "")
	unwritable.fault = func(string, *JournalEntry) error { return syscall.ENOSPC }
	for name, tc := range map[string]struct {
		j    *Journal
		want error
	}{
		"unverified": {OpenJournal(t.TempDir()), ErrJournalUnverified},
		"unwritable": {unwritable, ErrJournalUnwritable},
	} {
		h.r.journal = tc.j
		if _, err := h.reconcile(t); !errors.Is(err, tc.want) {
			t.Errorf("%s: reconcile: %v, want %v", name, err, tc.want)
		}
		if got := h.calls.count(migrateMethod); got != 0 {
			t.Errorf("%s: %d Migrate calls without a journal record, want none", name, got)
		}
	}

	h.r.journal = openVerified(t, initDir(t), "")
	h.reconcileOK(t)
	ops, ok := h.r.journal.AttemptCalls(testAttempt)
	if !ok {
		t.Fatal("no journal record of the attempt")
	}
	if e := ops[JournalMigrate]; e.State != JournalCompleted || e.Phase != "MIGRATION_PHASE_SUCCEEDED" || e.Key.Endpoint != testEndpoint {
		t.Errorf("journal record %+v, want Migrate Completed SUCCEEDED to %s", e, testEndpoint)
	}
}

// setInstance replaces the spec of the instance the reconciler reads, as a
// delivery from central would.
func (h *harness) setInstance(t *testing.T, want *runtimev1alpha1.MachineInstance) {
	t.Helper()
	cur := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(context.Background(), client.ObjectKeyFromObject(want), cur); err != nil {
		t.Fatal(err)
	}
	cur.Spec = want.Spec
	if err := h.r.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
}

// inventoryPass resolves h's journal from the machines the fake host lists,
// as the inventory pass does (see ResolveListed).
func (h *harness) inventoryPass(t *testing.T) {
	t.Helper()
	list, err := h.machineC.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.r.journal.ResolveListed(list.GetMachines(), nil, nil); err != nil {
		t.Fatal(err)
	}
}

// A Migrate whose answer was lost, and whose session ended before any
// later call of its attempt was answered, is resolved by the host listing
// the attempt: otherwise, once the attempt ends without handing the
// machine over and central rolls back, nothing calls the attempt again
// (the withdrawn answer is settled), the source runs on and is never
// deleted, and the entry would keep the host quarantined for good. Only a
// listing that names the attempt resolves it: one that shows another
// attempt, or none, leaves it unresolved, as the Migrate may still start.
func TestUncertainMigrateResolvedByTheListedAttempt(t *testing.T) {
	dir := initDir(t)
	h := newHarness(t, boundInstance(migratingTo(testEndpoint)), boundGrant())
	h.acquire(t)
	h.r.journal = openVerified(t, dir, "")
	h.machines.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationFails })
	h.machines.DropAnswers("Migrate", 1)
	if _, err := h.reconcile(t); err == nil {
		t.Fatal("the reconcile whose Migrate answer is lost succeeded")
	}
	ann := h.r.journal.Annotation()
	_ = h.r.journal.Close()

	// The computelet restarts: a new session reads the Migrate back
	// Uncertain. The host shows the attempt, which failed before its
	// transfer, so it calls nothing of the attempt, and reports it.
	h.r.journal = openVerified(t, dir, ann)
	if un := h.r.journal.Unresolved(); len(un) != 1 || un[0].Op != JournalMigrate {
		t.Fatalf("unresolved %+v, want the Migrate", un)
	}
	calls := h.calls.count(migrateMethod) + h.calls.count(cancelMethod)
	h.reconcileOK(t)
	// Central rolls back on that positive evidence: the withdrawn answer
	// is settled, and nothing is called.
	report, _ := h.migrationReport()
	if report == nil || !NeverHandedOver(&runtimev1alpha1.InstanceMigrationStatus{
		Phase: *report.Phase, Durable: report.Durable != nil && *report.Durable, TransferStarted: report.TransferStarted != nil && *report.TransferStarted}) {
		t.Fatalf("migration report %+v, want a durable Failed before the transfer", report)
	}
	h.setInstance(t, boundInstance(withdrawn(testEndpoint)))
	h.setReport(t, report)
	h.reconcileOK(t)
	if got := h.calls.count(migrateMethod) + h.calls.count(cancelMethod) - calls; got != 0 {
		t.Fatalf("%d calls of the attempt after the restart, want none: %v", got, h.calls.methods())
	}
	if len(h.r.journal.Unresolved()) != 1 {
		t.Fatal("nothing but the inventory pass resolves the Migrate")
	}

	h.inventoryPass(t)
	if un := h.r.journal.Unresolved(); len(un) != 0 {
		t.Fatalf("unresolved %+v after the host listed the attempt", un)
	}
	if e := h.r.journal.Entries(); e[0].Resolved != resolvedListed {
		t.Fatalf("the Migrate is resolved %q, want %q", e[0].Resolved, resolvedListed)
	}
}

// setReport stores the migration report r on the instance the reconciler
// reads, as its apply would have.
func (h *harness) setReport(t *testing.T, r *runtimeac.InstanceMigrationStatusApplyConfiguration) {
	t.Helper()
	cur := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(context.Background(), client.ObjectKeyFromObject(boundInstance()), cur); err != nil {
		t.Fatal(err)
	}
	m := &runtimev1alpha1.InstanceMigrationStatus{Phase: *r.Phase}
	for dst, src := range map[*string]*string{&m.TargetEndpoint: r.TargetEndpoint, &m.AttemptID: r.AttemptID, &m.Message: r.Message} {
		if src != nil {
			*dst = *src
		}
	}
	m.Durable, m.TransferStarted = r.Durable != nil && *r.Durable, r.TransferStarted != nil && *r.TransferStarted
	cur.Status.Migration = m
	if err := h.r.Status().Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
}

// otherAttemptConn answers every call of method for attempt "other".
type otherAttemptConn struct {
	grpc.ClientConnInterface
	method string
}

func (c *otherAttemptConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...); err != nil || method != c.method {
		return err
	}
	switch r := reply.(type) {
	case *machinev1alpha1.CancelMigrationResponse:
		r.GetMigration().AttemptId = "other"
	case *machinev1alpha1.MigrateResponse:
		r.GetMigration().AttemptId = "other"
	}
	return nil
}

// A Migrate or CancelMigration answered for another attempt is no answer
// for its own: it is journalled Uncertain, not Completed, resolves no
// other call of the attempt, reports nothing, and is asked again.
func TestAnswerForAnotherAttemptIsNoAnswer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		inst   *runtimev1alpha1.MachineInstance
		setup  func(*testing.T, *harness)
		method string
		op     JournalOp
	}{
		{"CancelMigration of a withdrawn attempt", boundInstance(withdrawn(testEndpoint)),
			func(t *testing.T, h *harness) { h.migrate(t, testEndpoint, fake.MigrationNeverFinishes) }, cancelMethod, JournalCancelMigration},
		{"Migrate", boundInstance(migratingTo(testEndpoint)), func(*testing.T, *harness) {}, migrateMethod, JournalMigrate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.inst, boundGrant())
			h.acquire(t)
			tc.setup(t, h)
			ref, _ := MachineRef(boundInstance())
			// An earlier call of the attempt, never answered.
			_, _ = h.r.journal.BeginAttempt(JournalMigrate, testAttempt, ref, testEndpoint)
			_ = h.r.journal.Abandon()
			h.r.machines = machinev1alpha1.NewMachineRuntimeClient(&otherAttemptConn{ClientConnInterface: h.machineConn, method: tc.method})
			if _, err := h.reconcile(t); !errors.Is(err, errOtherAttempt) {
				t.Fatalf("reconcile: %v, want an error for the other attempt's answer", err)
			}
			ops, _ := h.r.journal.AttemptCalls(testAttempt)
			if e := ops[tc.op]; e.State != JournalUncertain {
				t.Errorf("the %s answered for another attempt is journalled %+v, want Uncertain", tc.op, e)
			}
			if len(h.r.journal.Unresolved()) != 2 {
				t.Errorf("unresolved %+v: the earlier call stays unresolved", h.r.journal.Unresolved())
			}
			if report, applied := h.migrationReport(); applied {
				t.Errorf("a report %+v without an answer", report)
			}
		})
	}
}
