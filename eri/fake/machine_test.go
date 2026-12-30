// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

func TestMachineRuntimeAdvertisesGuestHostname(t *testing.T) {
	info, err := identityv1alpha1.NewIdentityClient(fake.Serve(t, fake.NewMachineRuntime().Register)).
		GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := info.GetCapabilities()["eri.ectobase.dev/guest-hostname"]; got != "true" {
		t.Fatalf("guest-hostname = %q, want true", got)
	}
}

func TestMachineRuntimeConformance(t *testing.T) {
	// Each fake models one host (ERI spec §7.8), so migration runs between
	// two separate servers, linked so that the target receives paused.
	source, target := linked()
	var sequence atomic.Int64
	fixture := pausedFixture(t, source, target, conformance.MachineFixture{
		NewSpec: func(*testing.T) *machinev1alpha1.MachineSpec {
			// A target has its own spec but must get its source's seed.
			n := sequence.Add(1)
			return &machinev1alpha1.MachineSpec{
				Resources:  &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 256 << 20},
				UserData:   fmt.Appendf(nil, "#cloud-config\n# eri-migration-user-data-%d\n", n),
				Hostname:   fmt.Sprintf("guest-%d", n),
				Volumes:    []*machinev1alpha1.Volume{{Name: "root", AttachmentId: fmt.Sprintf("disk-%d", n)}},
				Interfaces: []*machinev1alpha1.Interface{{Name: "eth0", AttachmentId: fmt.Sprintf("card-%d", n)}},
			}
		},
	})
	source.VolumeSlots++ // Four free slots beside the disk in the spec.
	conformance.MachineRuntime(t, fixture)
	expectClean(t, source, target)
}

// TestMachineRuntimeConformanceUnlinked runs the suite against fakes on no
// MigrationLink: runtimes without paused receive, whose rows it skips.
func TestMachineRuntimeConformanceUnlinked(t *testing.T) {
	source, target := fake.NewMachineRuntime(), fake.NewMachineRuntime()
	conformance.MachineRuntime(t, conformance.MachineFixture{
		Source:      withoutHostname{source}.serve(t),
		Target:      dialer(fake.Serve(t, target.Register)),
		ConsoleSpec: consoleSpec,
		Restart:     func(*testing.T) { source.Restart() },
		HoldRequest: holdRequest(source),
		LoseExecution: func(t *testing.T, id string) {
			if !target.SetTerminated(id, true) {
				t.Fatalf("the target host has no machine %s", id)
			}
		},
	})
	expectClean(t, source, target)
}

// holdRequest is a fixture's HoldRequest on source.
func holdRequest(source *fake.MachineRuntime) func(*testing.T, string, bool) {
	return func(t *testing.T, id string, hold bool) {
		if !source.HoldRequest(id, hold) {
			t.Fatalf("the source host has no machine %s", id)
		}
	}
}

// linked returns two fakes on one MigrationLink.
func linked(opts ...func(*fake.MachineRuntime)) (source, target *fake.MachineRuntime) {
	link := fake.NewMigrationLink()
	source, target = fake.NewMachineRuntime(), fake.NewMachineRuntime()
	for _, f := range []*fake.MachineRuntime{source, target} {
		for _, o := range opts {
			o(f)
		}
		f.Link(link)
	}
	return source, target
}

// pausedFixture is f with source and target served, and every hook into
// the fakes the suite takes.
func pausedFixture(t *testing.T, source, target *fake.MachineRuntime, f conformance.MachineFixture) conformance.MachineFixture {
	f.Source = dialer(fake.Serve(t, source.Register))
	f.Target = dialer(fake.Serve(t, target.Register))
	f.ConsoleSpec = consoleSpec
	f.Restart = func(*testing.T) { source.Restart() }
	f.RestartTarget = func(*testing.T) { target.Restart() }
	f.HoldCreate = func(_ *testing.T, id string) (<-chan struct{}, func()) {
		release := source.HoldCall("CreateMachine", id)
		return source.Holding("CreateMachine", id), release
	}
	f.HoldRequest = holdRequest(source)
	f.Disks = func(_ *testing.T, id string) map[string]string { return source.Disks(id) }
	f.PlugUnrecorded = func(t *testing.T, id string, v *machinev1alpha1.Volume) {
		if !source.PlugUnrecorded(id, v) {
			t.Fatalf("the source host has no machine %s", id)
		}
	}
	source.VolumeSlots, f.VolumeSlots = 4, 4
	f.LoseExecution = func(t *testing.T, id string) {
		if !target.SetTerminated(id, true) {
			t.Fatalf("the target host has no machine %s", id)
		}
	}
	f.Executes = func(_ *testing.T, id string) bool { return target.Executes(id) }
	f.Resumes = func(_ *testing.T, id string) int { return target.Resumes(id) }
	f.CrashPromote = func(_ *testing.T, id string, afterResume bool) {
		fault := fake.PromoteCrashBeforeResume
		if afterResume {
			fault = fake.PromoteCrashAfterResume
		}
		var once atomic.Bool
		target.SetPromoteHook(func(ref *machinev1alpha1.MachineRef) fake.PromoteFault {
			if ref.GetId() == id && once.CompareAndSwap(false, true) {
				return fault
			}
			return fake.PromoteNormally
		})
	}
	f.HangVMM = func(t *testing.T, id string, hang bool) {
		if !target.SetUnreadable(id, hang) {
			t.Fatalf("the target host has no machine %s", id)
		}
	}
	return f
}

// TestMachineRuntimeConformanceAsync runs the suite against fakes whose state
// progresses asynchronously, as a real host's does: the eventual assertions
// wait for it, and a migration runs long enough for CancelMigration to stop it.
func TestMachineRuntimeConformanceAsync(t *testing.T) {
	newHost := func() *fake.MachineRuntime {
		f := fake.NewMachineRuntime()
		f.StateDelay = 100 * time.Millisecond
		return f
	}
	source, target := newHost(), newHost()
	conformance.MachineRuntime(t, conformance.MachineFixture{
		Source:       dialer(fake.Serve(t, source.Register)),
		Target:       dialer(fake.Serve(t, target.Register)),
		Restart:      func(*testing.T) { source.Restart() },
		Eventually:   5 * time.Second,
		PollInterval: 10 * time.Millisecond,
	})
	linkedSource, linkedTarget := linked(func(f *fake.MachineRuntime) { f.StateDelay = 100 * time.Millisecond })
	conformance.MachineRuntime(t, pausedFixture(t, linkedSource, linkedTarget, conformance.MachineFixture{
		Eventually: 5 * time.Second, PollInterval: 10 * time.Millisecond,
	}))
	expectClean(t, linkedSource, linkedTarget)
	expectClean(t, source, target)
}

// TestMachineRuntimeConformanceEjectingGuest runs the suite against fakes
// whose guests release a hot-unplugged device only a while after its
// Detach, as a real guest ejects it: Detach is UNAVAILABLE meanwhile, and
// the suite retries it until it succeeds (ERI spec §7).
func TestMachineRuntimeConformanceEjectingGuest(t *testing.T) {
	newHost := func() *fake.MachineRuntime {
		f := fake.NewMachineRuntime()
		f.EjectDelay = 200 * time.Millisecond
		return f
	}
	source, target := newHost(), newHost()
	conformance.MachineRuntime(t, conformance.MachineFixture{
		Source:               dialer(fake.Serve(t, source.Register)),
		Target:               dialer(fake.Serve(t, target.Register)),
		GuestReleasesDevices: true,
		Eventually:           5 * time.Second,
		PollInterval:         10 * time.Millisecond,
	})
	expectClean(t, source, target)
}

// TestMachineRuntimeConformanceFirmwareOnly runs the suite against fakes
// whose guests never release a hot-unplugged device, as a machine running
// its firmware alone: a running machine's Detach stays UNAVAILABLE, which
// the suite accepts for the whole bounded wait.
func TestMachineRuntimeConformanceFirmwareOnly(t *testing.T) {
	newHost := func() *fake.MachineRuntime {
		f := fake.NewMachineRuntime()
		f.NeverEject = true
		return f
	}
	source, target := newHost(), newHost()
	conformance.MachineRuntime(t, conformance.MachineFixture{
		Source:       dialer(fake.Serve(t, source.Register)),
		Target:       dialer(fake.Serve(t, target.Register)),
		Eventually:   500 * time.Millisecond,
		PollInterval: 10 * time.Millisecond,
	})
	expectClean(t, source, target)
}

func newMachineClient(t *testing.T, f *fake.MachineRuntime) machinev1alpha1.MachineRuntimeClient {
	if f == nil {
		f = fake.NewMachineRuntime()
	}
	return machinev1alpha1.NewMachineRuntimeClient(fake.Serve(t, f.Register))
}

func createMachine(id, machineID string, epoch int64, mode corev1alpha1.GrantMode, power machinev1alpha1.Power) *machinev1alpha1.CreateMachineRequest {
	return &machinev1alpha1.CreateMachineRequest{
		Ref:  &machinev1alpha1.MachineRef{Id: id, MachineId: machineID, Epoch: epoch},
		Mode: mode,
		Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 500}, Power: power},
	}
}

func mustCreate(t *testing.T, c machinev1alpha1.MachineRuntimeClient, reqs ...*machinev1alpha1.CreateMachineRequest) {
	t.Helper()
	for _, req := range reqs {
		if _, err := c.CreateMachine(t.Context(), req); err != nil {
			t.Fatalf("CreateMachine %s: %v", req.GetRef().GetId(), err)
		}
	}
}

func getMachine(t *testing.T, c machinev1alpha1.MachineRuntimeClient, id string) *machinev1alpha1.Machine {
	t.Helper()
	got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: id})
	if err != nil {
		t.Fatalf("GetMachine %s: %v", id, err)
	}
	return got.GetMachine()
}

func migrate(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, attempt, endpoint string) *machinev1alpha1.MigrationStatus {
	t.Helper()
	resp, err := c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: endpoint, AttemptId: attempt})
	if err != nil {
		t.Fatalf("Migrate to %s: %v", endpoint, err)
	}
	return resp.GetMigration()
}

func TestMachineRuntimeRejectsUnspecifiedMode(t *testing.T) {
	_, err := newMachineClient(t, nil).CreateMachine(t.Context(), createMachine("a", "m", 1, corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED, machinev1alpha1.Power_POWER_ON))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateMachine with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}

func TestMachineRuntimeCreateStates(t *testing.T) {
	c := newMachineClient(t, nil)
	for _, tc := range []struct {
		id    string
		power machinev1alpha1.Power
		want  machinev1alpha1.MachineState
	}{
		{"on", machinev1alpha1.Power_POWER_ON, machinev1alpha1.MachineState_MACHINE_STATE_RUNNING},
		{"off", machinev1alpha1.Power_POWER_OFF, machinev1alpha1.MachineState_MACHINE_STATE_STOPPED},
	} {
		resp, err := c.CreateMachine(t.Context(), createMachine(tc.id, "m-"+tc.id, 1, active, tc.power))
		if err != nil {
			t.Fatalf("%s: %v", tc.id, err)
		}
		if m := resp.GetMachine(); m.GetState() != tc.want || m.GetPower() != tc.power {
			t.Fatalf("%s: %v with power %v, want %v with %v", tc.id, m.GetState(), m.GetPower(), tc.want, tc.power)
		}
	}
	// ERI spec §7.6: POWER_UNSPECIFIED is InvalidArgument (previously it
	// meant POWER_ON).
	if _, err := c.CreateMachine(t.Context(), createMachine("unset", "m-unset", 1, active, machinev1alpha1.Power_POWER_UNSPECIFIED)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateMachine with POWER_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
	resp, err := c.CreateMachine(t.Context(), createMachine("target", "m-on", 2, target, machinev1alpha1.Power_POWER_ON))
	if err != nil {
		t.Fatal(err)
	}
	if m := resp.GetMachine(); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION || m.GetPower() != machinev1alpha1.Power_POWER_UNSPECIFIED {
		t.Fatalf("target is %v with power %v, want AWAITING_MIGRATION with no observed power", m.GetState(), m.GetPower())
	}
	// A target stays AWAITING_MIGRATION through power changes until promoted.
	up, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: resp.GetMachine().GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
	if err != nil {
		t.Fatal(err)
	}
	if got := up.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		t.Fatalf("target state after UpdatePower %v, want AWAITING_MIGRATION", got)
	}
}

func TestMachineRuntimeObservedState(t *testing.T) {
	c := newMachineClient(t, nil)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	req.Spec.Interfaces = []*machinev1alpha1.Interface{{Name: "eth1"}, {Name: "eth0"}}
	req.Spec.Volumes = []*machinev1alpha1.Volume{{Name: "root"}}
	mustCreate(t, c, req)
	if _, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: &machinev1alpha1.Volume{Name: "data"}, Order: 1}); err != nil {
		t.Fatal(err)
	}
	m := getMachine(t, c, "a")
	if len(m.GetInterfaces()) != 2 || m.GetInterfaces()[0].GetName() != "eth0" || m.GetInterfaces()[1].GetName() != "eth1" {
		t.Fatalf("observed interfaces %v, want eth0 and eth1 sorted by name", m.GetInterfaces())
	}
	if len(m.GetVolumes()) != 2 || m.GetVolumes()[0].GetName() != "data" || m.GetVolumes()[1].GetName() != "root" {
		t.Fatalf("observed volumes %v, want data and root sorted by name", m.GetVolumes())
	}
	// A repeated Create differing in mutable fields returns the current machine.
	again := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_OFF)
	resp, err := c.CreateMachine(t.Context(), again)
	if err != nil {
		t.Fatalf("CreateMachine differing in power, interfaces and volumes: %v", err)
	}
	if got := resp.GetMachine(); got.GetPower() != machinev1alpha1.Power_POWER_ON || len(got.GetInterfaces()) != 2 || len(got.GetVolumes()) != 2 {
		t.Fatalf("repeated CreateMachine returned %v, want the current machine", got)
	}
}

func TestMachineRuntimeStateDelay(t *testing.T) {
	const delay = 50 * time.Millisecond
	f := fake.NewMachineRuntime()
	f.StateDelay = delay
	c := newMachineClient(t, f)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	resp, err := c.CreateMachine(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if m := resp.GetMachine(); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_PENDING || m.GetPower() != machinev1alpha1.Power_POWER_UNSPECIFIED {
		t.Fatalf("a new machine is %v with power %v, want PENDING with no observed power", m.GetState(), m.GetPower())
	}
	time.Sleep(2 * delay)
	if m := getMachine(t, c, "a"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING || m.GetPower() != machinev1alpha1.Power_POWER_ON {
		t.Fatalf("after the delay the machine is %v with power %v, want RUNNING and POWER_ON", m.GetState(), m.GetPower())
	}

	up, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
	if err != nil {
		t.Fatal(err)
	}
	if got := up.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("right after POWER_OFF the machine is %v, want still RUNNING", got)
	}
	time.Sleep(2 * delay)
	if m := getMachine(t, c, "a"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED || m.GetPower() != machinev1alpha1.Power_POWER_OFF {
		t.Fatalf("after the delay the machine is %v with power %v, want STOPPED and POWER_OFF", m.GetState(), m.GetPower())
	}

	if got := migrate(t, c, req.GetRef(), "a1", "fake://elsewhere").GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
		t.Fatalf("a new migration is %v, want RUNNING", got)
	}
	time.Sleep(2 * delay)
	if got := getMachine(t, c, "a").GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("after the delay the migration is %v, want SUCCEEDED", got)
	}
}

// migrationPair creates src@1 ACTIVE on source and dst@2 MIGRATION_TARGET on
// target, two separate hosts, and returns dst's endpoint.
func migrationPair(t *testing.T, source, tgt machinev1alpha1.MachineRuntimeClient) (src, dst *machinev1alpha1.CreateMachineRequest, endpoint string) {
	t.Helper()
	src = createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	dst = createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, source, src)
	mustCreate(t, tgt, dst)
	prep, err := tgt.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: dst.GetRef()})
	if err != nil {
		t.Fatal(err)
	}
	return src, dst, prep.GetEndpoint()
}

func TestMigrationNeedsTheSameMachineAndSeed(t *testing.T) {
	const first, later = "seed-original", "seed-retry"
	for _, tc := range []struct {
		name, sourceData, targetData   string
		sourceHostname, targetHostname string
		otherMachine                   bool
		preload, succeeds              bool
	}{
		{name: "the target got the repeat", sourceData: first, targetData: later},
		{name: "the target got nothing", sourceData: first},
		{name: "only the target got data", targetData: first},
		{name: "the originals match", sourceData: first, targetData: first, succeeds: true},
		{name: "both are empty", succeeds: true},
		{name: "same hostname", sourceHostname: "web-1", targetHostname: "web-1", succeeds: true},
		{name: "target got the later hostname", sourceHostname: "web-1", targetHostname: "web-2"},
		{name: "target lost the hostname", sourceHostname: "web-1"},
		{name: "only the target got a hostname", targetHostname: "web-1", preload: true},
		{name: "different Machine with empty data", otherMachine: true},
		{name: "different Machine with matching data", otherMachine: true, sourceData: first, targetData: first},
		{name: "preloaded with different data", sourceData: first, preload: true},
		{name: "preloaded with matching data", sourceData: first, targetData: first, preload: true, succeeds: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcRuntime, dstRuntime := fake.NewMachineRuntime(), fake.NewMachineRuntime()
			src := createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
			dst := createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
			if tc.otherMachine {
				dst.Ref.MachineId = "other"
			}
			src.Spec.UserData, dst.Spec.UserData = []byte(tc.sourceData), []byte(tc.targetData)
			src.Spec.Hostname, dst.Spec.Hostname = tc.sourceHostname, tc.targetHostname
			if tc.preload {
				if err := srcRuntime.Preload(src); err != nil {
					t.Fatal(err)
				}
				if err := dstRuntime.Preload(dst); err != nil {
					t.Fatal(err)
				}
			}
			link := fake.NewMigrationLink()
			srcRuntime.Link(link)
			dstRuntime.Link(link)
			source, dest := newMachineClient(t, srcRuntime), newMachineClient(t, dstRuntime)
			mustCreate(t, source, src)
			mustCreate(t, dest, dst)
			src.Spec.UserData, dst.Spec.UserData = []byte(later), []byte("seed-target-retry")
			src.Spec.Hostname, dst.Spec.Hostname = "web-2", ""
			mustCreate(t, source, src)
			mustCreate(t, dest, dst)
			srcRuntime.Restart()
			dstRuntime.Restart()

			prep, err := dest.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: dst.Ref, AttemptId: "a1"})
			if err != nil {
				t.Fatal(err)
			}
			m := migrate(t, source, src.Ref, "a1", prep.GetEndpoint())
			if again := migrate(t, source, src.Ref, "a1", prep.GetEndpoint()); !proto.Equal(again, m) {
				t.Error("repeating the attempt changed its status")
			}
			if strings.Contains(m.GetMessage(), "seed-") {
				t.Error("migration message includes guest user data")
			}
			phase := machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED
			state := machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
			receive := machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PREPARING
			if tc.succeeds {
				phase = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED
				state = machinev1alpha1.MachineState_MACHINE_STATE_STOPPED
				receive = machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED
			}
			if m.GetPhase() != phase || m.GetTransferStarted() != tc.succeeds {
				t.Errorf("phase %v, transfer started %t, want %v and %t", m.GetPhase(), m.GetTransferStarted(), phase, tc.succeeds)
			}
			if got := getMachine(t, source, "src").GetState(); got != state {
				t.Errorf("source %v, want %v", got, state)
			}
			got := getMachine(t, dest, "dst").GetReceive()
			if got.GetState() != receive || got.GetAttemptId() != "a1" {
				t.Errorf("target %v for %q, want %v for a1", got.GetState(), got.GetAttemptId(), receive)
			}
		})
	}
}

func TestMachineRuntimeMigration(t *testing.T) {
	source, tgt := newMachineClient(t, nil), newMachineClient(t, nil)
	src, dst, endpoint := migrationPair(t, source, tgt)
	if endpoint != "fake://dst" {
		t.Fatalf("PrepareMigration endpoint %q, want fake://dst", endpoint)
	}
	_, err := tgt.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: dst.GetRef(), TargetEndpoint: "fake://src", AttemptId: "a0"})
	if eristatus.Reason(err) != eristatus.ReasonModeConflict {
		t.Fatalf("Migrate of a target: got %v, want MODE_CONFLICT", err)
	}
	for _, req := range []*machinev1alpha1.MigrateRequest{{Ref: src.GetRef(), AttemptId: "a1"}, {Ref: src.GetRef(), TargetEndpoint: endpoint}, {Ref: src.GetRef(), TargetEndpoint: endpoint, AttemptId: "a/1"}} {
		if _, err := source.Migrate(t.Context(), req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Migrate %v: got %v, want InvalidArgument", req, err)
		}
	}
	if got := migrate(t, source, src.GetRef(), "a1", endpoint).GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("Migrate = %v, want SUCCEEDED at once", got)
	}
	// The source has handed its Machine over: its hypervisor stopped it, as a
	// real one does once the transfer completes.
	if m := getMachine(t, source, "src"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED || m.GetPower() != machinev1alpha1.Power_POWER_OFF {
		t.Fatalf("source after SUCCEEDED is %v with observed power %v, want STOPPED and POWER_OFF", m.GetState(), m.GetPower())
	}
	// A repeated Migrate of the attempt that succeeded is a retry.
	if got := migrate(t, source, src.GetRef(), "a1", endpoint).GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("repeated Migrate after SUCCEEDED = %v, want SUCCEEDED", got)
	}
	resp, err := tgt.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
	if err != nil {
		t.Fatal(err)
	}
	if m := resp.GetMachine(); m.GetMode() != active || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("target after Promote is %v/%v, want ACTIVE/RUNNING", m.GetMode(), m.GetState())
	}
	// The source host never learns about the promotion (ERI spec §7.3): the
	// source stays as its migration left it, and nothing on its host stops
	// its manager from powering it on again, which the contract forbids.
	if m := getMachine(t, source, "src"); m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED {
		t.Fatalf("source after a Promote on another host is %v, want STOPPED", m.GetState())
	}
	if _, err := source.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_ON}); err != nil {
		t.Fatalf("UpdatePower of the source on its own host: %v", err)
	}
}

func TestMachineRuntimePromoteKeepsLocalSource(t *testing.T) {
	// ERI spec §7.8: Promote no longer terminates a source on the same
	// server. The source becomes stale through the tracker, and is retired
	// by DeleteMachine.
	c := newMachineClient(t, nil)
	src, dst, endpoint := migrationPair(t, c, c)
	migrate(t, c, src.GetRef(), "a1", endpoint)
	if _, err := c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()}); err != nil {
		t.Fatal(err)
	}
	if got := getMachine(t, c, "src").GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED {
		t.Fatalf("a local source after Promote is %v, want STOPPED by its migration (not TERMINATED)", got)
	}
	_, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
	if eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("UpdatePower of the local source after Promote: got %v, want STALE_EPOCH", err)
	}
}

func TestMachineRuntimeMigrationFailureThenRetry(t *testing.T) {
	var calls atomic.Int32
	f := fake.NewMachineRuntime()
	f.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome {
		if calls.Add(1) == 1 {
			return fake.MigrationFails
		}
		return fake.MigrationSucceeds
	}
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, dst, endpoint := migrationPair(t, source, tgt)

	st := migrate(t, source, src.GetRef(), "a1", endpoint)
	if st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED || st.GetMessage() == "" {
		t.Fatalf("an injected failure gives %v (%q), want FAILED with a message", st.GetPhase(), st.GetMessage())
	}
	if got := getMachine(t, source, "src").GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("the source after a failed migration is %v, want RUNNING", got)
	}
	// FAILED is terminal: a Migrate of a new attempt starts a new migration
	// (ERI spec §7.6).
	if got := migrate(t, source, src.GetRef(), "a2", endpoint).GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("Migrate after FAILED = %v, want SUCCEEDED", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("the migration hook ran %d times, want 2", calls.Load())
	}
	if _, err := tgt.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()}); err != nil {
		t.Fatal(err)
	}
}

func TestMachineRuntimeCancelMigration(t *testing.T) {
	f := fake.NewMachineRuntime()
	f.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes }
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, _, endpoint := migrationPair(t, source, tgt)
	cancel := func(attempt string) *machinev1alpha1.MigrationStatus {
		t.Helper()
		resp, err := source.CancelMigration(t.Context(), &machinev1alpha1.CancelMigrationRequest{Ref: src.GetRef(), AttemptId: attempt, TargetEndpoint: endpoint})
		if err != nil {
			t.Fatalf("CancelMigration: %v", err)
		}
		return resp.GetMigration()
	}

	// An attempt the fake has no record of gets a tombstone: its Migrate is
	// refused, and GetMachine reports no migration.
	if got := cancel("a0").GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
		t.Fatalf("CancelMigration of an unknown attempt reports %v, want CANCELLED", got)
	}
	if _, err := source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: endpoint, AttemptId: "a0"}); eristatus.Reason(err) != eristatus.ReasonCancelled || status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Migrate of a cancelled attempt: got %v, want FAILED_PRECONDITION CANCELLED", err)
	}
	if got := getMachine(t, source, "src").GetMigration(); got != nil {
		t.Fatalf("GetMachine after a tombstone reports migration %v, want none", got)
	}
	if got := migrate(t, source, src.GetRef(), "a1", endpoint).GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
		t.Fatalf("a never-finishing migration is %v, want RUNNING", got)
	}
	_, err := source.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: "fake://elsewhere", AttemptId: "a2"})
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Migrate of a second attempt while one runs: got %v, want CONFLICT", err)
	}
	for range 2 {
		if got := cancel("a1").GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
			t.Fatalf("CancelMigration gives %v, want CANCELLED", got)
		}
	}
	m := getMachine(t, source, "src")
	if m.GetMigration().GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("after CancelMigration the source is %v with migration %v, want RUNNING and CANCELLED", m.GetState(), m.GetMigration().GetPhase())
	}
	// CANCELLED is terminal: a Migrate of a new attempt, even to another
	// endpoint, starts a new migration (ERI spec §7.6).
	st := migrate(t, source, src.GetRef(), "a2", "fake://elsewhere")
	if st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING || st.GetTargetEndpoint() != "fake://elsewhere" {
		t.Fatalf("Migrate after CANCELLED = %v to %q, want RUNNING to fake://elsewhere", st.GetPhase(), st.GetTargetEndpoint())
	}
}

func TestMachineRuntimePromoteAfterSourceDeleted(t *testing.T) {
	c := newMachineClient(t, nil)
	src := createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	dst := createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, src, dst)
	if _, err := c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: src.GetRef()}); err != nil {
		t.Fatal(err)
	}
	if got := getMachine(t, c, "dst").GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		t.Fatalf("target after its source is deleted is %v, want AWAITING_MIGRATION", got)
	}
	resp, err := c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
	if err != nil {
		t.Fatalf("Promote after the source is deleted: %v", err)
	}
	if m := resp.GetMachine(); m.GetMode() != active || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("promoted target is %v/%v, want ACTIVE/RUNNING", m.GetMode(), m.GetState())
	}
	_, err = c.CreateMachine(t.Context(), src)
	if eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
		t.Fatalf("re-creating the deleted source: got %v, want STALE_EPOCH", err)
	}
	// Promote is a no-op after the promoted machine is deleted (ERI spec §7.4).
	if _, err := c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: dst.GetRef()}); err != nil {
		t.Fatal(err)
	}
	resp, err = c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
	if err != nil || resp.GetMachine() != nil {
		t.Fatalf("Promote after DeleteMachine = %v, %v; want an empty response", resp, err)
	}
	_, err = c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: &machinev1alpha1.MachineRef{Id: "never", MachineId: "m", Epoch: 2}})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Promote of an unknown machine: got %v, want NotFound", err)
	}
}

func TestMachineRuntimeHotplugConflict(t *testing.T) {
	c := newMachineClient(t, nil)
	req := createMachine("a", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	mustCreate(t, c, req)
	attach := func(model string) error {
		_, err := c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: req.GetRef(), Interface: &machinev1alpha1.Interface{Name: "eth0", Model: model}})
		return err
	}
	if err := attach("virtio"); err != nil {
		t.Fatal(err)
	}
	if err := attach("e1000"); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("re-attaching eth0 differently: got %v, want CONFLICT", err)
	}
	_, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: &machinev1alpha1.Volume{Name: "root", Bus: "virtio"}, Order: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: &machinev1alpha1.Volume{Name: "root", Bus: "scsi"}, Order: 2})
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("re-attaching root differently: got %v, want CONFLICT", err)
	}
}

// TestMachineRuntimeKeepsTerminalMigration pins ERI spec §7.6: a machine
// keeps its latest attempt's terminal migration phase, whatever else is
// called on it (a tombstone of another attempt included), until the next
// Migrate replaces it or DeleteMachine removes the machine.
func TestMachineRuntimeKeepsTerminalMigration(t *testing.T) {
	outcomes := []fake.MigrationOutcome{fake.MigrationFails, fake.MigrationNeverFinishes, fake.MigrationSucceeds}
	f := fake.NewMachineRuntime()
	f.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome {
		o := outcomes[0]
		outcomes = outcomes[1:]
		return o
	}
	source, tgt := newMachineClient(t, f), newMachineClient(t, nil)
	src, _, endpoint := migrationPair(t, source, tgt)
	cancel := func(attempt string) {
		t.Helper()
		if _, err := source.CancelMigration(t.Context(), &machinev1alpha1.CancelMigrationRequest{Ref: src.GetRef(), AttemptId: attempt, TargetEndpoint: endpoint}); err != nil {
			t.Fatal(err)
		}
	}
	kept := func(attempt string, want machinev1alpha1.MigrationPhase) {
		t.Helper()
		cancel(attempt)
		if _, err := source.CancelMigration(t.Context(), &machinev1alpha1.CancelMigrationRequest{Ref: src.GetRef(), AttemptId: "other", TargetEndpoint: endpoint}); err != nil {
			t.Fatal(err)
		}
		mustCreate(t, source, src)
		if want != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
			if _, err := source.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_ON}); err != nil {
				t.Fatal(err)
			}
		}
		if got := getMachine(t, source, "src").GetMigration(); got.GetPhase() != want || got.GetTargetEndpoint() != endpoint {
			t.Fatalf("the source's migration is %v to %q, want %v to %q kept", got.GetPhase(), got.GetTargetEndpoint(), want, endpoint)
		}
	}

	migrate(t, source, src.GetRef(), "a1", endpoint)
	kept("a1", machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED)
	migrate(t, source, src.GetRef(), "a2", endpoint)
	cancel("a2")
	kept("a2", machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED)
	migrate(t, source, src.GetRef(), "a3", endpoint)
	kept("a3", machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED)

	if _, err := source.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: src.GetRef()}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "src"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetMachine after DeleteMachine: got %v, want NotFound", err)
	}
}

// TestMachineRuntimeEject pins the fake's guest model: a running machine's
// guest releases a hot-unplugged device EjectDelay after the first Detach,
// and Detach is UNAVAILABLE until then; with NeverEject it never does. A
// stopped machine has no guest to wait for.
func TestMachineRuntimeEject(t *testing.T) {
	const delay = 100 * time.Millisecond
	detach := func(c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef) (iface, vol error) {
		_, iface = c.DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: "eth1"})
		_, vol = c.DetachVolume(t.Context(), &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: "data", Order: 1})
		return iface, vol
	}
	plug := func(t *testing.T, f *fake.MachineRuntime, power machinev1alpha1.Power) (machinev1alpha1.MachineRuntimeClient, *machinev1alpha1.MachineRef) {
		t.Helper()
		c := newMachineClient(t, f)
		req := createMachine("a", "m", 1, active, power)
		req.Spec.Interfaces = []*machinev1alpha1.Interface{{Name: "eth1"}}
		req.Spec.Volumes = []*machinev1alpha1.Volume{{Name: "data"}}
		mustCreate(t, c, req)
		return c, req.GetRef()
	}

	t.Run("a guest that ejects", func(t *testing.T) {
		f := fake.NewMachineRuntime()
		f.EjectDelay = delay
		c, ref := plug(t, f, machinev1alpha1.Power_POWER_ON)
		if iface, vol := detach(c, ref); status.Code(iface) != codes.Unavailable || status.Code(vol) != codes.Unavailable {
			t.Fatalf("Detach before the eject: %v, %v; want UNAVAILABLE", iface, vol)
		}
		if m := getMachine(t, c, "a"); len(m.GetInterfaces()) != 1 || len(m.GetVolumes()) != 1 {
			t.Fatalf("before the eject GetMachine shows %v and %v, want the devices still there", m.GetInterfaces(), m.GetVolumes())
		}
		_, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: &machinev1alpha1.Volume{Name: "data"}, Order: 1})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("AttachVolume of a volume being removed: %v, want UNAVAILABLE", err)
		}
		time.Sleep(2 * delay)
		if iface, vol := detach(c, ref); iface != nil || vol != nil {
			t.Fatalf("Detach after the eject: %v, %v; want OK", iface, vol)
		}
		if m := getMachine(t, c, "a"); len(m.GetInterfaces()) != 0 || len(m.GetVolumes()) != 0 {
			t.Fatalf("after the eject GetMachine shows %v and %v, want none", m.GetInterfaces(), m.GetVolumes())
		}
	})
	t.Run("a guest that never ejects", func(t *testing.T) {
		f := fake.NewMachineRuntime()
		f.NeverEject = true
		c, ref := plug(t, f, machinev1alpha1.Power_POWER_ON)
		for range 2 {
			if iface, vol := detach(c, ref); status.Code(iface) != codes.Unavailable || status.Code(vol) != codes.Unavailable {
				t.Fatalf("Detach: %v, %v; want UNAVAILABLE", iface, vol)
			}
			time.Sleep(delay)
		}
		// A superseded machine's Attach of a device being removed is
		// STALE_EPOCH, not UNAVAILABLE.
		mustCreate(t, c, createMachine("b", "m", 2, active, machinev1alpha1.Power_POWER_ON))
		_, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: &machinev1alpha1.Volume{Name: "data"}, Order: 1})
		if eristatus.Reason(err) != eristatus.ReasonStaleEpoch {
			t.Fatalf("AttachVolume of the superseded machine: %v; want STALE_EPOCH", err)
		}
	})
	t.Run("a stopped machine", func(t *testing.T) {
		f := fake.NewMachineRuntime()
		f.NeverEject = true
		c, ref := plug(t, f, machinev1alpha1.Power_POWER_OFF)
		if iface, vol := detach(c, ref); iface != nil || vol != nil {
			t.Fatalf("Detach of a stopped machine's devices: %v, %v; want OK", iface, vol)
		}
	})
}
