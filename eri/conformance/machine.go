// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// MachineFixture is how the MachineRuntime suite reaches a provider.
type MachineFixture struct {
	// Source connects to the MachineRuntime server on one host. It runs the
	// suite's single-host rows and is the source of every migration.
	// Required.
	Source Dialer
	// Target connects to the MachineRuntime server on a second host: the
	// target of every migration, so that migration is tested across two
	// servers (ERI spec §7.3, §7.7). It must not be the same host as Source;
	// the suite fails at once if Source and Target return the same
	// connection. Required.
	Target Dialer
	// NewSpec returns a spec for a new machine that both hosts can run:
	// resources, user data and power POWER_ON (POWER_UNSPECIFIED is taken as
	// POWER_ON), usually without interfaces or volumes. It is called once
	// per machine. Use distinctive synthetic data only. The user data rows
	// supply their own bytes with power off. The suite supplies a hostname
	// when both hosts advertise it and leaves it out otherwise, except in
	// the rows that check each host separately. Default: 1000 CPU millis,
	// 256 MiB and no devices. A device in the spec with a nonempty
	// attachment ID also checks that a boot and a live move never report
	// GUEST_ACTIVATION_NOT_OBSERVED for it.
	NewSpec func(t *testing.T) *machinev1alpha1.MachineSpec
	// ConsoleSpec returns a spec as NewSpec does, of a machine whose guest sends
	// back each byte that it gets on its serial console, as it is, within
	// Eventually of its start. It is called once per machine. Optional: without
	// it, the console rows that need an answer are skipped, and the others take
	// NewSpec's machines.
	ConsoleSpec func(t *testing.T) *machinev1alpha1.MachineSpec
	// NewInterface returns an interface named name whose device Source can
	// hot-plug. It is called once per attached interface. Default: a virtio
	// interface on a tap device.
	NewInterface func(t *testing.T, name string) *machinev1alpha1.Interface
	// NewVolume returns a volume named name whose device Source can
	// hot-plug. It is called once per attached volume. A runtime that opens
	// the device needs it. Default: a virtio disk on a block path that does
	// not exist.
	NewVolume func(t *testing.T, name string) *machinev1alpha1.Volume
	// GuestReleasesDevices says whether the guests of NewSpec's machines
	// release a hot-unplugged device (they answer the hypervisor's eject
	// request). A Detach of a running machine's device may be UNAVAILABLE
	// until its guest released the device (ERI spec §7), so the suite
	// retries it for at most Eventually. True: it must then succeed. False
	// (e.g. machines that run their firmware alone and never eject): it may
	// also stay UNAVAILABLE for the whole wait. Any other error fails the
	// row either way, and a Detach of a machine that is not running must
	// succeed. Default: false.
	GuestReleasesDevices bool
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
	// Eventually bounds how long a host may take to reach an observed state,
	// e.g. RUNNING after CreateMachine or STOPPED after UpdatePower.
	// Default: DefaultEventually.
	Eventually time.Duration
	// PollInterval is how often eventual assertions and the migration poll
	// call GetMachine. Default: DefaultPollInterval.
	PollInterval time.Duration
	// MigrationTimeout bounds how long a migration may take to reach a
	// terminal phase. Default: DefaultMigrationTimeout.
	MigrationTimeout time.Duration
	// Restart, when set, restarts Source's MachineRuntime as an agent restart
	// would (its machines keep running), and returns once it serves again.
	// Migration attempts' tombstones and terminal states must survive it
	// (MachineRuntime.CancelMigration). Optional: without it, the row that
	// checks that is skipped.
	Restart func(t *testing.T)
	// HoldCreate, when set, keeps the next CreateMachine of a machine id at Source
	// before it takes effect. arrived is closed once it is kept, and release lets it
	// go on. Optional: without it, the row on it is skipped.
	HoldCreate func(t *testing.T, id string) (arrived <-chan struct{}, release func())
	// HoldRequest, when set, leaves a request of the guest of Source's
	// machine id to a volume without an answer (hold), or lets it be
	// answered: its backend stops answering, and answers again. NewSpec's
	// machines then need a writable volume. Optional: without it, the row
	// that checks that such a migration fails is skipped.
	HoldRequest func(t *testing.T, id string, hold bool)
	// LoseExecution, when set, ends the VMM of Target's machine id, as one
	// that dies does: its execution state is lost. Optional: without it, the
	// rows that check EXECUTION_STATE_LOST are skipped.
	LoseExecution func(t *testing.T, id string)

	// The paused-receive rows run when Target advertises
	// eri.ectobase.dev/migration-paused-receive. These optional hooks reach
	// into Target's host; a row that needs a hook the fixture lacks is
	// skipped.
	//
	// RestartTarget restarts Target's MachineRuntime as an agent restart
	// would (its VMMs keep running), and returns once it serves again.
	RestartTarget func(t *testing.T)
	// Executes reports whether the guest of Target's machine id executes
	// instructions (from the VMM's own state, not the ERI's).
	Executes func(t *testing.T, id string) bool
	// Resumes reports how often Target's provider resumed the guest of
	// machine id.
	Resumes func(t *testing.T, id string) int
	// CrashPromote makes Target's next Promote of machine id end as a
	// provider crash: once it persisted PROMOTING, before (afterResume
	// false) or after (true) it resumed the guest, before it persisted
	// PROMOTED.
	CrashPromote func(t *testing.T, id string, afterResume bool)
	// HangVMM makes the VMM of Target's machine id stop answering (hang
	// true), or answer again.
	HangVMM func(t *testing.T, id string, hang bool)

	// The hooks of the rows on volumes. A row that needs one the fixture lacks is
	// skipped.
	//
	// Disks are the serial numbers of the disks that the hypervisor of Source's
	// machine id has, by the name of the volume: by the hypervisor's own word, not
	// by the runtime's record. Disks that are no volume of the machine, such as one
	// for its configuration, are left out.
	Disks func(t *testing.T, id string) map[string]string
	// PlugUnrecorded gives the hypervisor of Source's machine id, which runs, the
	// volume v without the runtime's record of it, as an AttachVolume does whose
	// runtime dies in the middle. It needs Disks.
	PlugUnrecorded func(t *testing.T, id string, v *machinev1alpha1.Volume)
	// VolumeSlots is how many volumes one of NewSpec's machines can have beside
	// those of its spec. 0: the runtime has no limit that the suite can reach.
	VolumeSlots int
}

// An answer can quote a value from the test seed without quoting the whole seed.
const userDataMarker = "eri-conformance-secret"

type guestSeed struct {
	userData []byte
	hostname string
}

// machineSuite is the state of one MachineRuntime run.
type machineSuite struct {
	f  MachineFixture
	tm timing

	mu            sync.Mutex
	specs         map[string]*machinev1alpha1.MachineSpec
	seedByMachine map[string]guestSeed
	// sentSecretsByTest holds the values sent by each row, shared across hosts and
	// connections so that a later call cannot echo a previous request.
	sentSecretsByTest map[*testing.T][]string
	// targets are the prepared migrations, by endpoint (see migrate).
	targets map[string]*machineMigration
	// pausedReceive: Target advertises
	// eri.ectobase.dev/migration-paused-receive.
	pausedReceive bool
	// Both hosts must support a name before a guest with one can move.
	bothSupportHostname bool
	// order is the last number of an AttachVolume or a DetachVolume.
	order atomic.Uint64
}

// nextOrder is the number of the next AttachVolume or DetachVolume.
func (s *machineSuite) nextOrder() uint64 { return s.order.Add(1) }

// MachineRuntime checks a MachineRuntime endpoint against ERI spec §3, as
// revised by §7. It is node tier: CreateMachine acquires, DeleteMachine cleans
// up, Promote finalizes a migration on the target host, and there are no
// fence verbs.
func MachineRuntime(t *testing.T, f MachineFixture) {
	required(t, "MachineFixture", "Source", f.Source == nil)
	required(t, "MachineFixture", "Target", f.Target == nil)
	if sameConn(f.Source(t), f.Target(t)) {
		t.Fatal("conformance.MachineFixture: Source and Target return the same connection; they must dial two different hosts")
	}
	s := &machineSuite{
		f:                 f,
		tm:                newTiming(f.CallTimeout, f.Eventually, f.PollInterval, f.MigrationTimeout),
		specs:             map[string]*machinev1alpha1.MachineSpec{},
		seedByMachine:     map[string]guestSeed{},
		sentSecretsByTest: map[*testing.T][]string{},
		targets:           map[string]*machineMigration{},
	}
	sd := machinev1alpha1.File_ectobase_eri_machine_v1alpha1_machine_proto.Services().ByName("MachineRuntime")
	identityRows(t, f.Source, s.tm, string(sd.FullName()))
	info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Target, s.tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo of Target")
	s.pausedReceive = info.GetCapabilities()[capability.MigrationPausedReceive] == "true"
	sourceInfo, err := identityv1alpha1.NewIdentityClient(connect(t, f.Source, s.tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo of Source")
	sourceSupportsHostname := sourceInfo.GetCapabilities()[capability.GuestHostname] == "true"
	targetSupportsHostname := info.GetCapabilities()[capability.GuestHostname] == "true"
	s.bothSupportHostname = sourceSupportsHostname && targetSupportsHostname
	if sourceSupportsHostname {
		t.Run("CreateMachine checks the hostname on Source", func(t *testing.T) {
			s.hostnameRow(t, s.source(t), active)
		})
	}
	if targetSupportsHostname {
		t.Run("CreateMachine checks the hostname on Target", func(t *testing.T) {
			s.hostnameRow(t, s.target(t), target)
		})
	}
	s.deletedRows(t)
	s.safeRetryRows(t, sourceInfo.GetCapabilities())
	s.volumeRows(t, sourceInfo.GetCapabilities())

	t.Run("CreateMachine is idempotent", func(t *testing.T) {
		c := s.source(t)
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		first, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		s.checkIdentity(t, first.GetMachine(), req, "CreateMachine")
		// The response carries the machine's current, observed state, which
		// may have progressed: only its identity must repeat.
		second, err := s.create(t, c, req)
		expectOK(t, err, "repeated CreateMachine")
		s.checkIdentity(t, second.GetMachine(), req, "repeated CreateMachine")
		s.eventuallyMachine(t, c, req, "an ACTIVE machine powered on", running)
	})

	t.Run("CreateMachine with the same id and different resources is CONFLICT", func(t *testing.T) {
		c := s.source(t)
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		changed := proto.CloneOf(req)
		changed.Spec.Resources.MemoryBytes = 2*req.GetSpec().GetResources().GetMemoryBytes() + 1
		_, err = s.create(t, c, changed)
		expectReason(t, err, eristatus.ReasonConflict, "CreateMachine with other resources")
	})

	const cloudConfig = "#cloud-config\n# " + userDataMarker + "\n"
	const ignition = "{\"ignition\":{\"version\":\"3.4.0\"}}\n"
	for _, tc := range []struct{ format, data, other string }{
		{"cloud-init", cloudConfig, ignition},
		{"Ignition", ignition, cloudConfig},
		{"empty", "", cloudConfig},
	} {
		t.Run("CreateMachine with "+tc.format+" user data ignores changes on a repeat", func(t *testing.T) {
			c := s.source(t)
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			// Exercise the runtime without booting a guest with the test data.
			req.Spec.Power = machinev1alpha1.Power_POWER_OFF
			req.Spec.UserData = []byte(tc.data)
			first, err := s.create(t, c, req)
			expectOK(t, err, "CreateMachine")
			s.checkIdentity(t, first.GetMachine(), req, "CreateMachine")
			for _, data := range []string{tc.data, tc.other, ""} {
				again := proto.CloneOf(req)
				again.Spec.UserData = []byte(data)
				repeated, err := s.create(t, c, again)
				expectOK(t, err, "repeated CreateMachine")
				s.checkIdentity(t, repeated.GetMachine(), req, "repeated CreateMachine")
			}

			// A later observation must not echo the bytes either, even
			// when NewSpec gives the other rows no user data to check.
			got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: req.GetRef().GetId()})
			expectOK(t, err, "GetMachine with user data")
			s.checkIdentity(t, got.GetMachine(), req, "GetMachine")
			list, err := c.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
			expectOK(t, err, "ListMachines with user data")
			if !slices.ContainsFunc(list.GetMachines(), func(m *machinev1alpha1.Machine) bool {
				return proto.Equal(m.GetRef(), req.GetRef())
			}) {
				t.Fatal("ListMachines did not return the machine with user data")
			}
		})
	}

	t.Run("a repeated CreateMachine differing only in power, interfaces or volumes returns the current machine", func(t *testing.T) {
		// ERI spec §7.6: those fields change only through UpdatePower and
		// hot-plug, so a repeated Create neither conflicts nor applies them.
		c := s.source(t)
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		changed := proto.CloneOf(req)
		changed.Spec.Power = machinev1alpha1.Power_POWER_OFF
		changed.Spec.Interfaces = append(changed.Spec.Interfaces, s.newInterface(t, "eth9"))
		changed.Spec.Volumes = append(changed.Spec.Volumes, s.newVolume(t, "extra"))
		resp, err := s.create(t, c, changed)
		expectOK(t, err, "CreateMachine differing only in power, interfaces and volumes")
		s.checkIdentity(t, resp.GetMachine(), req, "the repeated CreateMachine")
		s.eventuallyMachine(t, c, req, "the machine as first created", func(m *machinev1alpha1.Machine) error {
			if err := running(m); err != nil {
				return err
			}
			if slices.Contains(interfaceNames(m), "eth9") || slices.Contains(volumeNames(m), "extra") {
				return fmt.Errorf("the repeated CreateMachine attached devices: interfaces %v, volumes %v", interfaceNames(m), volumeNames(m))
			}
			return nil
		})
	})

	t.Run("CreateMachine accepts one MiB of user data and checks the size only on creation", func(t *testing.T) {
		c, mid := s.source(t), unique("machine")
		const limit = 1 << 20
		large := bytes.Repeat([]byte("x"), limit+1)
		copy(large, "#cloud-config\n# "+userDataMarker+" ")
		bad := s.createReq(t, unique("m"), mid, 2, active)
		bad.Spec.Power = machinev1alpha1.Power_POWER_OFF
		bad.Spec.UserData = large
		_, err := s.create(t, c, bad)
		expectCode(t, err, codes.InvalidArgument, "CreateMachine above one MiB")
		_, err = c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: bad.GetRef().GetId()})
		expectCode(t, err, codes.NotFound, "GetMachine after refused user data")

		// If the refused request took epoch 2, epoch 1 is stale.
		req := s.createReq(t, unique("m"), mid, 1, active)
		req.Spec.Power = machinev1alpha1.Power_POWER_OFF
		req.Spec.UserData = large[:limit]
		created, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine at one MiB")
		s.checkIdentity(t, created.GetMachine(), req, "CreateMachine")
		req.Spec.UserData = large
		again, err := c.CreateMachine(t.Context(), req)
		expectOK(t, err, "repeated CreateMachine above one MiB")
		s.checkIdentity(t, again.GetMachine(), req, "repeated CreateMachine")

		// The repeat still has to match the machine's resources.
		req.Spec.Resources.MemoryBytes = 2*req.GetSpec().GetResources().GetMemoryBytes() + 1
		_, err = c.CreateMachine(t.Context(), req)
		expectReason(t, err, eristatus.ReasonConflict, "CreateMachine above one MiB with other resources")
	})

	t.Run("POWER_UNSPECIFIED is InvalidArgument", func(t *testing.T) {
		// ERI spec §7.6. This is the validation contract of a required enum,
		// so it is asserted although it carries no ERI reason.
		c := s.source(t)
		unset := s.createReq(t, unique("m"), unique("machine"), 1, active)
		unset.Spec.Power = machinev1alpha1.Power_POWER_UNSPECIFIED
		_, err := s.create(t, c, unset)
		expectCode(t, err, codes.InvalidArgument, "CreateMachine with POWER_UNSPECIFIED")
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err = s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef()})
		expectCode(t, err, codes.InvalidArgument, "UpdatePower to POWER_UNSPECIFIED")
	})

	grantRows(t, grants[string]{
		tier:        nodeTier,
		acquireVerb: "CreateMachine",
		releaseVerb: "DeleteMachine",
		newSubject:  func(*testing.T) string { return unique("machine") },
		acquire: func(t *testing.T, mid, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			_, err := s.create(t, s.source(t), s.createReq(t, id, mid, epoch, mode))
			return err
		},
		release: func(t *testing.T, mid, id string, epoch int64) error {
			_, err := s.source(t).DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: machineRef(id, mid, epoch)})
			return err
		},
	})

	t.Run("a superseded machine's UpdatePower is STALE_EPOCH", func(t *testing.T) {
		c, mid := s.source(t), unique("machine")
		old := s.createReq(t, unique("m"), mid, 1, active)
		_, err := s.create(t, c, old)
		expectOK(t, err, "CreateMachine at epoch 1")
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: old.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower before supersede")
		_, err = s.create(t, c, s.createReq(t, unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: old.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectReason(t, err, eristatus.ReasonStaleEpoch, "UpdatePower of the superseded machine")
	})

	t.Run("a superseded machine's hot-plug is STALE_EPOCH", func(t *testing.T) {
		c, mid := s.source(t), unique("machine")
		old := s.createReq(t, unique("m"), mid, 1, active)
		_, err := s.create(t, c, old)
		expectOK(t, err, "CreateMachine at epoch 1")
		s.eventuallyMachine(t, c, old, "the machine at epoch 1", running)
		iface, vol := s.newInterface(t, "eth1"), s.newVolume(t, "data")
		for range 2 {
			_, err = c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: old.GetRef(), Interface: iface})
			expectOK(t, err, "AttachInterface (idempotent)")
			_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: old.GetRef(), Volume: vol, Order: s.nextOrder()})
			expectOK(t, err, "AttachVolume (idempotent)")
		}
		// The guest runs: each Detach completes once it released the
		// device, or, with a guest that never does, may stay UNAVAILABLE.
		ifaceDone, volDone := s.detachEventually(t, c, old.GetRef(), iface.GetName(), vol.GetName(), true)
		// A repeated Detach is idempotent: OK for a device that is gone; for
		// one the guest has not released, the retryable UNAVAILABLE, or OK
		// if the guest released it meanwhile.
		repeated := func(done bool, err error, what string) {
			t.Helper()
			if done || err == nil {
				expectOK(t, err, what)
			} else if status.Code(err) != codes.Unavailable || eristatus.Reason(err) != "" {
				t.Fatalf("%s of a device being removed: expected OK or UNAVAILABLE with no ERI reason, got %v", what, err)
			}
		}
		_, err = c.DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: old.GetRef(), Name: iface.GetName()})
		repeated(ifaceDone, err, "repeated DetachInterface")
		_, err = c.DetachVolume(t.Context(), &machinev1alpha1.DetachVolumeRequest{Ref: old.GetRef(), Name: vol.GetName(), Order: s.nextOrder()})
		repeated(volDone, err, "repeated DetachVolume")
		s.eventuallyMachine(t, c, old, "the machine after its devices' completed Detach", func(m *machinev1alpha1.Machine) error {
			if (ifaceDone && slices.Contains(interfaceNames(m), iface.GetName())) || (volDone && slices.Contains(volumeNames(m), vol.GetName())) {
				return fmt.Errorf("observed interfaces %v and volumes %v after DetachInterface %s and DetachVolume %s succeeded", interfaceNames(m), volumeNames(m), iface.GetName(), vol.GetName())
			}
			return nil
		})

		_, err = s.create(t, c, s.createReq(t, unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		// Strict, with no retry: a device still being removed must not turn
		// STALE_EPOCH into UNAVAILABLE.
		_, err = c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: old.GetRef(), Interface: iface})
		expectReason(t, err, eristatus.ReasonStaleEpoch, "AttachInterface of the superseded machine")
		_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: old.GetRef(), Volume: vol, Order: s.nextOrder()})
		expectReason(t, err, eristatus.ReasonStaleEpoch, "AttachVolume of the superseded machine")
	})

	t.Run("GetMachine reports the observed power, interfaces and volumes", func(t *testing.T) {
		// ERI spec §7.6: a restarted computelet diffs the observed state.
		c := s.source(t)
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		s.eventuallyMachine(t, c, req, "the created machine", running)

		// A runtime that can observe activation needs an ID for each device.
		iface, vol := proto.CloneOf(s.newInterface(t, "eth1")), proto.CloneOf(s.newVolume(t, "data"))
		if iface.GetAttachmentId() == "" {
			iface.AttachmentId = unique("card")
		}
		if vol.GetAttachmentId() == "" {
			vol.AttachmentId = unique("disk")
		}
		// The add cannot have succeeded before we sent it. Check replies
		// during the grace period without waiting for it to pass.
		cardAt := time.Now()
		_, err = c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: req.GetRef(), Interface: iface})
		expectOK(t, err, "AttachInterface")
		diskAt := time.Now()
		_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: vol, Order: s.nextOrder()})
		expectOK(t, err, "AttachVolume")
		checkGrace := func(m *machinev1alpha1.Machine) {
			t.Helper()
			const missing = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED
			if m.GetInterfaceActivation()[iface.GetAttachmentId()] == missing && time.Since(cardAt) < 30*time.Second {
				t.Error("interface activation reported as not observed within 30 seconds of AttachInterface")
			}
			if m.GetVolumeActivation()[vol.GetAttachmentId()] == missing && time.Since(diskAt) < 30*time.Second {
				t.Error("volume activation reported as not observed within 30 seconds of AttachVolume")
			}
		}
		s.eventuallyMachine(t, c, req, "the hot-plugged devices", func(m *machinev1alpha1.Machine) error {
			checkGrace(m)
			if !slices.Contains(interfaceNames(m), iface.GetName()) || !slices.Contains(volumeNames(m), vol.GetName()) {
				return fmt.Errorf("observed interfaces %v and volumes %v, want %s and %s", interfaceNames(m), volumeNames(m), iface.GetName(), vol.GetName())
			}
			return nil
		})
		list, err := c.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
		expectOK(t, err, "ListMachines with hot-plugged devices")
		for _, m := range list.GetMachines() {
			if m.GetRef().GetId() == req.GetRef().GetId() {
				checkGrace(m)
			}
		}

		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: req.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower POWER_OFF")
		s.eventuallyMachine(t, c, req, "the powered-off machine", stopped)

		// The machine is stopped: no guest holds the devices, so each Detach
		// must complete (after retries while UNAVAILABLE).
		s.detachEventually(t, c, req.GetRef(), iface.GetName(), vol.GetName(), false)
		s.eventuallyMachine(t, c, req, "the unplugged devices", func(m *machinev1alpha1.Machine) error {
			if slices.Contains(interfaceNames(m), iface.GetName()) || slices.Contains(volumeNames(m), vol.GetName()) {
				return fmt.Errorf("observed interfaces %v and volumes %v still include %s or %s", interfaceNames(m), volumeNames(m), iface.GetName(), vol.GetName())
			}
			return nil
		})
	})

	t.Run("dual-hold: the active machine stays usable while a local target exists", func(t *testing.T) {
		c, mid := s.source(t), unique("machine")
		src := s.createReq(t, unique("m"), mid, 1, active)
		_, err := s.create(t, c, src)
		expectOK(t, err, "CreateMachine active")
		dst := s.createReq(t, unique("m"), mid, 2, target)
		_, err = s.create(t, c, dst)
		expectOK(t, err, "CreateMachine target")
		s.eventuallyMachine(t, c, dst, "a MIGRATION_TARGET machine", awaitingMigration)
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower of the active machine while a target exists")
		s.eventuallyMachine(t, c, src, "the active machine after POWER_OFF", stopped)
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectOK(t, err, "UpdatePower back on")
		s.eventuallyMachine(t, c, src, "the active machine after POWER_ON", running)
	})

	t.Run("PrepareMigration of an ACTIVE machine is MODE_CONFLICT", func(t *testing.T) {
		c := s.source(t)
		src := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err := s.create(t, c, src)
		expectOK(t, err, "CreateMachine active")
		_, err = c.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: src.GetRef()})
		expectReason(t, err, eristatus.ReasonModeConflict, "PrepareMigration of an ACTIVE machine")
	})

	t.Run("Migrate of a MIGRATION_TARGET machine is MODE_CONFLICT", func(t *testing.T) {
		c := s.target(t)
		dst := s.createReq(t, unique("m"), unique("machine"), 2, target)
		_, err := s.create(t, c, dst)
		expectOK(t, err, "CreateMachine target")
		_, err = c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: dst.GetRef(), TargetEndpoint: "conformance://nowhere", AttemptId: unique("attempt")})
		expectReason(t, err, eristatus.ReasonModeConflict, "Migrate of a MIGRATION_TARGET machine")
	})

	t.Run("cross-host migration: prepare on the target, migrate from the source, promote on the target", func(t *testing.T) {
		// ERI spec §7.3: the target is admitted with no local holder, Promote
		// is the target host's local finalization, and the source host never
		// learns about it: the computelet retires the source with DeleteMachine.
		m := s.migrated(t)
		_, err := m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "repeated Promote (no-op)")
		_, err = m.target.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: m.dst.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectOK(t, err, "UpdatePower of the promoted machine")
		for range 2 {
			_, err = m.source.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: m.src.GetRef()})
			expectOK(t, err, "DeleteMachine of the migrated source")
		}
		_, err = s.create(t, m.source, m.src)
		expectReason(t, err, eristatus.ReasonConflict, "re-CreateMachine of the deleted source (ERI spec §7.5 tombstone)")
	})

	t.Run("a promoted machine is re-created in either mode", func(t *testing.T) {
		// ERI spec §7.4.
		m := s.migrated(t)
		for _, mode := range []corev1alpha1.GrantMode{target, active} {
			req := proto.CloneOf(m.dst)
			req.Mode = mode
			// A repeat on the new host uses the original guest's data.
			req.Spec.UserData = slices.Clone(m.src.GetSpec().GetUserData())
			_, err := s.create(t, m.target, req)
			expectOK(t, err, "re-CreateMachine of the promoted machine as "+mode.String())
		}
	})

	t.Run("Promote is a no-op after a new target is created", func(t *testing.T) {
		// ERI spec §7.4.
		m := s.migrated(t)
		_, err := s.create(t, m.target, s.createReq(t, unique("m"), m.dst.GetRef().GetMachineId(), 3, target))
		expectOK(t, err, "CreateMachine of a new target at epoch 3")
		_, err = m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "repeated Promote after a new target")
	})

	t.Run("Promote is a no-op after the promoted machine is deleted", func(t *testing.T) {
		// ERI spec §7.4.
		m := s.migrated(t)
		_, err := m.target.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: m.dst.GetRef()})
		expectOK(t, err, "DeleteMachine of the promoted machine")
		_, err = m.target.Promote(t.Context(), promoteReq(m))
		expectOK(t, err, "repeated Promote after DeleteMachine")
	})

	t.Run("CancelMigration stops a running migration, and the source keeps running", func(t *testing.T) {
		// ERI spec §7.6.
		m := s.prepared(t)
		attempt := unique("attempt")
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "Migrate")
		for range 2 {
			_, err = s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
			expectOK(t, err, "CancelMigration (idempotent)")
		}
		switch st := s.waitMigration(t, m.source, m.src); st.GetPhase() {
		case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED:
			s.eventuallyMachine(t, m.source, m.src, "the source after CancelMigration", running)
		case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
			t.Log("the migration succeeded before CancelMigration reached it")
		default:
			t.Fatalf("after CancelMigration the migration is %v (%s), want CANCELLED, or SUCCEEDED if it finished first", st.GetPhase(), st.GetMessage())
		}
	})

	// This is the one late failure that a fixture can cause: all but the last state may have
	// reached the target. A connection that breaks, or an acknowledgement that is lost, is for
	// the provider's own tests.
	t.Run("a migration with a request that is not answered fails, the machine stays the source's, and the target has no guest", func(t *testing.T) {
		if s.f.HoldRequest == nil {
			t.Skip("the fixture has no HoldRequest")
		}
		m, attempt := s.prepared(t), unique("attempt")
		id := m.src.GetRef().GetId()
		s.f.HoldRequest(t, id, true)
		held := true
		t.Cleanup(func() {
			if held {
				s.f.HoldRequest(t, id, false)
			}
		})
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "Migrate")
		if st := s.waitMigration(t, m.source, m.src); st.GetPhase() != phaseFailed || st.GetTransferStarted() {
			t.Fatalf("with a request outstanding the migration ended %v (%s), transfer started %v; want FAILED before the transfer started",
				st.GetPhase(), st.GetMessage(), st.GetTransferStarted())
		}
		s.notReceived(t, m, attempt)
		if s.sourceAfterFailure(t, m).GetState() == machinev1alpha1.MachineState_MACHINE_STATE_PAUSED {
			_, err := m.source.Migrate(t.Context(), attemptReq(m, unique("attempt")))
			expectCode(t, err, codes.FailedPrecondition, "Migrate of a PAUSED source")
		}
		s.f.HoldRequest(t, id, false)
		held = false
		s.eventuallyMachine(t, m.source, m.src, "the source after the failed migration", running)

		// The failed transfer may have torn down the target's receiver.
		m.attempt = unique("attempt")
		prep, err := m.target.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: m.dst.GetRef(), AttemptId: m.attempt})
		expectOK(t, err, "PrepareMigration again after FAILED")
		m.endpoint = prep.GetEndpoint()
		_, err = s.migrate(t, m.source, attemptReq(m, m.attempt))
		expectOK(t, err, "Migrate once the request is answered")
		s.finishMigration(t, m)
	})

	t.Run("a source that a failed migration left PAUSED is powered off and deleted as a running one", func(t *testing.T) {
		if s.f.HoldRequest == nil {
			t.Skip("the fixture has no HoldRequest")
		}
		m := s.prepared(t)
		id := m.src.GetRef().GetId()
		s.f.HoldRequest(t, id, true)
		_, err := s.migrate(t, m.source, attemptReq(m, unique("attempt")))
		expectOK(t, err, "Migrate")
		s.waitMigration(t, m.source, m.src)
		if got := s.sourceAfterFailure(t, m); got.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_PAUSED {
			s.f.HoldRequest(t, id, false)
			t.Skipf("the source is %v: its guest goes on without the answer", got.GetState())
		}
		_, err = m.source.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: m.src.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower of a PAUSED source")
		s.eventuallyMachine(t, m.source, m.src, "the PAUSED source powered off", stopped)
		s.f.HoldRequest(t, id, false)
		_, err = m.source.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: m.src.GetRef()})
		expectOK(t, err, "DeleteMachine")
		_, err = m.source.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: id})
		expectCode(t, err, codes.NotFound, "GetMachine after DeleteMachine")
	})

	t.Run("Migrate after a terminal phase starts a new migration", func(t *testing.T) {
		// ERI spec §7.6: a terminal phase allows a new Migrate, of a new attempt.
		m, attempt := s.prepared(t), unique("attempt")
		_, err := s.migrate(t, m.source, attemptReq(m, attempt))
		expectOK(t, err, "Migrate")
		_, err = s.cancelAttempt(t, m.source, m.src.GetRef(), attempt, m.endpoint)
		expectOK(t, err, "CancelMigration")
		if st := s.waitMigration(t, m.source, m.src); st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
			t.Skipf("the migration reached %v before CancelMigration; no terminal phase to migrate after", st.GetPhase())
		}
		// The cancelled transfer may have torn down the target's receiver, so
		// the computelet prepares the target again.
		m.attempt = unique("attempt")
		prep, err := m.target.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: m.dst.GetRef(), AttemptId: m.attempt})
		expectOK(t, err, "PrepareMigration again after CancelMigration")
		m.endpoint = prep.GetEndpoint()
		resp, err := s.migrate(t, m.source, attemptReq(m, m.attempt))
		expectOK(t, err, "Migrate of a new attempt after CANCELLED")
		if got := resp.GetMigration().GetPhase(); got == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
			t.Fatalf("Migrate after CANCELLED reports %v; it must start a new migration", got)
		}
		s.finishMigration(t, m)
	})

	t.Run("GetMachine of an unknown id is NotFound", func(t *testing.T) {
		_, err := s.source(t).GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: unique("m")})
		expectCode(t, err, codes.NotFound, "GetMachine of an unknown id")
	})

	t.Run("ListMachines includes created machines", func(t *testing.T) {
		c := s.source(t)
		want := map[string]bool{}
		for range 2 {
			req := s.createReq(t, unique("m"), unique("machine"), 1, active)
			_, err := s.create(t, c, req)
			expectOK(t, err, "CreateMachine")
			want[req.GetRef().GetId()] = true
		}
		list, err := c.ListMachines(t.Context(), &machinev1alpha1.ListMachinesRequest{})
		expectOK(t, err, "ListMachines")
		for _, m := range list.GetMachines() {
			delete(want, m.GetRef().GetId())
		}
		if len(want) != 0 {
			t.Fatalf("ListMachines is missing %v", want)
		}
	})

	t.Run("a deleted machine is NotFound", func(t *testing.T) {
		c := s.source(t)
		req := s.createReq(t, unique("m"), unique("machine"), 1, active)
		_, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine")
		_, err = c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: req.GetRef()})
		expectOK(t, err, "DeleteMachine")
		_, err = c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: req.GetRef().GetId()})
		expectCode(t, err, codes.NotFound, "GetMachine after DeleteMachine")
	})

	s.migrationAttemptRows(t)
	s.executionLostRows(t)
	s.pausedReceiveRows(t)
	s.consoleRows(t)

	noFenceVerbs(t, f.Source, s.tm, sd)
}

func (s *machineSuite) hostnameRow(t *testing.T, c machinev1alpha1.MachineRuntimeClient, mode corev1alpha1.GrantMode) {
	mid := unique("machine")
	for _, name := range []string{"web.example", "Web", "-web", "web-", strings.Repeat("x", 64)} {
		bad := s.createReq(t, unique("m"), mid, 2, mode)
		bad.Spec.Power, bad.Spec.Hostname = machinev1alpha1.Power_POWER_OFF, name
		_, err := s.create(t, c, bad)
		expectCode(t, err, codes.InvalidArgument, "CreateMachine with hostname "+name)
		_, err = c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: bad.GetRef().GetId()})
		expectCode(t, err, codes.NotFound, "GetMachine after refused hostname")
	}

	// An active holder at 2 would make 1 stale. A target at 2 would
	// prevent another target at the same epoch.
	epoch := int64(1)
	if mode == target {
		epoch = 2
	}
	req := s.createReq(t, unique("m"), mid, epoch, mode)
	req.Spec.Power, req.Spec.Hostname = machinev1alpha1.Power_POWER_OFF, "1-"+strings.Repeat("x", 61)
	first, err := s.create(t, c, req)
	expectOK(t, err, "CreateMachine with a 63-character hostname")
	s.checkIdentity(t, first.GetMachine(), req, "CreateMachine")
	for _, name := range []string{"web-2", "", "web.example"} {
		req.Spec.Hostname = name
		again, err := s.create(t, c, req)
		expectOK(t, err, "CreateMachine with a changed hostname")
		s.checkIdentity(t, again.GetMachine(), req, "repeated CreateMachine")
	}

	// Advertising support does not make the name required.
	unnamed := s.createReq(t, unique("m"), unique("machine"), epoch, mode)
	unnamed.Spec.Power = machinev1alpha1.Power_POWER_OFF
	for _, name := range []string{"", "web-2"} {
		unnamed.Spec.Hostname = name
		got, err := s.create(t, c, unnamed)
		expectOK(t, err, "CreateMachine of an initially unnamed guest")
		s.checkIdentity(t, got.GetMachine(), unnamed, "CreateMachine")
	}
}

func (s *machineSuite) source(t *testing.T) machinev1alpha1.MachineRuntimeClient {
	return s.client(t, s.f.Source)
}

func (s *machineSuite) target(t *testing.T) machinev1alpha1.MachineRuntimeClient {
	return s.client(t, s.f.Target)
}

func (s *machineSuite) client(t *testing.T, dial Dialer) machinev1alpha1.MachineRuntimeClient {
	s.mu.Lock()
	if _, ok := s.sentSecretsByTest[t]; !ok {
		s.sentSecretsByTest[t] = nil
		t.Cleanup(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.sentSecretsByTest, t)
		})
	}
	s.mu.Unlock()
	return machinev1alpha1.NewMachineRuntimeClient(machineConn{connect(t, dial, s.tm.call), t, s})
}

// noteSecrets keeps a row's checks in force across connections and hosts.
func (s *machineSuite) noteSecrets(t *testing.T, req *machinev1alpha1.CreateMachineRequest) {
	values := secrets(req)
	if bytes.Contains(req.GetSpec().GetUserData(), []byte(userDataMarker)) {
		values = append(values, userDataMarker)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, data := range values {
		if !slices.Contains(s.sentSecretsByTest[t], data) {
			s.sentSecretsByTest[t] = append(s.sentSecretsByTest[t], data)
		}
	}
}

func (s *machineSuite) sentSecrets(t *testing.T) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sentSecretsByTest[t] // append only
}

// machineConn checks unary replies before assertions, cleanup or an expected
// error can print or discard them. Console streams carry guest output.
type machineConn struct {
	grpc.ClientConnInterface
	t *testing.T
	s *machineSuite
}

func (c machineConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if req, ok := args.(*machinev1alpha1.CreateMachineRequest); ok {
		c.s.noteSecrets(c.t, req)
	}
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	if leak := c.checkSecrets(method, reply, err); leak != nil {
		c.t.Error(leak)
		return leak
	}
	if err != nil {
		return err
	}
	if invalid := c.s.checkActivations(reply); invalid != nil {
		c.t.Errorf("%s: %v", method, invalid)
		return invalid
	}
	return nil
}

func (c machineConn) checkSecrets(method string, reply any, err error) error {
	data := c.s.sentSecrets(c.t)
	if len(data) == 0 {
		return nil
	}
	// Wire bytes preserve strings, including migration messages in a list.
	raw, marshalErr := proto.Marshal(reply.(proto.Message))
	if marshalErr != nil {
		return fmt.Errorf("%s: cannot check the answer for secrets", method)
	}
	return checkEcho(data, err, method, string(raw))
}

// Judge each observation against the devices in the same reply. Even
// consecutive replies can be of different attachments of the same name.
func (s *machineSuite) checkActivations(reply any) error {
	switch r := reply.(type) {
	case interface {
		GetMachine() *machinev1alpha1.Machine
	}:
		return s.checkActivation(r.GetMachine())
	case *machinev1alpha1.ListMachinesResponse:
		for _, m := range r.GetMachines() {
			if err := s.checkActivation(m); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *machineSuite) checkActivation(m *machinev1alpha1.Machine) error {
	// The spec is immutable. It names this holder's original devices.
	// A migration target can have different attachment IDs from its source.
	s.mu.Lock()
	initial := s.specs[m.GetRef().GetId()]
	s.mu.Unlock()
	if err := checkDevices("volume", m.GetVolumes(), initial.GetVolumes(), m.GetVolumeActivation(), m); err != nil {
		return err
	}
	return checkDevices("interface", m.GetInterfaces(), initial.GetInterfaces(), m.GetInterfaceActivation(), m)
}

func checkDevices[T interface{ GetAttachmentId() string }](kind string, devices, initial []T, seen map[string]machinev1alpha1.GuestActivation, m *machinev1alpha1.Machine) error {
	if len(seen) == 0 {
		return nil
	}
	count := make(map[string]int, len(devices))
	for _, d := range devices {
		count[d.GetAttachmentId()]++
	}
	for id, activation := range seen {
		if id == "" || count[id] != 1 {
			return fmt.Errorf("%s activation must name exactly one attachment by its nonempty ID", kind)
		}
		if activation != machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED {
			continue
		}
		if slices.ContainsFunc(initial, func(d T) bool { return d.GetAttachmentId() == id }) {
			return fmt.Errorf("%s activation reported as not observed for a boot or inherited device", kind)
		}
		if !guestRunsHere(m) {
			return fmt.Errorf("%s activation not observed when the guest may no longer run here", kind)
		}
	}
	return nil
}

func guestRunsHere(m *machinev1alpha1.Machine) bool {
	if m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING || m.GetMode() != active {
		return false
	}
	switch m.GetMigration().GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED, phaseCancelled:
		return true
	case phaseFailed:
		return !m.GetMigration().GetTransferStarted()
	default:
		return false
	}
}

func machineRef(id, machineID string, epoch int64) *machinev1alpha1.MachineRef {
	return &machinev1alpha1.MachineRef{Id: id, MachineId: machineID, Epoch: epoch}
}

// The devices belong to the holder. Every holder of a Machine, including
// a migration target on another host, needs the same seed.
func (s *machineSuite) request(t *testing.T, ref *machinev1alpha1.MachineRef, mode corev1alpha1.GrantMode,
	newSpec func(*testing.T) *machinev1alpha1.MachineSpec,
) *machinev1alpha1.CreateMachineRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, machineID := ref.GetId(), ref.GetMachineId()
	spec, ok := s.specs[id]
	if !ok {
		if newSpec != nil {
			spec = proto.CloneOf(newSpec(t))
		} else {
			spec = &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 256 << 20}}
		}
		if spec.GetPower() == machinev1alpha1.Power_POWER_UNSPECIFIED {
			spec.Power = machinev1alpha1.Power_POWER_ON
		}
		if seed, ok := s.seedByMachine[machineID]; ok {
			spec.UserData, spec.Hostname = seed.userData, seed.hostname
		} else {
			if !s.bothSupportHostname {
				spec.Hostname = ""
			} else if spec.GetHostname() == "" {
				spec.Hostname = "guest-1"
			}
			s.seedByMachine[machineID] = guestSeed{userData: spec.GetUserData(), hostname: spec.GetHostname()}
		}
		s.specs[id] = spec
	}
	return &machinev1alpha1.CreateMachineRequest{Ref: ref, Mode: mode, Spec: proto.CloneOf(spec)}
}

func (s *machineSuite) createReq(t *testing.T, id, machineID string, epoch int64, mode corev1alpha1.GrantMode) *machinev1alpha1.CreateMachineRequest {
	return s.request(t, machineRef(id, machineID, epoch), mode, s.f.NewSpec)
}

func (s *machineSuite) newInterface(t *testing.T, name string) *machinev1alpha1.Interface {
	if s.f.NewInterface != nil {
		return s.f.NewInterface(t, name)
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &machinev1alpha1.Interface{Name: name, Model: "virtio", Device: &corev1alpha1.NetworkDevice{
		Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-" + hex.EncodeToString(b)}}}}
}

func (s *machineSuite) newVolume(t *testing.T, name string) *machinev1alpha1.Volume {
	if s.f.NewVolume != nil {
		return s.f.NewVolume(t, name)
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &machinev1alpha1.Volume{Name: name, Bus: "virtio", Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_BlockPath{BlockPath: "/dev/conformance-" + hex.EncodeToString(b)}}}
}

// checkIdentity fails the test unless m is the machine req created.
func (s *machineSuite) checkIdentity(t *testing.T, m *machinev1alpha1.Machine, req *machinev1alpha1.CreateMachineRequest, what string) {
	t.Helper()
	if !proto.Equal(m.GetRef(), req.GetRef()) || m.GetMode() != req.GetMode() {
		t.Fatalf("%s returned machine %v in mode %v, want %v in mode %v", what, m.GetRef(), m.GetMode(), req.GetRef(), req.GetMode())
	}
}

// eventuallyMachine polls GetMachine on c until the machine req created
// satisfies cond.
func (s *machineSuite) eventuallyMachine(t *testing.T, c machinev1alpha1.MachineRuntimeClient, req *machinev1alpha1.CreateMachineRequest, what string, cond func(*machinev1alpha1.Machine) error) {
	t.Helper()
	eventually(t, s.tm, what, func() error {
		got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: req.GetRef().GetId()})
		if err != nil {
			return err
		}
		return cond(got.GetMachine())
	})
}

// sourceAfterFailure is m's source once its migration failed: an ACTIVE machine
// that is powered on, whose guest runs or stands still (PAUSED), and that is no
// received target.
func (s *machineSuite) sourceAfterFailure(t *testing.T, m *machineMigration) *machinev1alpha1.Machine {
	t.Helper()
	var last *machinev1alpha1.Machine
	s.eventuallyMachine(t, m.source, m.src, "the source of a failed migration", func(got *machinev1alpha1.Machine) error {
		last = got
		switch got.GetReceive().GetState() {
		case receivedPaused, machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING:
			return fmt.Errorf("its receive is %v: it is no target", got.GetReceive().GetState())
		}
		if got.GetMode() != active {
			return fmt.Errorf("its mode is %v, want %v", got.GetMode(), active)
		}
		if got.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_PAUSED && got.GetPower() == machinev1alpha1.Power_POWER_ON {
			return nil
		}
		return running(got)
	})
	return last
}

// detachEventually detaches iface and vol from the machine ref names and
// reports whether each detach completed. A Detach may be UNAVAILABLE until
// the guest released the device (ERI spec §7); it is retried within one
// bound of Eventually. It must complete when the machine has no running
// guest (guestRuns false) or its guest releases devices
// (GuestReleasesDevices); otherwise it may also stay UNAVAILABLE for the
// whole bound. Any other error fails the row.
func (s *machineSuite) detachEventually(t *testing.T, c machinev1alpha1.MachineRuntimeClient, ref *machinev1alpha1.MachineRef, iface, vol string, guestRuns bool) (ifaceDone, volDone bool) {
	t.Helper()
	completed, err := awaitDetach(t.Context(), s.tm, !guestRuns || s.f.GuestReleasesDevices,
		func(ctx context.Context) error {
			_, err := c.DetachInterface(ctx, &machinev1alpha1.DetachInterfaceRequest{Ref: ref, Name: iface})
			return err
		},
		func(ctx context.Context) error {
			_, err := c.DetachVolume(ctx, &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: vol, Order: s.nextOrder()})
			return err
		})
	if err != nil {
		t.Fatalf("DetachInterface %s and DetachVolume %s (retried while UNAVAILABLE): %v", iface, vol, err)
	}
	return completed[0], completed[1]
}

func running(m *machinev1alpha1.Machine) error {
	if m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING || m.GetPower() != machinev1alpha1.Power_POWER_ON {
		return fmt.Errorf("machine is %v with observed power %v, want RUNNING and POWER_ON", m.GetState(), m.GetPower())
	}
	return nil
}

func stopped(m *machinev1alpha1.Machine) error {
	if m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED || m.GetPower() != machinev1alpha1.Power_POWER_OFF {
		return fmt.Errorf("machine is %v with observed power %v, want STOPPED and POWER_OFF", m.GetState(), m.GetPower())
	}
	return nil
}

func awaitingMigration(m *machinev1alpha1.Machine) error {
	if m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		return fmt.Errorf("machine is %v, want AWAITING_MIGRATION", m.GetState())
	}
	return nil
}

func interfaceNames(m *machinev1alpha1.Machine) []string {
	var names []string
	for _, i := range m.GetInterfaces() {
		names = append(names, i.GetName())
	}
	return names
}

func volumeNames(m *machinev1alpha1.Machine) []string {
	var names []string
	for _, v := range m.GetVolumes() {
		names = append(names, v.GetName())
	}
	return names
}

// machineMigration is one cross-host migration: src on Source, dst on Target.
type machineMigration struct {
	source, target machinev1alpha1.MachineRuntimeClient
	src, dst       *machinev1alpha1.CreateMachineRequest
	endpoint       string
	// attempt is the attempt dst was last prepared for, which its Promote
	// names.
	attempt string
}

// prepared creates src@1 ACTIVE on Source and dst@2 MIGRATION_TARGET on
// Target, and prepares dst to receive the migration.
func (s *machineSuite) prepared(t *testing.T) *machineMigration {
	t.Helper()
	mid := unique("machine")
	m := &machineMigration{
		source: s.source(t), target: s.target(t),
		src: s.createReq(t, unique("m"), mid, 1, active),
		dst: s.createReq(t, unique("m"), mid, 2, target),
	}
	// Each host needs its own devices, but the same first-boot data.
	if !slices.Equal(m.src.GetSpec().GetUserData(), m.dst.GetSpec().GetUserData()) ||
		m.src.GetSpec().GetHostname() != m.dst.GetSpec().GetHostname() {
		t.Fatal("the migration target received different first-boot data")
	}
	_, err := s.create(t, m.source, m.src)
	expectOK(t, err, "CreateMachine of the source on Source")
	s.eventuallyMachine(t, m.source, m.src, "the migration source", running)
	// ERI spec §7.3: Target has no local holder of the machine.
	_, err = s.create(t, m.target, m.dst)
	expectOK(t, err, "CreateMachine of the target on Target")
	s.eventuallyMachine(t, m.target, m.dst, "the migration target", awaitingMigration)
	m.attempt = unique("attempt")
	prep, err := m.target.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: m.dst.GetRef(), AttemptId: m.attempt})
	expectOK(t, err, "PrepareMigration on Target")
	if prep.GetEndpoint() == "" {
		t.Fatal("PrepareMigration must return the target's endpoint")
	}
	m.endpoint = prep.GetEndpoint()
	s.mu.Lock()
	s.targets[m.endpoint] = m
	s.mu.Unlock()
	return m
}

// migrated runs a whole migration and promotes the target.
func (s *machineSuite) migrated(t *testing.T) *machineMigration {
	t.Helper()
	m := s.prepared(t)
	migrate := attemptReq(m, m.attempt)
	_, err := s.migrate(t, m.source, migrate)
	expectOK(t, err, "Migrate on Source")
	_, err = s.migrate(t, m.source, migrate)
	expectOK(t, err, "repeated Migrate (idempotent)")
	s.finishMigration(t, m)
	return m
}

// finishMigration waits for the running migration m to succeed, and
// promotes the target.
func (s *machineSuite) finishMigration(t *testing.T, m *machineMigration) {
	t.Helper()
	st := s.waitMigration(t, m.source, m.src)
	if st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("migration ended %v (%s), want SUCCEEDED", st.GetPhase(), st.GetMessage())
	}
	if st.GetTargetEndpoint() != m.endpoint {
		t.Fatalf("migration target endpoint = %q, want %q", st.GetTargetEndpoint(), m.endpoint)
	}
	promoted, err := m.target.Promote(t.Context(), promoteReq(m))
	expectOK(t, err, "Promote on Target")
	if got := promoted.GetMachine().GetMode(); got != active {
		t.Fatalf("a promoted machine's mode is %v, want %v", got, active)
	}
	s.eventuallyMachine(t, m.target, m.dst, "the promoted machine", running)
}

// waitMigration polls GetMachine of src on c until its migration reaches a
// terminal phase, and fails the test if that takes longer than the
// fixture's MigrationTimeout.
func (s *machineSuite) waitMigration(t *testing.T, c machinev1alpha1.MachineRuntimeClient, src *machinev1alpha1.CreateMachineRequest) *machinev1alpha1.MigrationStatus {
	t.Helper()
	deadline := time.Now().Add(s.tm.migration)
	for {
		got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: src.GetRef().GetId()})
		expectOK(t, err, "GetMachine of the migration source")
		st := got.GetMachine().GetMigration()
		switch st.GetPhase() {
		case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED,
			machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED,
			machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED:
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("migration of %s did not reach a terminal phase within %v; last status %v", src.GetRef().GetId(), s.tm.migration, st)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("waiting for the migration of %s: %v; last status %v", src.GetRef().GetId(), t.Context().Err(), st)
		case <-time.After(s.tm.poll):
		}
	}
}

// create runs CreateMachine of req on c, and registers the machine's
// DeleteMachine on the same host.
func (s *machineSuite) create(t *testing.T, c machinev1alpha1.MachineRuntimeClient, req *machinev1alpha1.CreateMachineRequest) (*machinev1alpha1.CreateMachineResponse, error) {
	ref := proto.CloneOf(req.GetRef())
	cleanup(t, s.tm, func(ctx context.Context) error {
		_, err := c.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: ref})
		return err
	})
	return c.CreateMachine(t.Context(), req)
}

// migrate runs Migrate of req on the source host c, and registers a
// CancelMigration, so that the migration is stopped before the
// machines on either host are deleted.
func (s *machineSuite) migrate(t *testing.T, c machinev1alpha1.MachineRuntimeClient, req *machinev1alpha1.MigrateRequest) (*machinev1alpha1.MigrateResponse, error) {
	cleanupAttempt(t, s.tm, c, req)
	s.bindTarget(t, req)
	return c.Migrate(t.Context(), req)
}

// cleanupAttempt registers a CancelMigration of the attempt req starts.
func cleanupAttempt(t *testing.T, tm timing, c machinev1alpha1.MachineRuntimeClient, req *machinev1alpha1.MigrateRequest) {
	cancel := &machinev1alpha1.CancelMigrationRequest{Ref: proto.CloneOf(req.GetRef()), AttemptId: req.GetAttemptId(), TargetEndpoint: req.GetTargetEndpoint()}
	cleanup(t, tm, func(ctx context.Context) error {
		_, err := c.CancelMigration(ctx, cancel)
		if eristatus.Reason(err) == eristatus.ReasonConflict {
			// A row that named the attempt with another machine or endpoint.
			return nil
		}
		return err
	})
}

// promoteReq is the Promote of m's target, naming the attempt it was
// prepared for.
func promoteReq(m *machineMigration) *machinev1alpha1.PromoteRequest {
	return &machinev1alpha1.PromoteRequest{Ref: proto.CloneOf(m.dst.GetRef()), AttemptId: m.attempt}
}

// bindTarget prepares the target req migrates to for req's attempt, when
// Target receives paused and the suite prepared it for another attempt: a
// paused receive is bound to the attempt it was prepared for, and a
// transfer of another one is not received. A target that received an
// attempt already keeps it (CONFLICT), and the Migrate then shows what
// that means. Targets without paused receive are never prepared again: the
// ERI does not promise PrepareMigration is idempotent.
func (s *machineSuite) bindTarget(t *testing.T, req *machinev1alpha1.MigrateRequest) {
	t.Helper()
	if !s.pausedReceive {
		return
	}
	s.mu.Lock()
	m := s.targets[req.GetTargetEndpoint()]
	s.mu.Unlock()
	if m == nil || m.attempt == req.GetAttemptId() || req.GetAttemptId() == "" {
		return
	}
	if _, err := m.target.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: m.dst.GetRef(), AttemptId: req.GetAttemptId()}); err == nil {
		m.attempt = req.GetAttemptId()
	}
}
