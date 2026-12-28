// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// MigrationOutcome is how a fake migration ends.
type MigrationOutcome int

const (
	// MigrationSucceeds: the migration reaches SUCCEEDED. It is the default.
	MigrationSucceeds MigrationOutcome = iota
	// MigrationFails: the migration reaches FAILED.
	MigrationFails
	// MigrationNeverFinishes: the migration stays RUNNING until
	// CancelMigration stops it.
	MigrationNeverFinishes
	// MigrationFailsAfterTransfer: the migration reaches FAILED with
	// transfer_started: the machine may have been handed over.
	MigrationFailsAfterTransfer
)

// PromoteFault is how a fake Promote meets a VM that dies (PromoteHook).
type PromoteFault int

const (
	// PromoteNormally: nothing dies. It is the default.
	PromoteNormally PromoteFault = iota
	// PromoteLostBefore: the machine's VM dies just before the Promote: it
	// answers EXECUTION_STATE_LOST.
	PromoteLostBefore
	// PromoteLostAfter: the VM dies right after the Promote took effect and
	// answered: a later Promote answers EXECUTION_STATE_LOST.
	PromoteLostAfter
	// PromoteCrashBeforeResume: on a link, the provider crashes once it
	// persisted PROMOTING, before it resumed the guest: the Promote is
	// UNAVAILABLE, and the guest stays paused.
	PromoteCrashBeforeResume
	// PromoteCrashAfterResume: on a link, the provider crashes once it resumed
	// the guest, before it persisted PROMOTED: the Promote is UNAVAILABLE, and
	// the guest runs.
	PromoteCrashAfterResume
)

// MachineRuntime is a fake MachineRuntime on one host (ERI spec §7.8). Its
// subject is the machine_id and its holders are instance ids. It runs
// nothing: a migration transfers no state, and the source and the target of
// a cross-host migration are two separate fakes. A source whose migration
// SUCCEEDED is stopped (STOPPED, observed power off), as a real hypervisor
// stops it once the Machine runs on the target; its manager must not power
// it on again (ERI spec §7.3). Promote finalizes the target
// locally and never touches another machine.
//
// Test knobs shape what it reports. MigrationHook decides how each
// migration ends: set it before the fake serves, or through
// SetMigrationHook while it serves. StateDelay makes state progress
// asynchronously, and EjectDelay or NeverEject model how a guest releases
// a hot-unplugged device; set them before the fake serves.
// SetMigrationGroup changes the migration group the host reports, also
// while it serves. SetTerminated makes a machine TERMINATED, as one whose VM
// died, and CreateHook (SetCreateHook) refuses new machines, as a host
// without room does.
//
// Its migration attempts follow the ERI's state machine (Migrate and
// CancelMigration): a cancelled attempt keeps its tombstone, and every
// attempt its outcome, until DeleteMachine retires its source; Restart
// models a provider restart, which they survive. CancelDelay makes a
// cancelled transfer stop late (CANCEL_REQUESTED meanwhile), DropAnswers
// loses answers after their calls took effect, and HoldMigrate delays
// Migrate calls on their way to the host.
//
// On a MigrationLink (Link) it receives migrations paused, as a runtime
// advertising eri.ectobase.dev/migration-paused-receive does: a received
// target executes nothing until a Promote of its attempt, which resumes it
// once (Executes, Resumes). PromoteHook can crash the provider around the
// resume, and SetUnreadable makes a VMM stop answering. Without a link it
// receives nothing, and Promote starts the target as a runtime without
// paused receive does.
type MachineRuntime struct {
	machinev1alpha1.UnimplementedMachineRuntimeServer
	Identity
	holds

	// MigrationHook, when set, decides how each migration this fake starts as
	// the source ends. It is called once per started migration, with the
	// fake's lock held, so it must not call the fake. Nil: every migration
	// succeeds. Set it before the fake serves, or through SetMigrationHook.
	MigrationHook func(source *machinev1alpha1.MachineRef, targetEndpoint string) MigrationOutcome
	// StateDelay, when positive, makes state progress asynchronously: the
	// observed power, and with it RUNNING or STOPPED, follows a power change
	// only StateDelay later, and a migration reaches its outcome StateDelay
	// after it started. Meanwhile a new or promoted machine is PENDING with
	// no observed power, a powered machine keeps its old state, and a
	// migration stays RUNNING. Zero: every transition is immediate.
	StateDelay time.Duration
	// EjectDelay, when positive, models a guest that releases a
	// hot-unplugged device asynchronously, as a real one ejects it: a
	// Detach of a device of a running machine is UNAVAILABLE until
	// EjectDelay after the first Detach of it, and the device stays in
	// GetMachine meanwhile; an Attach of the same name is UNAVAILABLE too.
	// A machine that is not running has no guest to wait for. Zero: every
	// Detach completes at once. Set it before the fake serves.
	EjectDelay time.Duration
	// NeverEject models a guest that never releases a hot-unplugged device
	// (firmware only): a Detach of a device of a running machine stays
	// UNAVAILABLE. Set it before the fake serves.
	NeverEject bool
	// VolumeSlots, when positive, is how many volumes a machine can have: an
	// AttachVolume of one more is INSUFFICIENT_CAPACITY. Set it before the fake
	// serves.
	VolumeSlots int
	// CreateHook, when set, is asked before CreateMachine creates a new
	// machine: an error it returns is the answer, and nothing is created or
	// acquired. A repeated CreateMachine of an existing machine never asks
	// it. It is called with the fake's lock held, so it must not call the
	// fake. Set it before the fake serves, or through SetCreateHook.
	CreateHook func(ref *machinev1alpha1.MachineRef) error
	// CancelDelay, when positive, models a transfer that stops a while after
	// CancelMigration asked it to: the attempt is CANCEL_REQUESTED until
	// CancelDelay after the first CancelMigration, then CANCELLED, unless its
	// transfer reached its outcome first. Zero: a cancelled transfer stops at
	// once. Set it before the fake serves.
	CancelDelay time.Duration
	// PromoteHook, when set, is asked at each Promote of an existing
	// machine whether its VM dies around it (see PromoteFault). It is called
	// with the fake's lock held, so it must not call the fake. Set it before
	// the fake serves, or through SetPromoteHook.
	PromoteHook func(ref *machinev1alpha1.MachineRef) PromoteFault

	mu            sync.Mutex
	durableWrites bool // SetDurableWrites
	tracker       *subject.Tracker
	machines      map[string]*machineEntry
	released      map[string]released
	// attempts binds every migration attempt the fake knows, its
	// tombstones included, to the id of the source machine it names. They
	// are kept with the machine, and go with it at DeleteMachine.
	attempts map[string]string
	// drop counts, per method, the next calls whose answers are lost
	// (DropAnswers).
	drop map[string]int
	// migrateGate, when set, holds Migrate calls (HoldMigrate); held counts
	// the calls it holds.
	migrateGate chan struct{}
	held        int

	// link, when set (Link), receives migrations paused; promoted is the
	// durable evidence of each promotion on it, by machine id, kept across
	// DeleteMachine and Restart.
	link     *MigrationLink
	promoted map[string]promotion

	// listErr, when set, is ListMachines' answer (FailListMachines).
	listErr error

	// ignoreStops: no guest follows a shutdown (IgnoreStops).
	ignoreStops bool
}

type machineEntry struct {
	ref  *machinev1alpha1.MachineRef
	mode corev1alpha1.GrantMode
	// resources and ignition are, with ref and mode, the idempotency
	// identity of CreateMachine (ERI spec §7.6).
	resources *machinev1alpha1.Resources
	ignition  []byte
	// power is the requested power; observed follows it at settle.
	power, observed machinev1alpha1.Power
	settle          time.Time
	// ignoresStop: its guest does not follow the shutdown that it was asked for.
	ignoresStop bool
	interfaces  map[string]*machinev1alpha1.Interface
	volumes     map[string]*machinev1alpha1.Volume
	// ejecting holds the devices being removed from a running guest, keyed
	// by ejectKey, with the time of their first Detach.
	ejecting map[string]time.Time
	// unrecorded are the disks that the hypervisor has and the runtime's record
	// lacks, by the volume's name (PlugUnrecorded).
	unrecorded map[string]*machinev1alpha1.Volume
	// detached are the attachment ids that a DetachInterface released: never
	// attached to the machine again (safe retry). They outlive Restart, and go
	// with the machine.
	detached map[string]bool
	// volumeOrder is the highest order of a DetachVolume: an AttachVolume with a
	// lower one was sent before it, and is refused (safe retry). It outlives
	// Restart, and goes with the machine.
	volumeOrder uint64
	// powerGen is the highest UpdatePower generation applied, powerAt the
	// power it asked for: a request of a lower one changes nothing (safe
	// retry).
	powerGen int64
	powerAt  machinev1alpha1.Power

	// attempts are the machine's migration attempts as their source, its
	// tombstones included, by attempt id; latest is the last one Migrate
	// started, which GetMachine reports.
	attempts map[string]*migrationAttempt
	latest   string

	// terminated reports the machine TERMINATED, as a host reports one whose
	// VM died (SetTerminated).
	terminated bool

	// undrained: a request of the guest to a volume gets no answer
	// (HoldRequest).
	undrained bool
	// paused: a migration failed for that request, and the guest stands still
	// until it is answered.
	paused bool

	// link is the fake's MigrationLink when the machine was created.
	link *MigrationLink
	// resumed: a Promote resumed the received guest, resumes times (paused
	// receive). unreadable: its VMM does not answer (SetUnreadable).
	resumed    bool
	resumes    int
	unreadable bool

	// console is its console session, nil without one. typed is what its guest got
	// on the serial port.
	console *consoleSession
	typed   []byte
}

// NewMachineRuntime returns an empty fake MachineRuntime.
func NewMachineRuntime() *MachineRuntime {
	return &MachineRuntime{
		tracker:  subject.NewTracker(subject.NodeTier),
		machines: map[string]*machineEntry{},
		released: map[string]released{},
		attempts: map[string]string{},
		drop:     map[string]int{},
		promoted: map[string]promotion{},
		Identity: Identity{
			Provider: provider,
			Services: []string{machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName},
			Capabilities: map[string]string{
				"eri.ectobase.dev/live-migration": "true",
				// Its attempts' tombstones and terminal phases outlive Restart.
				"eri.ectobase.dev/migration-durable-cancellation": "true",
				// Every fake host is in one migration group unless a test
				// says otherwise (SetMigrationGroup).
				"eri.ectobase.dev/migration-group": "fake",
				// The fake consumes tap devices and native "fake" volume connections.
				"eri.ectobase.dev/device-kinds":   corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String(),
				"eri.ectobase.dev/volume-drivers": "fake",
				// A delayed copy of these never undoes what came later.
				"eri.ectobase.dev/safe-retry": "CreateMachine,UpdatePower,AttachInterface,AttachVolume",
			},
		},
	}
}

// Register installs the fake and its Identity on s.
func (f *MachineRuntime) Register(s *grpc.Server) {
	identityv1alpha1.RegisterIdentityServer(s, &f.Identity)
	machinev1alpha1.RegisterMachineRuntimeServer(s, f)
}

func machineRef(ref *machinev1alpha1.MachineRef) error {
	if ref.GetId() == "" || ref.GetMachineId() == "" {
		return status.Error(codes.InvalidArgument, "ref needs an id and a machine_id")
	}
	return nil
}

// validPower rejects POWER_UNSPECIFIED (ERI spec §7.6).
func validPower(p machinev1alpha1.Power) error {
	if p != machinev1alpha1.Power_POWER_ON && p != machinev1alpha1.Power_POWER_OFF {
		return status.Errorf(codes.InvalidArgument, "power %v is not allowed", p)
	}
	return nil
}

// setPower requests power p; the observed power follows at settle.
func (f *MachineRuntime) setPower(e *machineEntry, p machinev1alpha1.Power, now time.Time) {
	if e.power != p {
		e.power, e.settle = p, now.Add(f.StateDelay)
	}
	if p == machinev1alpha1.Power_POWER_OFF {
		e.unrecorded = nil // the hypervisor that had them ends
	}
	e.ignoresStop = f.ignoreStops && p == machinev1alpha1.Power_POWER_OFF && e.observed == machinev1alpha1.Power_POWER_ON
}

// IgnoreStops says whether the guests ignore from now on that they are to shut down, as
// a real one may for as long as it likes. Those that ignored it do it once that ends. It
// is safe while the fake serves.
func (f *MachineRuntime) IgnoreStops(ignore bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ignoreStops = ignore
	for _, e := range f.machines {
		e.ignoresStop = e.ignoresStop && ignore
	}
}

// refresh advances e's asynchronous state to now.
func (e *machineEntry) refresh(now time.Time) {
	if e.mode == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && e.observed != e.power && !now.Before(e.settle) && !e.ignoresStop {
		e.observed = e.power
	}
	if !e.undrained || e.power != machinev1alpha1.Power_POWER_ON {
		e.paused = false
	}
	for _, a := range e.attempts {
		was := a.running()
		if was && e.undrained && a.outcome == MigrationSucceeds && !now.Before(a.settle) {
			a.outcome, a.undrained, e.paused = MigrationFails, true, true
		}
		if was && a.linked && e.link.heldAck(a, now) {
			continue
		}
		succeeded := a.refresh(now)
		if was && !a.running() && a.linked {
			// The target's receive settles before the source reports it.
			e.link.endTransfer(a.status.GetTargetEndpoint(), a.status.GetAttemptId(), a.status.GetPhase(), a.status.GetTransferStarted())
		}
		if succeeded {
			// The Machine runs on the target now: the hypervisor stops the
			// source, as a real one does once the transfer completes.
			e.power, e.observed = machinev1alpha1.Power_POWER_OFF, machinev1alpha1.Power_POWER_OFF
		}
	}
	if e.console != nil && e.handedOver() {
		e.endConsole(e.errHandedOver())
	}
}

// migrationAttempt is a migration attempt of a source machine: what a
// provider persists of it (see Restart).
type migrationAttempt struct {
	status *machinev1alpha1.MigrationStatus
	// outcome is how its transfer ends, at settle; a requested cancel stops
	// it at stopAt, should that come first.
	outcome        MigrationOutcome
	settle, stopAt time.Time
	// linked: its transfer reached a target on the source's link, which
	// receives it (MigrationLink). refused: a target on the link does not
	// receive it, so it fails before it started.
	linked, refused bool
	// undrained: it failed because a request of the guest got no answer.
	undrained bool
}

// running reports whether a's transfer has not ended: RUNNING, or
// CANCEL_REQUESTED.
func (a *migrationAttempt) running() bool {
	switch a.status.GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED:
		return true
	}
	return false
}

// refresh advances a to now: its transfer reaches its outcome at settle,
// and a requested cancel stops it at stopAt, whichever comes first. It
// reports whether the transfer succeeded now.
func (a *migrationAttempt) refresh(now time.Time) bool {
	if !a.running() {
		return false
	}
	st := a.status
	cancelled := st.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED && !now.Before(a.stopAt)
	if !now.Before(a.settle) && a.outcome != MigrationNeverFinishes && (!cancelled || !a.settle.After(a.stopAt)) {
		switch a.outcome {
		case MigrationSucceeds:
			st.Phase, st.Message, st.TransferStarted = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED, "", true
			return true
		case MigrationFails:
			st.Phase, st.Message = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED, "the fake's migration hook failed the migration"
			if a.refused {
				st.Message = "the target does not receive attempt " + st.GetAttemptId()
			}
			if a.undrained {
				st.Message = "a request of the guest to a volume is still outstanding"
			}
		case MigrationFailsAfterTransfer:
			st.Phase, st.Message, st.TransferStarted = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED,
				"the fake's migration hook failed the migration after its transfer started", true
		}
		return false
	}
	if cancelled {
		st.Phase, st.Message = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED, msgCancelled
	}
	return false
}

// The messages of a cancelled attempt: one stopped, and a tombstone.
const (
	msgCancelled = "cancelled by CancelMigration"
	msgTombstone = "cancelled by CancelMigration before it started"
)

// snapshot returns e as the host observes it now. The caller holds f.mu.
func (f *MachineRuntime) snapshot(e *machineEntry, now time.Time) *machinev1alpha1.Machine {
	e.refresh(now)
	m := &machinev1alpha1.Machine{
		Ref:       proto.CloneOf(e.ref),
		Mode:      e.mode,
		Migration: e.migrationStatus(),
		Power:     e.observed,

		DurableWrites: f.durableWrites,
		VolumeOrder:   e.volumeOrder,
	}
	switch {
	case e.terminated:
		// Its VM died: an ACTIVE machine's, or a received target's.
		m.State, m.Power = machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED, machinev1alpha1.Power_POWER_OFF
		m.ExecutionState = machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST
	case e.mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION
	case e.observed == machinev1alpha1.Power_POWER_ON && e.paused:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_PAUSED
	case e.observed == machinev1alpha1.Power_POWER_ON:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
	case e.observed == machinev1alpha1.Power_POWER_OFF:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_STOPPED
	default:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_PENDING
	}
	f.observeReceive(e, m)
	for _, name := range slices.Sorted(maps.Keys(e.interfaces)) {
		m.Interfaces = append(m.Interfaces, proto.CloneOf(e.interfaces[name]))
	}
	for _, name := range slices.Sorted(maps.Keys(e.volumes)) {
		m.Volumes = append(m.Volumes, proto.CloneOf(e.volumes[name]))
	}
	return m
}

func (f *MachineRuntime) CreateMachine(_ context.Context, req *machinev1alpha1.CreateMachineRequest) (*machinev1alpha1.CreateMachineResponse, error) {
	ref := req.GetRef()
	f.await("CreateMachine", ref.GetId())
	if err := machineRef(ref); err != nil {
		return nil, err
	}
	mode, err := grantMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	if err := validPower(req.GetSpec().GetPower()); err != nil {
		return nil, err
	}
	for _, v := range req.GetSpec().GetVolumes() {
		if err := validSerial(v); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()

	stored, exists := f.machines[ref.GetId()]
	if exists && stored.ref.GetMachineId() != ref.GetMachineId() {
		return nil, eristatus.Conflict("machine %s already exists for machine_id %s", ref.GetId(), stored.ref.GetMachineId())
	}
	if !exists && f.CreateHook != nil {
		if err := f.CreateHook(proto.CloneOf(ref)); err != nil {
			return nil, err
		}
	}
	if err := f.tracker.Acquire(ref.GetMachineId(), ref.GetId(), ref.GetEpoch(), mode); err != nil {
		return nil, err
	}
	f.endStaleConsoles(ref.GetMachineId())
	if exists {
		// The tracker has checked epoch and mode; power, interfaces and
		// volumes are not part of the identity (ERI spec §7.6).
		if !proto.Equal(stored.resources, req.GetSpec().GetResources()) || !bytes.Equal(stored.ignition, req.GetSpec().GetIgnition()) {
			return nil, eristatus.Conflict("machine %s already exists with different resources or ignition", ref.GetId())
		}
		return answer(f, "CreateMachine", &machinev1alpha1.CreateMachineResponse{Machine: f.snapshot(stored, now)}, nil)
	}

	e := &machineEntry{
		ref:        proto.CloneOf(ref),
		mode:       req.GetMode(),
		resources:  proto.CloneOf(req.GetSpec().GetResources()),
		ignition:   bytes.Clone(req.GetSpec().GetIgnition()),
		interfaces: map[string]*machinev1alpha1.Interface{},
		volumes:    map[string]*machinev1alpha1.Volume{},
		attempts:   map[string]*migrationAttempt{},
		link:       f.link,
	}
	f.setPower(e, req.GetSpec().GetPower(), now)
	for _, i := range req.GetSpec().GetInterfaces() {
		e.interfaces[i.GetName()] = proto.CloneOf(i)
	}
	for _, v := range req.GetSpec().GetVolumes() {
		e.volumes[v.GetName()] = proto.CloneOf(v)
	}
	f.machines[ref.GetId()] = e
	return answer(f, "CreateMachine", &machinev1alpha1.CreateMachineResponse{Machine: f.snapshot(e, now)}, nil)
}

// use checks that the holder named by ref may act, and returns its entry.
// The caller holds f.mu.
func (f *MachineRuntime) use(ref *machinev1alpha1.MachineRef) (*machineEntry, error) {
	if err := machineRef(ref); err != nil {
		return nil, err
	}
	if err := f.tracker.Use(ref.GetMachineId(), ref.GetId(), ref.GetEpoch()); err != nil {
		return nil, err
	}
	e, ok := f.machines[ref.GetId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "machine %s not found", ref.GetId())
	}
	return e, nil
}

// DeleteMachine removes a machine. Like every cleanup verb it never fails.
func (f *MachineRuntime) DeleteMachine(_ context.Context, req *machinev1alpha1.DeleteMachineRequest) (*machinev1alpha1.DeleteMachineResponse, error) {
	ref := req.GetRef()
	f.await("DeleteMachine", ref.GetId())
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.machines[ref.GetId()]; ok {
		f.tracker.Release(e.ref.GetMachineId(), ref.GetId())
		f.released[ref.GetId()] = released{subject: e.ref.GetMachineId(), epoch: e.ref.GetEpoch()}
		e.endConsole(status.Errorf(codes.NotFound, "machine %s was deleted", ref.GetId()))
		if f.link != nil {
			// A received target is discarded, never resumed.
			f.link.drop(migrationEndpoint(ref.GetId()), e)
		}
		// The source epoch is retired: its attempts' tombstones go with it.
		for id := range e.attempts {
			delete(f.attempts, id)
		}
		delete(f.machines, ref.GetId())
	} else if ref.GetMachineId() != "" {
		f.tracker.Tombstone(ref.GetMachineId(), ref.GetId())
	}
	return answer(f, "DeleteMachine", &machinev1alpha1.DeleteMachineResponse{}, nil)
}

func (f *MachineRuntime) GetMachine(_ context.Context, req *machinev1alpha1.GetMachineRequest) (*machinev1alpha1.GetMachineResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[req.GetId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "machine %s not found", req.GetId())
	}
	return &machinev1alpha1.GetMachineResponse{Machine: f.snapshot(e, time.Now())}, nil
}

func (f *MachineRuntime) ListMachines(context.Context, *machinev1alpha1.ListMachinesRequest) (*machinev1alpha1.ListMachinesResponse, error) {
	f.await("ListMachines", "")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	now := time.Now()
	resp := &machinev1alpha1.ListMachinesResponse{}
	for _, e := range f.machines {
		resp.Machines = append(resp.Machines, f.snapshot(e, now))
	}
	slices.SortFunc(resp.Machines, func(a, b *machinev1alpha1.Machine) int {
		return strings.Compare(a.GetRef().GetId(), b.GetRef().GetId())
	})
	return resp, nil
}

func (f *MachineRuntime) UpdatePower(_ context.Context, req *machinev1alpha1.UpdatePowerRequest) (*machinev1alpha1.UpdatePowerResponse, error) {
	f.await("UpdatePower", req.GetRef().GetId())
	if err := validPower(req.GetPower()); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if f.received(e) {
		// Only Promote resumes a received target, and only DeleteMachine
		// discards it.
		return nil, eristatus.PromotionRequired("machine %s is a received migration target: only Promote resumes it", e.ref.GetId())
	}
	// A migration target keeps AWAITING_MIGRATION until promoted.
	now := time.Now()
	if e.terminated && req.GetPower() == machinev1alpha1.Power_POWER_ON {
		// As a real host refuses it: a VM that died is never started again.
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s is TERMINATED: its VM ended, and the fake never starts it again", e.ref.GetId())
	}
	if g := req.GetGeneration(); g > 0 {
		// Safe retry: a delayed request never undoes a later one.
		switch {
		case g < e.powerGen:
			return nil, status.Errorf(codes.FailedPrecondition, "machine %s: power generation %d is superseded by %d", e.ref.GetId(), g, e.powerGen)
		case g == e.powerGen && e.powerAt != req.GetPower():
			return nil, eristatus.Conflict("machine %s: power generation %d asked for %v already", e.ref.GetId(), g, e.powerAt)
		}
		e.powerGen, e.powerAt = g, req.GetPower()
	}
	f.setPower(e, req.GetPower(), now)
	return answer(f, "UpdatePower", &machinev1alpha1.UpdatePowerResponse{Machine: f.snapshot(e, now)}, nil)
}

func (f *MachineRuntime) AttachInterface(_ context.Context, req *machinev1alpha1.AttachInterfaceRequest) (*machinev1alpha1.AttachInterfaceResponse, error) {
	name := req.GetInterface().GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "interface needs a name")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if a := req.GetInterface().GetAttachmentId(); a != "" && e.detached[a] {
		// Safe retry: a delayed copy of an earlier call.
		return nil, status.Errorf(codes.FailedPrecondition, "interface attachment %s of machine %s was detached: it is never attached again", a, e.ref.GetId())
	}
	if f.removing(e, ejectKey("interface", name), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "interface %s is still being removed; retry", name)
	}
	if have, ok := e.interfaces[name]; ok && !proto.Equal(have, req.GetInterface()) {
		return nil, eristatus.Conflict("machine %s already has a different interface %s", req.GetRef().GetId(), name)
	}
	e.interfaces[name] = proto.CloneOf(req.GetInterface())
	return answer(f, "AttachInterface", &machinev1alpha1.AttachInterfaceResponse{}, nil)
}

// otherAttachment refuses, as CONFLICT, a detach that names another attachment
// than that of have, the machine's device of kind and name.
func (e *machineEntry) otherAttachment(kind, name, attachment, have string) error {
	if attachment == "" || have == "" || have == attachment {
		return nil
	}
	return eristatus.Conflict("machine %s: %s %s is attachment %s, not %s", e.ref.GetId(), kind, name, have, attachment)
}

func (f *MachineRuntime) DetachInterface(_ context.Context, req *machinev1alpha1.DetachInterfaceRequest) (*machinev1alpha1.DetachInterfaceResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if err := e.otherAttachment("interface", req.GetName(), req.GetAttachmentId(), e.interfaces[req.GetName()].GetAttachmentId()); err != nil {
		return nil, err
	}
	if a := req.GetAttachmentId(); a != "" {
		// Before the answer, also if the machine does not have it (safe retry).
		if e.detached == nil {
			e.detached = map[string]bool{}
		}
		e.detached[a] = true
	}
	if _, ok := e.interfaces[req.GetName()]; ok && !f.ejected(e, ejectKey("interface", req.GetName()), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "interface %s is being removed; the guest has not ejected it yet; retry", req.GetName())
	}
	delete(e.interfaces, req.GetName())
	return answer(f, "DetachInterface", &machinev1alpha1.DetachInterfaceResponse{}, nil)
}

// validSerial refuses a serial number that no disk can have.
func validSerial(v *machinev1alpha1.Volume) error {
	if s := v.GetSerial(); len(s) > 20 || strings.ContainsFunc(s, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return status.Errorf(codes.InvalidArgument, "volume %s: the serial number %q is not 1 to 20 printable ASCII characters without a space", v.GetName(), s)
	}
	return nil
}

func (f *MachineRuntime) AttachVolume(_ context.Context, req *machinev1alpha1.AttachVolumeRequest) (*machinev1alpha1.AttachVolumeResponse, error) {
	name := req.GetVolume().GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume needs a name")
	}
	if req.GetOrder() == 0 {
		return nil, status.Error(codes.InvalidArgument, "order must not be 0")
	}
	if err := validSerial(req.GetVolume()); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if req.GetOrder() < e.volumeOrder {
		// Safe retry: it was sent before a DetachVolume that has arrived.
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s: AttachVolume %d of volume %s comes after DetachVolume %d", e.ref.GetId(), req.GetOrder(), name, e.volumeOrder)
	}
	if f.removing(e, ejectKey("volume", name), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "volume %s is still being removed; retry", name)
	}
	disks := e.disks()
	if have, ok := disks[name]; ok && !proto.Equal(have, req.GetVolume()) {
		return nil, eristatus.Conflict("machine %s already has a different volume %s", req.GetRef().GetId(), name)
	} else if !ok && f.VolumeSlots > 0 && len(disks) >= f.VolumeSlots {
		return nil, eristatus.InsufficientCapacity("machine %s has no free slot for volume %s", req.GetRef().GetId(), name)
	}
	delete(e.unrecorded, name)
	e.volumes[name] = proto.CloneOf(req.GetVolume())
	return answer(f, "AttachVolume", &machinev1alpha1.AttachVolumeResponse{}, nil)
}

func (f *MachineRuntime) DetachVolume(_ context.Context, req *machinev1alpha1.DetachVolumeRequest) (*machinev1alpha1.DetachVolumeResponse, error) {
	if req.GetOrder() == 0 {
		return nil, status.Error(codes.InvalidArgument, "order must not be 0")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	e.volumeOrder = max(e.volumeOrder, req.GetOrder())
	have, ok := e.disks()[req.GetName()]
	if err := e.otherAttachment("volume", req.GetName(), req.GetAttachmentId(), have.GetAttachmentId()); err != nil {
		return nil, err
	}
	if ok && !f.ejected(e, ejectKey("volume", req.GetName()), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "volume %s is being removed; the guest has not ejected it yet; retry", req.GetName())
	}
	delete(e.volumes, req.GetName())
	delete(e.unrecorded, req.GetName())
	return answer(f, "DetachVolume", &machinev1alpha1.DetachVolumeResponse{}, nil)
}

// ejectKey names a device of kind "interface" or "volume" in ejecting.
func ejectKey(kind, name string) string { return kind + "/" + name }

// guestRuns reports whether e has a running guest, which must release a
// hot-unplugged device before it is gone.
func (e *machineEntry) guestRuns(now time.Time) bool {
	e.refresh(now)
	return e.mode == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && e.observed == machinev1alpha1.Power_POWER_ON
}

// ejected requests the removal of device key from e's guest and reports
// whether the guest has released it, so that the device is gone. The
// caller holds f.mu.
func (f *MachineRuntime) ejected(e *machineEntry, key string, now time.Time) bool {
	if !e.guestRuns(now) || (f.EjectDelay <= 0 && !f.NeverEject) {
		delete(e.ejecting, key)
		return true
	}
	since, ok := e.ejecting[key]
	if !ok {
		if e.ejecting == nil {
			e.ejecting = map[string]time.Time{}
		}
		since, e.ejecting[key] = now, now
	}
	if !f.NeverEject && !now.Before(since.Add(f.EjectDelay)) {
		delete(e.ejecting, key)
		return true
	}
	return false
}

// removing reports whether device key of e is still being removed from its
// guest. A device the guest has released meanwhile is removed now. The
// caller holds f.mu.
func (f *MachineRuntime) removing(e *machineEntry, key string, now time.Time) bool {
	if _, ok := e.ejecting[key]; !ok {
		return false
	}
	if !f.ejected(e, key, now) {
		return true
	}
	if kind, name, _ := strings.Cut(key, "/"); kind == "interface" {
		delete(e.interfaces, name)
	} else {
		delete(e.volumes, name)
		delete(e.unrecorded, name)
	}
	return false
}

// disks are the disks that the hypervisor of e has, by the volume's name.
func (e *machineEntry) disks() map[string]*machinev1alpha1.Volume {
	out := maps.Clone(e.volumes)
	maps.Copy(out, e.unrecorded)
	return out
}

// Disks are the serial numbers of the disks that the hypervisor of machine id has, by
// the volume's name, also of those that PlugUnrecorded made. It is safe while the fake
// serves.
func (f *MachineRuntime) Disks(id string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]string{}
	if e, ok := f.machines[id]; ok {
		for name, v := range e.disks() {
			out[name] = v.GetSerial()
		}
	}
	return out
}

// PlugUnrecorded gives the hypervisor of machine id the volume v without the runtime's
// record of it, as an AttachVolume does whose runtime dies in the middle. The hypervisor
// loses it when the machine is powered off. It reports whether the fake has the machine.
// It is safe while the fake serves.
func (f *MachineRuntime) PlugUnrecorded(id string, v *machinev1alpha1.Volume) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if !ok {
		return false
	}
	if e.unrecorded == nil {
		e.unrecorded = map[string]*machinev1alpha1.Volume{}
	}
	e.unrecorded[v.GetName()] = proto.CloneOf(v)
	return true
}

// migrationEndpoint is the endpoint PrepareMigration returns for machine id.
func migrationEndpoint(id string) string { return "fake://" + id }

func (f *MachineRuntime) PrepareMigration(_ context.Context, req *machinev1alpha1.PrepareMigrationRequest) (*machinev1alpha1.PrepareMigrationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if e.mode != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		return nil, eristatus.ModeConflict("machine %s is not a migration target", req.GetRef().GetId())
	}
	if f.link != nil {
		if err := f.prepare(e, req.GetAttemptId()); err != nil {
			return nil, err
		}
	}
	return answer(f, "PrepareMigration", &machinev1alpha1.PrepareMigrationResponse{Endpoint: migrationEndpoint(req.GetRef().GetId())}, nil)
}

// validAttempt checks a migration attempt id: 1 to 64 letters, digits and
// dashes.
func validAttempt(id string) error {
	if id == "" || len(id) > 64 || strings.Trim(id, "-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" {
		return status.Errorf(codes.InvalidArgument, "attempt_id %q must be 1 to 64 letters, digits and dashes", id)
	}
	return nil
}

// attempt returns e's attempt id, checking that it is bound to e and to
// endpoint: nil if the fake has no record of it. The caller holds f.mu.
func (f *MachineRuntime) attempt(e *machineEntry, id, endpoint string) (*migrationAttempt, error) {
	if owner, ok := f.attempts[id]; ok && owner != e.ref.GetId() {
		return nil, eristatus.Conflict("attempt %s is of another machine", id)
	}
	a := e.attempts[id]
	if a != nil && a.status.GetTargetEndpoint() != endpoint {
		return nil, eristatus.Conflict("attempt %s migrates machine %s to another endpoint", id, e.ref.GetId())
	}
	return a, nil
}

// migrationStatus is the status of e's latest migration attempt, nil if
// none.
func (e *machineEntry) migrationStatus() *machinev1alpha1.MigrationStatus {
	if a := e.attempts[e.latest]; a != nil {
		return proto.CloneOf(a.status)
	}
	return nil
}

// Migrate starts the migration attempt attempt_id of an active machine
// (see the ERI's Migrate): a repeated Migrate of an attempt returns its
// status, and one of a cancelled attempt is refused CANCELLED. While an
// attempt runs, a Migrate of another one is CONFLICT.
func (f *MachineRuntime) Migrate(_ context.Context, req *machinev1alpha1.MigrateRequest) (*machinev1alpha1.MigrateResponse, error) {
	if req.GetTargetEndpoint() == "" {
		return nil, status.Error(codes.InvalidArgument, "Migrate needs a target endpoint")
	}
	if err := validAttempt(req.GetAttemptId()); err != nil {
		return nil, err
	}
	f.awaitMigrateGate()
	f.mu.Lock()
	defer f.mu.Unlock()
	resp, err := f.migrate(req)
	return answer(f, "Migrate", resp, err)
}

// migrate is Migrate under f.mu.
func (f *MachineRuntime) migrate(req *machinev1alpha1.MigrateRequest) (*machinev1alpha1.MigrateResponse, error) {
	id := req.GetAttemptId()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	e.refresh(now)
	a, err := f.attempt(e, id, req.GetTargetEndpoint())
	if err != nil {
		return nil, err
	}
	if a != nil {
		if a.status.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
			return nil, eristatus.Cancelled("attempt %s of machine %s was cancelled", id, req.GetRef().GetId())
		}
		return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(a.status)}, nil
	}
	if e.mode != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		return nil, eristatus.ModeConflict("machine %s is not active and cannot be migrated", req.GetRef().GetId())
	}
	if e.terminated {
		// As a real host answers for a machine that does not run.
		return nil, eristatus.Unsupported("machine %s is TERMINATED: there is no guest to migrate", req.GetRef().GetId())
	}
	if e.paused {
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s is PAUSED: a request of its guest is still outstanding", req.GetRef().GetId())
	}
	if latest := e.attempts[e.latest]; latest != nil {
		if latest.running() {
			return nil, eristatus.Conflict("machine %s is already migrating (attempt %s)", req.GetRef().GetId(), e.latest)
		}
	}
	a = &migrationAttempt{
		status: &machinev1alpha1.MigrationStatus{
			Phase:          machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING,
			TargetEndpoint: req.GetTargetEndpoint(),
			AttemptId:      id,
		},
		outcome: MigrationSucceeds,
		settle:  now.Add(f.StateDelay),
	}
	if f.MigrationHook != nil {
		a.outcome = f.MigrationHook(proto.CloneOf(e.ref), req.GetTargetEndpoint())
	}
	if f.link != nil && f.link.serves(req.GetTargetEndpoint()) {
		if a.linked = f.startTransfer(req.GetTargetEndpoint(), id); !a.linked {
			a.outcome, a.refused = MigrationFails, true
		}
	}
	e.attempts[id], e.latest, f.attempts[id] = a, id, e.ref.GetId()
	e.refresh(now)
	return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(a.status)}, nil
}

// CancelMigration cancels the migration attempt attempt_id (see the ERI's
// CancelMigration): an attempt the fake has no record of gets a tombstone,
// a running one stops (at once, or CancelDelay later), and an ended one
// keeps its outcome, which every call returns.
func (f *MachineRuntime) CancelMigration(_ context.Context, req *machinev1alpha1.CancelMigrationRequest) (*machinev1alpha1.CancelMigrationResponse, error) {
	if err := validAttempt(req.GetAttemptId()); err != nil {
		return nil, err
	}
	if req.GetTargetEndpoint() == "" {
		return nil, status.Error(codes.InvalidArgument, "CancelMigration needs the attempt's target endpoint")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	resp, err := f.cancelMigration(req)
	return answer(f, "CancelMigration", resp, err)
}

// cancelMigration is CancelMigration under f.mu.
func (f *MachineRuntime) cancelMigration(req *machinev1alpha1.CancelMigrationRequest) (*machinev1alpha1.CancelMigrationResponse, error) {
	id := req.GetAttemptId()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	e.refresh(now)
	a, err := f.attempt(e, id, req.GetTargetEndpoint())
	if err != nil {
		return nil, err
	}
	switch {
	case a == nil:
		a = &migrationAttempt{status: &machinev1alpha1.MigrationStatus{
			Phase: machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED, TargetEndpoint: req.GetTargetEndpoint(),
			AttemptId: id, Message: msgTombstone,
		}}
		e.attempts[id], f.attempts[id] = a, e.ref.GetId()
	case a.status.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:
		a.status.Phase, a.stopAt = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED, now.Add(f.CancelDelay)
		e.refresh(now)
	}
	return &machinev1alpha1.CancelMigrationResponse{Migration: proto.CloneOf(a.status)}, nil
}

// answer returns resp and err as method's answer, unless DropAnswers asked
// to lose it: the call took effect, and its caller sees UNAVAILABLE. The
// caller holds f.mu.
func answer[T any](f *MachineRuntime, method string, resp *T, err error) (*T, error) {
	if f.drop[method] > 0 {
		f.drop[method]--
		return nil, status.Errorf(codes.Unavailable, "the fake lost the answer of %s", method)
	}
	return resp, err
}

// DroppableAnswers are the methods DropAnswers takes: every unary call that
// changes a machine.
var DroppableAnswers = []string{
	"CreateMachine", "DeleteMachine", "UpdatePower",
	"AttachInterface", "DetachInterface", "AttachVolume", "DetachVolume",
	"PrepareMigration", "Migrate", "CancelMigration", "Promote",
}

// DropAnswers makes the next n calls of method (one of DroppableAnswers, or
// it panics) lose their answers: each takes effect, and its caller sees
// UNAVAILABLE, as one whose response was lost. It is safe while the fake
// the fake serves.
func (f *MachineRuntime) DropAnswers(method string, n int) {
	if !slices.Contains(DroppableAnswers, method) {
		panic("DropAnswers takes " + strings.Join(DroppableAnswers, ", ") + ", not " + method)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drop[method] += n
}

// HoldMigrate holds every Migrate that arrives from now on before it takes
// effect, as a request delayed in flight, until the returned release is
// called: each then takes effect, whether or not its caller still waits.
// It is safe while the fake serves.
func (f *MachineRuntime) HoldMigrate() (release func()) {
	gate := make(chan struct{})
	f.mu.Lock()
	f.migrateGate = gate
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			if f.migrateGate == gate {
				f.migrateGate = nil
			}
			f.mu.Unlock()
			close(gate)
		})
	}
}

// awaitMigrateGate waits for HoldMigrate's release, if a hold is on.
func (f *MachineRuntime) awaitMigrateGate() {
	f.mu.Lock()
	gate := f.migrateGate
	if gate != nil {
		f.held++
	}
	f.mu.Unlock()
	if gate != nil {
		<-gate
		f.mu.Lock()
		f.held--
		f.mu.Unlock()
	}
}

// HeldMigrates is how many Migrate calls HoldMigrate holds now. It is safe
// while the fake serves.
func (f *MachineRuntime) HeldMigrates() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held
}

// AnswersToDrop is how many answers of method DropAnswers has yet to lose.
// It is safe while the fake serves.
func (f *MachineRuntime) AnswersToDrop(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.drop[method]
}

// Promote finalizes a migration on this host, the target: the machine
// becomes ACTIVE and starts. Other machines are untouched; a source on this
// same host becomes stale through the tracker, and is retired by
// DeleteMachine. Promote of an already promoted machine is a no-op, even
// after it was deleted; the response then carries no machine. A fake on a
// MigrationLink promotes as a runtime with paused receive does (see
// promotePaused): it resumes the received guest of the request's attempt
// once.
func (f *MachineRuntime) Promote(_ context.Context, req *machinev1alpha1.PromoteRequest) (*machinev1alpha1.PromoteResponse, error) {
	ref := req.GetRef()
	if err := machineRef(ref); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.link != nil {
		return f.promotePaused(req)
	}
	live := func(id string) (string, int64, bool) {
		e, ok := f.machines[id]
		if !ok {
			return "", 0, false
		}
		return e.ref.GetMachineId(), e.ref.GetEpoch(), true
	}
	mid, epoch, err := holderOf(ref.GetId(), live, f.released)
	if err != nil {
		return nil, err
	}
	if mid != ref.GetMachineId() || epoch != ref.GetEpoch() {
		return nil, eristatus.Conflict("machine %s is %s at epoch %d", ref.GetId(), mid, epoch)
	}
	fault := PromoteNormally
	if e, ok := f.machines[ref.GetId()]; ok {
		if f.PromoteHook != nil {
			fault = f.PromoteHook(proto.CloneOf(ref))
		}
		if fault == PromoteLostBefore {
			e.terminated = true
		}
		if e.terminated {
			return answer(f, "Promote", (*machinev1alpha1.PromoteResponse)(nil),
				eristatus.ExecutionStateLost("machine %s: its VM ended, and its execution state with it", ref.GetId()))
		}
	}
	if err := f.tracker.Promote(mid, epoch); err != nil {
		return nil, err
	}
	f.endStaleConsoles(ref.GetMachineId())
	e, ok := f.machines[ref.GetId()]
	if !ok {
		return &machinev1alpha1.PromoteResponse{}, nil
	}
	now := time.Now()
	if e.mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		e.mode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		e.observed, e.power, e.settle = machinev1alpha1.Power_POWER_UNSPECIFIED, machinev1alpha1.Power_POWER_ON, now.Add(f.StateDelay)
	}
	resp := &machinev1alpha1.PromoteResponse{Machine: f.snapshot(e, now)}
	if fault == PromoteLostAfter {
		e.terminated = true
	}
	return answer(f, "Promote", resp, nil)
}

// SetMigrationHook replaces MigrationHook; it is safe while the fake serves.
func (f *MachineRuntime) SetMigrationHook(hook func(source *machinev1alpha1.MachineRef, targetEndpoint string) MigrationOutcome) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.MigrationHook = hook
}

// SetCreateHook replaces CreateHook; it is safe while the fake serves.
func (f *MachineRuntime) SetCreateHook(hook func(ref *machinev1alpha1.MachineRef) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.CreateHook = hook
}

// SetTerminated makes the machine id TERMINATED, its execution state lost,
// as a host reports a machine whose VM died (a received target's included) (observed power off; it is never powered on again), or,
// false, puts it back: it then reports its requested power at once. It
// reports whether the fake has the machine. It is safe while the fake
// the fake serves.
func (f *MachineRuntime) SetTerminated(id string, terminated bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if !ok {
		return false
	}
	e.terminated = terminated
	if !terminated {
		e.observed = e.power
	}
	return true
}

// HoldRequest leaves a request of the guest of machine id to a volume without
// an answer (hold), or answers it: while it is held, no migration of the
// machine succeeds, and one that failed for it leaves the machine PAUSED until
// it is answered, or the machine powered off. It reports whether the fake has the machine. It is safe
// while the fake serves.
func (f *MachineRuntime) HoldRequest(id string, hold bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[id]
	if ok {
		e.undrained = hold
	}
	return ok
}

// SetDurableWrites says whether the fake reports durable_writes of its
// machines. It does not unless told.
func (f *MachineRuntime) SetDurableWrites(durable bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.durableWrites = durable
}

// SetMigrationGroup reports group as the host's migration group
// (eri.ectobase.dev/migration-group) from now on; an empty group reports
// none. It is safe while the fake serves.
func (f *MachineRuntime) SetMigrationGroup(group string) {
	f.SetCapability("eri.ectobase.dev/migration-group", group)
}

// Restart models a restart of the provider while its machines run on: what
// a provider persists (its machines, and its migration attempts with their
// tombstones and terminal phases) survives it; answers DropAnswers was to lose,
// the guests' pending ejects, and the console sessions do not. It is safe while
// the fake serves.
func (f *MachineRuntime) Restart() {
	f.Identity.Restart()
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.drop)
	for _, e := range f.machines {
		e.ejecting = nil
		e.endConsole(status.Error(codes.Unavailable, "the provider restarted"))
	}
}

// SetPromoteHook replaces PromoteHook; it is safe while the fake serves.
func (f *MachineRuntime) SetPromoteHook(hook func(ref *machinev1alpha1.MachineRef) PromoteFault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.PromoteHook = hook
}
