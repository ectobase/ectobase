// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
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
type MachineRuntime struct {
	machinev1alpha1.UnimplementedMachineRuntimeServer
	Identity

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
	// CreateHook, when set, is asked before CreateMachine creates a new
	// machine: an error it returns is the answer, and nothing is created or
	// acquired. A repeated CreateMachine of an existing machine never asks
	// it. It is called with the fake's lock held, so it must not call the
	// fake. Set it before the fake serves, or through SetCreateHook.
	CreateHook func(ref *machinev1alpha1.MachineRef) error

	mu       sync.Mutex
	tracker  *subject.Tracker
	machines map[string]*machineEntry
	released map[string]released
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
	interfaces      map[string]*machinev1alpha1.Interface
	volumes         map[string]*machinev1alpha1.Volume
	// ejecting holds the devices being removed from a running guest, keyed
	// by ejectKey, with the time of their first Detach.
	ejecting map[string]time.Time

	migration        *machinev1alpha1.MigrationStatus
	migrationOutcome MigrationOutcome
	migrationSettle  time.Time

	// terminated reports the machine TERMINATED, as a host reports one whose
	// VM died (SetTerminated).
	terminated bool
}

// NewMachineRuntime returns an empty fake MachineRuntime.
func NewMachineRuntime() *MachineRuntime {
	return &MachineRuntime{
		tracker:  subject.NewTracker(subject.NodeTier),
		machines: map[string]*machineEntry{},
		released: map[string]released{},
		Identity: Identity{
			Provider: provider,
			Services: []string{machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName},
			Capabilities: map[string]string{
				"eri.ectobase.dev/live-migration": "true",
				// Every fake host is in one migration group unless a test
				// says otherwise (SetMigrationGroup).
				"eri.ectobase.dev/migration-group": "fake",
				// The fake consumes tap devices and native "fake" volume connections.
				"eri.ectobase.dev/device-kinds":   corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String(),
				"eri.ectobase.dev/volume-drivers": "fake",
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
}

// refresh advances e's asynchronous state to now.
func (e *machineEntry) refresh(now time.Time) {
	if e.mode == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && e.observed != e.power && !now.Before(e.settle) {
		e.observed = e.power
	}
	if m := e.migration; m.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING && !now.Before(e.migrationSettle) {
		switch e.migrationOutcome {
		case MigrationSucceeds:
			// The Machine runs on the target now: the hypervisor stops the
			// source, as a real one does once the transfer completes.
			m.Phase = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED
			e.power, e.observed = machinev1alpha1.Power_POWER_OFF, machinev1alpha1.Power_POWER_OFF
		case MigrationFails:
			m.Phase, m.Message = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED, "the fake's migration hook failed the migration"
		case MigrationNeverFinishes:
		}
	}
}

// snapshot returns e as the host observes it now.
func (e *machineEntry) snapshot(now time.Time) *machinev1alpha1.Machine {
	e.refresh(now)
	m := &machinev1alpha1.Machine{
		Ref:       proto.CloneOf(e.ref),
		Mode:      e.mode,
		Migration: proto.CloneOf(e.migration),
		Power:     e.observed,
	}
	switch {
	case e.terminated && e.mode == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		m.State, m.Power = machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED, machinev1alpha1.Power_POWER_OFF
	case e.mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION
	case e.observed == machinev1alpha1.Power_POWER_ON:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
	case e.observed == machinev1alpha1.Power_POWER_OFF:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_STOPPED
	default:
		m.State = machinev1alpha1.MachineState_MACHINE_STATE_PENDING
	}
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
	if exists {
		// The tracker has checked epoch and mode; power, interfaces and
		// volumes are not part of the identity (ERI spec §7.6).
		if !proto.Equal(stored.resources, req.GetSpec().GetResources()) || !bytes.Equal(stored.ignition, req.GetSpec().GetIgnition()) {
			return nil, eristatus.Conflict("machine %s already exists with different resources or ignition", ref.GetId())
		}
		return &machinev1alpha1.CreateMachineResponse{Machine: stored.snapshot(now)}, nil
	}

	e := &machineEntry{
		ref:        proto.CloneOf(ref),
		mode:       req.GetMode(),
		resources:  proto.CloneOf(req.GetSpec().GetResources()),
		ignition:   bytes.Clone(req.GetSpec().GetIgnition()),
		interfaces: map[string]*machinev1alpha1.Interface{},
		volumes:    map[string]*machinev1alpha1.Volume{},
	}
	f.setPower(e, req.GetSpec().GetPower(), now)
	for _, i := range req.GetSpec().GetInterfaces() {
		e.interfaces[i.GetName()] = proto.CloneOf(i)
	}
	for _, v := range req.GetSpec().GetVolumes() {
		e.volumes[v.GetName()] = proto.CloneOf(v)
	}
	f.machines[ref.GetId()] = e
	return &machinev1alpha1.CreateMachineResponse{Machine: e.snapshot(now)}, nil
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
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.machines[ref.GetId()]; ok {
		f.tracker.Release(e.ref.GetMachineId(), ref.GetId())
		f.released[ref.GetId()] = released{subject: e.ref.GetMachineId(), epoch: e.ref.GetEpoch()}
		delete(f.machines, ref.GetId())
	} else if ref.GetMachineId() != "" {
		f.tracker.Release(ref.GetMachineId(), ref.GetId())
	}
	return &machinev1alpha1.DeleteMachineResponse{}, nil
}

func (f *MachineRuntime) GetMachine(_ context.Context, req *machinev1alpha1.GetMachineRequest) (*machinev1alpha1.GetMachineResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[req.GetId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "machine %s not found", req.GetId())
	}
	return &machinev1alpha1.GetMachineResponse{Machine: e.snapshot(time.Now())}, nil
}

func (f *MachineRuntime) ListMachines(context.Context, *machinev1alpha1.ListMachinesRequest) (*machinev1alpha1.ListMachinesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	resp := &machinev1alpha1.ListMachinesResponse{}
	for _, e := range f.machines {
		resp.Machines = append(resp.Machines, e.snapshot(now))
	}
	slices.SortFunc(resp.Machines, func(a, b *machinev1alpha1.Machine) int {
		return strings.Compare(a.GetRef().GetId(), b.GetRef().GetId())
	})
	return resp, nil
}

func (f *MachineRuntime) UpdatePower(_ context.Context, req *machinev1alpha1.UpdatePowerRequest) (*machinev1alpha1.UpdatePowerResponse, error) {
	if err := validPower(req.GetPower()); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	// A migration target keeps AWAITING_MIGRATION until promoted.
	now := time.Now()
	if e.terminated && req.GetPower() == machinev1alpha1.Power_POWER_ON {
		// As a real host refuses it: a VM that died is never started again.
		return nil, status.Errorf(codes.FailedPrecondition, "machine %s is TERMINATED: its VM ended, and the fake never starts it again", e.ref.GetId())
	}
	f.setPower(e, req.GetPower(), now)
	return &machinev1alpha1.UpdatePowerResponse{Machine: e.snapshot(now)}, nil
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
	if f.removing(e, ejectKey("interface", name), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "interface %s is still being removed; retry", name)
	}
	if have, ok := e.interfaces[name]; ok && !proto.Equal(have, req.GetInterface()) {
		return nil, eristatus.Conflict("machine %s already has a different interface %s", req.GetRef().GetId(), name)
	}
	e.interfaces[name] = proto.CloneOf(req.GetInterface())
	return &machinev1alpha1.AttachInterfaceResponse{}, nil
}

func (f *MachineRuntime) DetachInterface(_ context.Context, req *machinev1alpha1.DetachInterfaceRequest) (*machinev1alpha1.DetachInterfaceResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if _, ok := e.interfaces[req.GetName()]; ok && !f.ejected(e, ejectKey("interface", req.GetName()), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "interface %s is being removed; the guest has not ejected it yet; retry", req.GetName())
	}
	delete(e.interfaces, req.GetName())
	return &machinev1alpha1.DetachInterfaceResponse{}, nil
}

func (f *MachineRuntime) AttachVolume(_ context.Context, req *machinev1alpha1.AttachVolumeRequest) (*machinev1alpha1.AttachVolumeResponse, error) {
	name := req.GetVolume().GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume needs a name")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if f.removing(e, ejectKey("volume", name), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "volume %s is still being removed; retry", name)
	}
	if have, ok := e.volumes[name]; ok && !proto.Equal(have, req.GetVolume()) {
		return nil, eristatus.Conflict("machine %s already has a different volume %s", req.GetRef().GetId(), name)
	}
	e.volumes[name] = proto.CloneOf(req.GetVolume())
	return &machinev1alpha1.AttachVolumeResponse{}, nil
}

func (f *MachineRuntime) DetachVolume(_ context.Context, req *machinev1alpha1.DetachVolumeRequest) (*machinev1alpha1.DetachVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if _, ok := e.volumes[req.GetName()]; ok && !f.ejected(e, ejectKey("volume", req.GetName()), time.Now()) {
		return nil, status.Errorf(codes.Unavailable, "volume %s is being removed; the guest has not ejected it yet; retry", req.GetName())
	}
	delete(e.volumes, req.GetName())
	return &machinev1alpha1.DetachVolumeResponse{}, nil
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
	}
	return false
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
	return &machinev1alpha1.PrepareMigrationResponse{Endpoint: migrationEndpoint(req.GetRef().GetId())}, nil
}

// Migrate starts a migration of an active machine. While one runs, a
// repeated Migrate to its endpoint returns its status and one to another
// endpoint is CONFLICT. A terminal phase allows a new migration, except that
// a repeated Migrate to the endpoint a migration SUCCEEDED to returns that
// status rather than transfer the machine again.
func (f *MachineRuntime) Migrate(_ context.Context, req *machinev1alpha1.MigrateRequest) (*machinev1alpha1.MigrateResponse, error) {
	if req.GetTargetEndpoint() == "" {
		return nil, status.Error(codes.InvalidArgument, "Migrate needs a target endpoint")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	if e.mode != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		return nil, eristatus.ModeConflict("machine %s is not active and cannot be migrated", req.GetRef().GetId())
	}
	if e.terminated {
		// As a real host answers for a machine that does not run.
		return nil, eristatus.Unsupported("machine %s is TERMINATED: there is no guest to migrate", req.GetRef().GetId())
	}
	now := time.Now()
	e.refresh(now)
	if m := e.migration; m != nil {
		sameEndpoint := m.GetTargetEndpoint() == req.GetTargetEndpoint()
		switch m.GetPhase() {
		case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:
			if !sameEndpoint {
				return nil, eristatus.Conflict("machine %s is already migrating to %s", req.GetRef().GetId(), m.GetTargetEndpoint())
			}
			return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(m)}, nil
		case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
			if sameEndpoint {
				return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(m)}, nil
			}
		}
	}
	e.migration = &machinev1alpha1.MigrationStatus{
		Phase:          machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING,
		TargetEndpoint: req.GetTargetEndpoint(),
	}
	e.migrationOutcome, e.migrationSettle = MigrationSucceeds, now.Add(f.StateDelay)
	if f.MigrationHook != nil {
		e.migrationOutcome = f.MigrationHook(proto.CloneOf(e.ref), req.GetTargetEndpoint())
	}
	e.refresh(now)
	return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(e.migration)}, nil
}

// CancelMigration stops a running migration of the source machine: it
// becomes CANCELLED and the machine keeps running. It is idempotent, and a
// no-op when the machine has no running migration.
func (f *MachineRuntime) CancelMigration(_ context.Context, req *machinev1alpha1.CancelMigrationRequest) (*machinev1alpha1.CancelMigrationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	e.refresh(time.Now())
	if m := e.migration; m.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
		m.Phase, m.Message = machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED, "cancelled by CancelMigration"
	}
	return &machinev1alpha1.CancelMigrationResponse{Migration: cmp.Or(proto.CloneOf(e.migration), &machinev1alpha1.MigrationStatus{})}, nil
}

// Promote finalizes a migration on this host, the target: the machine
// becomes ACTIVE and starts. Other machines are untouched; a source on this
// same host becomes stale through the tracker, and is retired by
// DeleteMachine. Promote of an already promoted machine is a no-op, even
// after it was deleted; the response then carries no machine.
func (f *MachineRuntime) Promote(_ context.Context, req *machinev1alpha1.PromoteRequest) (*machinev1alpha1.PromoteResponse, error) {
	ref := req.GetRef()
	if err := machineRef(ref); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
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
	if err := f.tracker.Promote(mid, epoch); err != nil {
		return nil, err
	}
	e, ok := f.machines[ref.GetId()]
	if !ok {
		return &machinev1alpha1.PromoteResponse{}, nil
	}
	now := time.Now()
	if e.mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		e.mode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		e.observed, e.power, e.settle = machinev1alpha1.Power_POWER_UNSPECIFIED, machinev1alpha1.Power_POWER_ON, now.Add(f.StateDelay)
	}
	return &machinev1alpha1.PromoteResponse{Machine: e.snapshot(now)}, nil
}

// Exec echoes stdin back as stdout. The machine it names is epoch-checked
// like any other use.
func (f *MachineRuntime) Exec(stream grpc.BidiStreamingServer[machinev1alpha1.ExecRequest, machinev1alpha1.ExecResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil {
		return status.Error(codes.InvalidArgument, "the first Exec message must be start")
	}
	f.mu.Lock()
	_, err = f.use(start.GetRef())
	f.mu.Unlock()
	if err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if msg.GetStart() != nil {
			return status.Error(codes.InvalidArgument, "start may only be the first Exec message")
		}
		if err := stream.Send(&machinev1alpha1.ExecResponse{Stdout: msg.GetStdin()}); err != nil {
			return err
		}
	}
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

// SetTerminated makes the machine id TERMINATED, as a host reports a machine
// whose VM died (observed power off; it is never powered on again), or,
// false, puts it back: it then reports its requested power at once. It
// reports whether the fake has the machine. It is safe while the fake
// serves.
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

// SetMigrationGroup reports group as the host's migration group
// (eri.ectobase.dev/migration-group) from now on; an empty group reports
// none. It is safe while the fake serves.
func (f *MachineRuntime) SetMigrationGroup(group string) {
	f.SetCapability("eri.ectobase.dev/migration-group", group)
}
