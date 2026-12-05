// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"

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

// MachineRuntime is a fake MachineRuntime. Its subject is the machine_id and
// its holders are instance ids. Migrations complete instantly.
type MachineRuntime struct {
	machinev1alpha1.UnimplementedMachineRuntimeServer
	Identity

	mu       sync.Mutex
	tracker  *subject.Tracker
	machines map[string]*machineEntry
}

type machineEntry struct {
	create     *machinev1alpha1.CreateMachineRequest
	machine    *machinev1alpha1.Machine
	interfaces map[string]*machinev1alpha1.Interface
	volumes    map[string]*machinev1alpha1.Volume
}

// NewMachineRuntime returns an empty fake MachineRuntime.
func NewMachineRuntime() *MachineRuntime {
	return &MachineRuntime{tracker: subject.NewTracker(subject.NodeTier), Identity: Identity{
		Provider: provider,
		Services: []string{machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName},
	}}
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

// stateFor is the state a machine is in for mode and power.
func stateFor(mode corev1alpha1.GrantMode, power machinev1alpha1.Power) machinev1alpha1.MachineState {
	switch {
	case mode == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		return machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION
	case power == machinev1alpha1.Power_POWER_OFF:
		return machinev1alpha1.MachineState_MACHINE_STATE_STOPPED
	default:
		return machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
	}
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
	f.mu.Lock()
	defer f.mu.Unlock()

	stored, exists := f.machines[ref.GetId()]
	if exists && stored.create.GetRef().GetMachineId() != ref.GetMachineId() {
		return nil, eristatus.Conflict("machine %s already exists for machine_id %s", ref.GetId(), stored.create.GetRef().GetMachineId())
	}
	if err := f.tracker.Acquire(ref.GetMachineId(), ref.GetId(), ref.GetEpoch(), mode); err != nil {
		return nil, err
	}
	if exists {
		if !proto.Equal(stored.create, req) {
			return nil, eristatus.Conflict("machine %s already exists with different content", ref.GetId())
		}
		return &machinev1alpha1.CreateMachineResponse{Machine: proto.CloneOf(stored.machine)}, nil
	}

	e := &machineEntry{
		create: proto.CloneOf(req),
		machine: &machinev1alpha1.Machine{
			Ref:   proto.CloneOf(ref),
			Mode:  req.GetMode(),
			State: stateFor(req.GetMode(), req.GetSpec().GetPower()),
		},
		interfaces: map[string]*machinev1alpha1.Interface{},
		volumes:    map[string]*machinev1alpha1.Volume{},
	}
	for _, i := range req.GetSpec().GetInterfaces() {
		e.interfaces[i.GetName()] = i
	}
	for _, v := range req.GetSpec().GetVolumes() {
		e.volumes[v.GetName()] = v
	}
	if f.machines == nil {
		f.machines = map[string]*machineEntry{}
	}
	f.machines[ref.GetId()] = e
	return &machinev1alpha1.CreateMachineResponse{Machine: proto.CloneOf(e.machine)}, nil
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

func (f *MachineRuntime) DeleteMachine(_ context.Context, req *machinev1alpha1.DeleteMachineRequest) (*machinev1alpha1.DeleteMachineResponse, error) {
	ref := req.GetRef()
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.machines[ref.GetId()]; ok {
		f.tracker.Release(e.create.GetRef().GetMachineId(), ref.GetId())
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
	return &machinev1alpha1.GetMachineResponse{Machine: proto.CloneOf(e.machine)}, nil
}

func (f *MachineRuntime) ListMachines(context.Context, *machinev1alpha1.ListMachinesRequest) (*machinev1alpha1.ListMachinesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &machinev1alpha1.ListMachinesResponse{}
	for _, e := range f.machines {
		resp.Machines = append(resp.Machines, proto.CloneOf(e.machine))
	}
	slices.SortFunc(resp.Machines, func(a, b *machinev1alpha1.Machine) int {
		return strings.Compare(a.GetRef().GetId(), b.GetRef().GetId())
	})
	return resp, nil
}

func (f *MachineRuntime) UpdatePower(_ context.Context, req *machinev1alpha1.UpdatePowerRequest) (*machinev1alpha1.UpdatePowerResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.use(req.GetRef())
	if err != nil {
		return nil, err
	}
	// A migration target keeps AWAITING_MIGRATION until promoted.
	e.machine.State = stateFor(e.machine.GetMode(), req.GetPower())
	return &machinev1alpha1.UpdatePowerResponse{Machine: proto.CloneOf(e.machine)}, nil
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
	delete(e.volumes, req.GetName())
	return &machinev1alpha1.DetachVolumeResponse{}, nil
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
	if e.machine.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		return nil, eristatus.ModeConflict("machine %s is not a migration target", req.GetRef().GetId())
	}
	return &machinev1alpha1.PrepareMigrationResponse{Endpoint: migrationEndpoint(req.GetRef().GetId())}, nil
}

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
	if e.machine.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		return nil, eristatus.ModeConflict("machine %s is not active and cannot be migrated", req.GetRef().GetId())
	}
	if m := e.machine.GetMigration(); m != nil {
		if m.GetTargetEndpoint() != req.GetTargetEndpoint() {
			return nil, eristatus.Conflict("machine %s is already migrating to %s", req.GetRef().GetId(), m.GetTargetEndpoint())
		}
		return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(m)}, nil
	}
	e.machine.Migration = &machinev1alpha1.MigrationStatus{
		Phase:          machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED,
		TargetEndpoint: req.GetTargetEndpoint(),
	}
	return &machinev1alpha1.MigrateResponse{Migration: proto.CloneOf(e.machine.Migration)}, nil
}

func (f *MachineRuntime) Promote(_ context.Context, req *machinev1alpha1.PromoteRequest) (*machinev1alpha1.PromoteResponse, error) {
	ref := req.GetRef()
	if err := machineRef(ref); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.machines[ref.GetId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "machine %s not found", ref.GetId())
	}
	if have := e.create.GetRef(); have.GetMachineId() != ref.GetMachineId() || have.GetEpoch() != ref.GetEpoch() {
		return nil, eristatus.Conflict("machine %s is %s at epoch %d", ref.GetId(), have.GetMachineId(), have.GetEpoch())
	}
	if err := f.tracker.Promote(ref.GetMachineId(), ref.GetEpoch()); err != nil {
		return nil, err
	}
	if e.machine.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET {
		e.machine.Mode = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		e.machine.State = machinev1alpha1.MachineState_MACHINE_STATE_RUNNING
		// The machine now runs on the target: every older active machine
		// of this subject has handed over.
		for _, src := range f.machines {
			if src.create.GetRef().GetMachineId() == ref.GetMachineId() &&
				src.create.GetRef().GetEpoch() < ref.GetEpoch() &&
				src.machine.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
				src.machine.State = machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED
			}
		}
	}
	return &machinev1alpha1.PromoteResponse{Machine: proto.CloneOf(e.machine)}, nil
}

// Exec echoes stdin back as stdout.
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
	_, ok := f.machines[start.GetRef().GetId()]
	f.mu.Unlock()
	if !ok {
		return status.Errorf(codes.NotFound, "machine %s not found", start.GetRef().GetId())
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
