// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"errors"
	"io"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

func TestMachineRuntimeConformance(t *testing.T) {
	conn := fake.Serve(t, fake.NewMachineRuntime().Register)
	conformance.MachineRuntime(t, func(*testing.T) grpc.ClientConnInterface { return conn })
}

func newMachineClient(t *testing.T) machinev1alpha1.MachineRuntimeClient {
	return machinev1alpha1.NewMachineRuntimeClient(fake.Serve(t, fake.NewMachineRuntime().Register))
}

func createMachine(id, machineID string, epoch int64, mode corev1alpha1.GrantMode, power machinev1alpha1.Power) *machinev1alpha1.CreateMachineRequest {
	return &machinev1alpha1.CreateMachineRequest{
		Ref:  &machinev1alpha1.MachineRef{Id: id, MachineId: machineID, Epoch: epoch},
		Mode: mode,
		Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 500}, Power: power},
	}
}

func TestMachineRuntimeRejectsUnspecifiedMode(t *testing.T) {
	_, err := newMachineClient(t).CreateMachine(t.Context(), createMachine("a", "m", 1, corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED, machinev1alpha1.Power_POWER_ON))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateMachine with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}

func TestMachineRuntimeCreateStates(t *testing.T) {
	c := newMachineClient(t)
	for _, tc := range []struct {
		id    string
		epoch int64
		mode  corev1alpha1.GrantMode
		power machinev1alpha1.Power
		want  machinev1alpha1.MachineState
	}{
		{"unset", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, machinev1alpha1.Power_POWER_UNSPECIFIED, machinev1alpha1.MachineState_MACHINE_STATE_RUNNING},
		{"on", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, machinev1alpha1.Power_POWER_ON, machinev1alpha1.MachineState_MACHINE_STATE_RUNNING},
		{"off", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, machinev1alpha1.Power_POWER_OFF, machinev1alpha1.MachineState_MACHINE_STATE_STOPPED},
	} {
		resp, err := c.CreateMachine(t.Context(), createMachine(tc.id, "m-"+tc.id, tc.epoch, tc.mode, tc.power))
		if err != nil {
			t.Fatalf("%s: %v", tc.id, err)
		}
		if got := resp.GetMachine().GetState(); got != tc.want {
			t.Fatalf("%s: state %v, want %v", tc.id, got, tc.want)
		}
	}
	resp, err := c.CreateMachine(t.Context(), createMachine("target", "m-on", 2, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, machinev1alpha1.Power_POWER_ON))
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		t.Fatalf("target state %v, want AWAITING_MIGRATION", got)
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

func TestMachineRuntimeMigration(t *testing.T) {
	const active, target = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	c := newMachineClient(t)
	src := createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	dst := createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
	for _, req := range []*machinev1alpha1.CreateMachineRequest{src, dst} {
		if _, err := c.CreateMachine(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	prep, err := c.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: dst.GetRef()})
	if err != nil || prep.GetEndpoint() != "fake://dst" {
		t.Fatalf("PrepareMigration = %v, %v; want fake://dst", prep, err)
	}
	_, err = c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: dst.GetRef(), TargetEndpoint: "fake://src"})
	if eristatus.Reason(err) != eristatus.ReasonModeConflict {
		t.Fatalf("Migrate of a target: got %v, want MODE_CONFLICT", err)
	}
	_, err = c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef()})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Migrate with no endpoint: got %v, want InvalidArgument", err)
	}
	mig, err := c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: prep.GetEndpoint()})
	if err != nil || mig.GetMigration().GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("Migrate = %v, %v; want SUCCEEDED at once", mig, err)
	}
	_, err = c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: "fake://elsewhere"})
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("Migrate to a second endpoint: got %v, want CONFLICT", err)
	}
	if _, err := c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "src"})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetMachine().GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		t.Fatalf("source after Promote is %v, want TERMINATED", got.GetMachine().GetState())
	}
	got, err = c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "dst"})
	if err != nil {
		t.Fatal(err)
	}
	if m := got.GetMachine(); m.GetMode() != active || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		t.Fatalf("target after Promote is %v/%v, want ACTIVE/RUNNING", m.GetMode(), m.GetState())
	}
}

func TestMachineRuntimePromoteAfterSourceDeleted(t *testing.T) {
	const active, target = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	c := newMachineClient(t)
	src := createMachine("src", "m", 1, active, machinev1alpha1.Power_POWER_ON)
	dst := createMachine("dst", "m", 2, target, machinev1alpha1.Power_POWER_ON)
	for _, req := range []*machinev1alpha1.CreateMachineRequest{src, dst} {
		if _, err := c.CreateMachine(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: src.GetRef()}); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: "dst"})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetMachine().GetState() != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		t.Fatalf("target after its source is deleted is %v, want AWAITING_MIGRATION", got.GetMachine().GetState())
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
}

func TestMachineRuntimeHotplugConflict(t *testing.T) {
	c := newMachineClient(t)
	req := createMachine("a", "m", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, machinev1alpha1.Power_POWER_ON)
	if _, err := c.CreateMachine(t.Context(), req); err != nil {
		t.Fatal(err)
	}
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
	_, err := c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: &machinev1alpha1.Volume{Name: "root", Bus: "virtio"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: req.GetRef(), Volume: &machinev1alpha1.Volume{Name: "root", Bus: "scsi"}})
	if eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Fatalf("re-attaching root differently: got %v, want CONFLICT", err)
	}
}

func TestMachineRuntimeExec(t *testing.T) {
	c := newMachineClient(t)
	if _, err := c.CreateMachine(t.Context(), createMachine("a", "m", 1, corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, machinev1alpha1.Power_POWER_ON)); err != nil {
		t.Fatal(err)
	}

	stream, err := c.Exec(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&machinev1alpha1.ExecRequest{Input: &machinev1alpha1.ExecRequest_Start{Start: &machinev1alpha1.ExecStart{Ref: &machinev1alpha1.MachineRef{Id: "a", MachineId: "m", Epoch: 1}}}}); err != nil {
		t.Fatal(err)
	}
	for _, in := range []string{"hello", "world"} {
		if err := stream.Send(&machinev1alpha1.ExecRequest{Input: &machinev1alpha1.ExecRequest_Stdin{Stdin: []byte(in)}}); err != nil {
			t.Fatal(err)
		}
		out, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if string(out.GetStdout()) != in {
			t.Fatalf("Exec echoed %q, want %q", out.GetStdout(), in)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("after CloseSend: got %v, want EOF", err)
	}

	stream, err = c.Exec(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&machinev1alpha1.ExecRequest{Input: &machinev1alpha1.ExecRequest_Start{Start: &machinev1alpha1.ExecStart{Ref: &machinev1alpha1.MachineRef{Id: "unknown", MachineId: "m", Epoch: 1}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.NotFound {
		t.Fatalf("Exec of an unknown machine: got %v, want NotFound", err)
	}
}
