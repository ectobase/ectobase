// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

const (
	// migrationTimeout bounds how long the migration flow waits for Migrate
	// to report SUCCEEDED.
	migrationTimeout = 5 * time.Minute
	// migrationPoll is the GetMachine polling interval during a migration.
	migrationPoll = 100 * time.Millisecond
)

// MachineRuntime checks a MachineRuntime endpoint against ERI spec §3.
func MachineRuntime(t *testing.T, dial Dialer) {
	sd := machinev1alpha1.File_ectobase_eri_machine_v1alpha1_machine_proto.Services().ByName("MachineRuntime")
	Identity(t, dial, string(sd.FullName()))

	const (
		active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
		target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	)
	client := func(t *testing.T) machinev1alpha1.MachineRuntimeClient {
		return machinev1alpha1.NewMachineRuntimeClient(dial(t))
	}

	t.Run("CreateMachine is idempotent", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		req := createMachineReq(unique("m"), mid, 1, active)
		first, err := c.CreateMachine(t.Context(), req)
		expectOK(t, err, "CreateMachine")
		if first.GetMachine().GetRef().GetId() != req.GetRef().GetId() {
			t.Fatalf("CreateMachine returned machine %v, want id %s", first.GetMachine().GetRef(), req.GetRef().GetId())
		}
		if got := first.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING &&
			got != machinev1alpha1.MachineState_MACHINE_STATE_PENDING {
			t.Fatalf("an ACTIVE machine powered on is %v, want RUNNING or PENDING", got)
		}
		second, err := c.CreateMachine(t.Context(), req)
		expectOK(t, err, "repeated CreateMachine")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated CreateMachine returned %v, want the first response %v", second, first)
		}
	})

	t.Run("CreateMachine with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		c, id, mid := client(t), unique("m"), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(id, mid, 1, active))
		expectOK(t, err, "CreateMachine")
		_, err = c.CreateMachine(t.Context(), createMachineReq(id, mid, 2, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("CreateMachine with the same id and a different spec is CONFLICT", func(t *testing.T) {
		c := client(t)
		req := createMachineReq(unique("m"), unique("machine"), 1, active)
		_, err := c.CreateMachine(t.Context(), req)
		expectOK(t, err, "CreateMachine")
		changed := proto.Clone(req).(*machinev1alpha1.CreateMachineRequest)
		changed.Spec.Resources.MemoryBytes *= 2
		_, err = c.CreateMachine(t.Context(), changed)
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("CreateMachine of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 1, active))
		expectOK(t, err, "CreateMachine")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 1, active))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("CreateMachine below the active epoch is STALE_EPOCH", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 1, active))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded machine's UpdatePower is STALE_EPOCH", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		old := createMachineReq(unique("m"), mid, 1, active)
		_, err := c.CreateMachine(t.Context(), old)
		expectOK(t, err, "CreateMachine at epoch 1")
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: old.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower before supersede")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: old.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a superseded machine's hot-plug is STALE_EPOCH", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		old := createMachineReq(unique("m"), mid, 1, active)
		_, err := c.CreateMachine(t.Context(), old)
		expectOK(t, err, "CreateMachine at epoch 1")
		iface := &machinev1alpha1.Interface{Name: "eth1", Model: "virtio", Device: &corev1alpha1.NetworkDevice{
			Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-conf"}}}}
		vol := &machinev1alpha1.Volume{Name: "data", Bus: "virtio", Device: &corev1alpha1.VolumeDevice{
			Kind: &corev1alpha1.VolumeDevice_EmptyDisk{EmptyDisk: &corev1alpha1.EmptyDisk{SizeBytes: 1 << 20}}}}
		for range 2 {
			_, err = c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: old.GetRef(), Interface: iface})
			expectOK(t, err, "AttachInterface (idempotent)")
			_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: old.GetRef(), Volume: vol})
			expectOK(t, err, "AttachVolume (idempotent)")
		}
		for range 2 {
			_, err = c.DetachInterface(t.Context(), &machinev1alpha1.DetachInterfaceRequest{Ref: old.GetRef(), Name: iface.GetName()})
			expectOK(t, err, "DetachInterface (idempotent)")
			_, err = c.DetachVolume(t.Context(), &machinev1alpha1.DetachVolumeRequest{Ref: old.GetRef(), Name: vol.GetName()})
			expectOK(t, err, "DetachVolume (idempotent)")
		}
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		_, err = c.AttachInterface(t.Context(), &machinev1alpha1.AttachInterfaceRequest{Ref: old.GetRef(), Interface: iface})
		expectReason(t, err, eristatus.ReasonStaleEpoch)
		_, err = c.AttachVolume(t.Context(), &machinev1alpha1.AttachVolumeRequest{Ref: old.GetRef(), Volume: vol})
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET at the active epoch is MODE_CONFLICT", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine active at epoch 2")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, target))
		expectReason(t, err, eristatus.ReasonModeConflict)
	})

	t.Run("a MIGRATION_TARGET below the active epoch is STALE_EPOCH", func(t *testing.T) {
		// Rule 2 (staleness) is checked before rule 6 (target placement).
		c, mid := client(t), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine active at epoch 2")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 1, target))
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	t.Run("a MIGRATION_TARGET with no local holder is admitted", func(t *testing.T) {
		// ERI spec §7.3: a node sees only its own holders, so the target of a
		// cross-host migration arrives on a host with no active holder.
		_, err := client(t).CreateMachine(t.Context(), createMachineReq(unique("m"), unique("machine"), 2, target))
		expectOK(t, err, "CreateMachine target with no local holder")
	})

	t.Run("a second MIGRATION_TARGET is CONFLICT", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		_, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 1, active))
		expectOK(t, err, "CreateMachine active")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, target))
		expectOK(t, err, "CreateMachine target")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 3, target))
		expectReason(t, err, eristatus.ReasonConflict)
	})

	t.Run("dual-hold: the active machine stays usable while a target exists", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		src := createMachineReq(unique("m"), mid, 1, active)
		_, err := c.CreateMachine(t.Context(), src)
		expectOK(t, err, "CreateMachine active")
		dst, err := c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, target))
		expectOK(t, err, "CreateMachine target")
		if got := dst.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
			t.Fatalf("a MIGRATION_TARGET machine is %v, want AWAITING_MIGRATION", got)
		}
		resp, err := c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_OFF})
		expectOK(t, err, "UpdatePower of the active machine while a target exists")
		if got := resp.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_STOPPED {
			t.Fatalf("after POWER_OFF the machine is %v, want STOPPED", got)
		}
		resp, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectOK(t, err, "UpdatePower back on")
		if got := resp.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING &&
			got != machinev1alpha1.MachineState_MACHINE_STATE_PENDING {
			t.Fatalf("after POWER_ON the machine is %v, want RUNNING or PENDING", got)
		}
	})

	t.Run("PrepareMigration of an ACTIVE machine is MODE_CONFLICT", func(t *testing.T) {
		c := client(t)
		src := createMachineReq(unique("m"), unique("machine"), 1, active)
		_, err := c.CreateMachine(t.Context(), src)
		expectOK(t, err, "CreateMachine active")
		_, err = c.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: src.GetRef()})
		expectReason(t, err, eristatus.ReasonModeConflict)
	})

	t.Run("migration flow: prepare, migrate, promote, then the source is stale", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		src := createMachineReq(unique("m"), mid, 1, active)
		dst := createMachineReq(unique("m"), mid, 2, target)
		_, err := c.CreateMachine(t.Context(), src)
		expectOK(t, err, "CreateMachine source")
		_, err = c.CreateMachine(t.Context(), dst)
		expectOK(t, err, "CreateMachine target")

		prep, err := c.PrepareMigration(t.Context(), &machinev1alpha1.PrepareMigrationRequest{Ref: dst.GetRef()})
		expectOK(t, err, "PrepareMigration")
		if prep.GetEndpoint() == "" {
			t.Fatal("PrepareMigration must return the target's endpoint")
		}
		migrate := &machinev1alpha1.MigrateRequest{Ref: src.GetRef(), TargetEndpoint: prep.GetEndpoint()}
		_, err = c.Migrate(t.Context(), migrate)
		expectOK(t, err, "Migrate")
		_, err = c.Migrate(t.Context(), migrate)
		expectOK(t, err, "repeated Migrate (idempotent)")

		deadline := time.Now().Add(migrationTimeout)
		for {
			got, err := c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: src.GetRef().GetId()})
			expectOK(t, err, "GetMachine of the source")
			mig := got.GetMachine().GetMigration()
			if mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
				if mig.GetTargetEndpoint() != prep.GetEndpoint() {
					t.Fatalf("migration target endpoint = %q, want %q", mig.GetTargetEndpoint(), prep.GetEndpoint())
				}
				break
			}
			if mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED {
				t.Fatalf("migration failed: %s", mig.GetMessage())
			}
			if time.Now().After(deadline) {
				t.Fatalf("migration did not succeed within %v; last status %v", migrationTimeout, mig)
			}
			select {
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			case <-time.After(migrationPoll):
			}
		}

		promoted, err := c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
		expectOK(t, err, "Promote")
		if got := promoted.GetMachine().GetMode(); got != active {
			t.Fatalf("a promoted machine's mode is %v, want %v", got, active)
		}
		if got := promoted.GetMachine().GetState(); got != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
			t.Fatalf("a promoted machine is %v, want RUNNING", got)
		}
		_, err = c.Promote(t.Context(), &machinev1alpha1.PromoteRequest{Ref: dst.GetRef()})
		expectOK(t, err, "repeated Promote (no-op)")

		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: src.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectReason(t, err, eristatus.ReasonStaleEpoch)
		_, err = c.UpdatePower(t.Context(), &machinev1alpha1.UpdatePowerRequest{Ref: dst.GetRef(), Power: machinev1alpha1.Power_POWER_ON})
		expectOK(t, err, "UpdatePower of the promoted machine")
		_, err = c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: src.GetRef()})
		expectOK(t, err, "DeleteMachine of the stale source")
	})

	t.Run("GetMachine of an unknown id is NotFound", func(t *testing.T) {
		_, err := client(t).GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: unique("m")})
		expectCode(t, err, codes.NotFound, "GetMachine of an unknown id")
	})

	t.Run("ListMachines includes created machines", func(t *testing.T) {
		c := client(t)
		want := map[string]bool{}
		for range 2 {
			req := createMachineReq(unique("m"), unique("machine"), 1, active)
			_, err := c.CreateMachine(t.Context(), req)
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

	t.Run("DeleteMachine always succeeds", func(t *testing.T) {
		c, mid := client(t), unique("machine")
		_, err := c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: unique("m"), MachineId: unique("machine"), Epoch: 1}})
		expectOK(t, err, "DeleteMachine of an unknown id")

		old := createMachineReq(unique("m"), mid, 1, active)
		_, err = c.CreateMachine(t.Context(), old)
		expectOK(t, err, "CreateMachine at epoch 1")
		_, err = c.CreateMachine(t.Context(), createMachineReq(unique("m"), mid, 2, active))
		expectOK(t, err, "CreateMachine at epoch 2")
		for range 2 {
			_, err = c.DeleteMachine(t.Context(), &machinev1alpha1.DeleteMachineRequest{Ref: old.GetRef()})
			expectOK(t, err, "DeleteMachine of a superseded machine")
		}
		_, err = c.GetMachine(t.Context(), &machinev1alpha1.GetMachineRequest{Id: old.GetRef().GetId()})
		expectCode(t, err, codes.NotFound, "GetMachine after DeleteMachine")
		_, err = c.CreateMachine(t.Context(), old)
		expectReason(t, err, eristatus.ReasonStaleEpoch)
	})

	noFenceVerbs(t, sd)
}

func createMachineReq(id, machineID string, epoch int64, mode corev1alpha1.GrantMode) *machinev1alpha1.CreateMachineRequest {
	return &machinev1alpha1.CreateMachineRequest{
		Ref:  &machinev1alpha1.MachineRef{Id: id, MachineId: machineID, Epoch: epoch},
		Mode: mode,
		Spec: &machinev1alpha1.MachineSpec{
			Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 256 << 20},
			Power:     machinev1alpha1.Power_POWER_ON,
		},
	}
}
