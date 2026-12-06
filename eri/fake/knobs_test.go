// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// Every fake host reports one migration group by default, so fake hosts are
// compatible; a spec builds an incompatible host by giving it another group
// while it serves.
func TestMachineRuntimeReportsAMigrationGroup(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := identityv1alpha1.NewIdentityClient(fake.Serve(t, f.Register))
	caps := func() map[string]string {
		info, err := c.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		if err != nil {
			t.Fatalf("GetInfo: %v", err)
		}
		return info.GetCapabilities()
	}
	if got := caps()["eri.ectobase.dev/live-migration"]; got != "true" {
		t.Errorf("live-migration = %q, want true", got)
	}
	if got := caps()["eri.ectobase.dev/migration-group"]; got != "fake" {
		t.Errorf("migration-group = %q, want the default fake", got)
	}
	f.SetMigrationGroup("rack-b")
	if got := caps()["eri.ectobase.dev/migration-group"]; got != "rack-b" {
		t.Errorf("migration-group after SetMigrationGroup = %q, want rack-b", got)
	}
	f.SetMigrationGroup("")
	if got, ok := caps()["eri.ectobase.dev/migration-group"]; ok {
		t.Errorf("migration-group after clearing it = %q, want none", got)
	}
}

// The hook can change while the fake serves, as a golden spec fails the
// migrations of one shared host for a while.
func TestSetMigrationHookWhileServing(t *testing.T) {
	f := fake.NewMachineRuntime()
	c := machinev1alpha1.NewMachineRuntimeClient(fake.Serve(t, f.Register))
	ref := &machinev1alpha1.MachineRef{Id: "src", MachineId: "m", Epoch: 1}
	if _, err := c.CreateMachine(t.Context(), &machinev1alpha1.CreateMachineRequest{
		Ref: ref, Mode: active,
		Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
	}); err != nil {
		t.Fatalf("CreateMachine: %v", err)
	}
	f.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationFails })
	resp, err := c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: "fake://dst"})
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if got := resp.GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED {
		t.Fatalf("phase = %v, want FAILED from the hook set while serving", got)
	}
	f.SetMigrationHook(nil)
	resp, err = c.Migrate(t.Context(), &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: "fake://dst"})
	if err != nil {
		t.Fatalf("Migrate again: %v", err)
	}
	if got := resp.GetMigration().GetPhase(); got != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		t.Fatalf("phase = %v, want SUCCEEDED once the hook is cleared", got)
	}
}
