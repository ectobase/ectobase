// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/eri/capability"
)

func expectErr(t *testing.T, errs field.ErrorList, want string) {
	t.Helper()
	agg := errs.ToAggregate()
	if want == "" {
		if agg != nil {
			t.Fatalf("unexpected error: %v", agg)
		}
		return
	}
	if agg == nil || !strings.Contains(agg.Error(), want) {
		t.Fatalf("want error containing %q, got %v", want, agg)
	}
}

func TestValidateMachineClass(t *testing.T) {
	valid := func() *MachineClass {
		return &MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			}},
		}
	}
	tests := []struct {
		name    string
		mutate  func(*MachineClass)
		wantErr string
	}{
		{name: "valid", mutate: func(*MachineClass) {}},
		{
			name:    "missing cpu",
			mutate:  func(c *MachineClass) { delete(c.Spec.Resources, corev1.ResourceCPU) },
			wantErr: "spec.resources[cpu]: Required value",
		},
		{
			name:    "zero memory",
			mutate:  func(c *MachineClass) { c.Spec.Resources[corev1.ResourceMemory] = resource.MustParse("0") },
			wantErr: "spec.resources[memory]: Invalid value",
		},
		{
			name:   "explicit FenceAndRecover",
			mutate: func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{Policy: RecoveryPolicyFenceAndRecover} },
		},
		{name: "Wait", mutate: func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{Policy: RecoveryPolicyWait} }},
		{name: "Manual", mutate: func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{Policy: RecoveryPolicyManual} }},
		{name: "recovery without a policy", mutate: func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{} }},
		{
			name:    "unknown policy",
			mutate:  func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{Policy: "Pray"} },
			wantErr: "spec.recovery.policy: Unsupported value",
		},
		{
			name: "live and offline",
			mutate: func(c *MachineClass) {
				c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeLive, MigrationModeOffline}}
			},
		},
		{name: "offline only", mutate: func(c *MachineClass) {
			c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeOffline}}
		}},
		{name: "delegated", mutate: func(c *MachineClass) { c.Spec.Recovery = &MachineClassRecovery{Delegated: true} }},
		{name: "delegated, with a policy, offline only", mutate: func(c *MachineClass) {
			c.Spec.Recovery = &MachineClassRecovery{Delegated: true, Policy: RecoveryPolicyWait}
			c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeOffline}}
		}},
		{
			name: "delegated and live",
			mutate: func(c *MachineClass) {
				c.Spec.Recovery = &MachineClassRecovery{Delegated: true}
				c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeOffline, MigrationModeLive}}
			},
			wantErr: "spec.migration.modes: Forbidden",
		},
		{name: "never migrates", mutate: func(c *MachineClass) { c.Spec.Migration = &MachineClassMigration{} }},
		{
			name: "Auto is no class mode",
			mutate: func(c *MachineClass) {
				c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeAuto}}
			},
			wantErr: "spec.migration.modes[0]: Unsupported value",
		},
		{
			name: "a mode twice",
			mutate: func(c *MachineClass) {
				c.Spec.Migration = &MachineClassMigration{Modes: []MigrationMode{MigrationModeLive, MigrationModeLive}}
			},
			wantErr: "spec.migration.modes[1]: Duplicate value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := valid()
			tt.mutate(c)
			expectErr(t, c.Validate(context.Background()), tt.wantErr)
			expectErr(t, c.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
	}
}

func TestValidateCellClasses(t *testing.T) {
	valid := func() *ComputeCell {
		return &ComputeCell{
			ObjectMeta: metav1.ObjectMeta{Name: "cell-a"},
			Spec:       ComputeCellSpec{Lifecycle: CellActive},
			Status: ComputeCellStatus{Classes: []CellClassStatus{
				{Name: "small", Allocatable: 3, Allocated: 1},
			}},
		}
	}
	tests := []struct {
		name    string
		mutate  func(*ComputeCell)
		wantErr string
	}{
		{name: "valid", mutate: func(*ComputeCell) {}},
		{
			name:    "duplicate class",
			mutate:  func(p *ComputeCell) { p.Status.Classes = append(p.Status.Classes, p.Status.Classes[0]) },
			wantErr: "status.classes[1].name: Duplicate value",
		},
		{
			name:    "missing class name",
			mutate:  func(p *ComputeCell) { p.Status.Classes[0].Name = "" },
			wantErr: "status.classes[0].name: Required value",
		},
		{
			name:    "negative allocatable",
			mutate:  func(p *ComputeCell) { p.Status.Classes[0].Allocatable = -1 },
			wantErr: "status.classes[0].allocatable: Invalid value",
		},
		{
			name:    "negative allocated",
			mutate:  func(p *ComputeCell) { p.Status.Classes[0].Allocated = -1 },
			wantErr: "status.classes[0].allocated: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := valid()
			tt.mutate(p)
			expectErr(t, p.Validate(context.Background()), tt.wantErr)
			expectErr(t, p.ValidateUpdate(context.Background(), valid()), tt.wantErr)
		})
	}
}

func TestValidateCellNetworkProfiles(t *testing.T) {
	profile := func() CellNetworkProfile {
		return CellNetworkProfile{Plugins: []CellNetworkPlugin{{Name: "evpn.ectobase.dev", DeviceKinds: []DeviceKind{"TAP"},
			Attributes: map[string]NetworkPluginAttribute{"evpn.ectobase.dev/fabric": {String: ptr.To("default")}}}}}
	}
	for name, tc := range map[string]struct {
		mutate  func(p *CellNetworkProfile)
		wantErr string
	}{
		"valid":     {mutate: func(*CellNetworkProfile) {}},
		"duplicate": {mutate: func(p *CellNetworkProfile) { p.Plugins = append(p.Plugins, p.Plugins[0]) }, wantErr: "status.networkProfiles[0].plugins[1].name: Duplicate value"},
		"bad name":  {mutate: func(p *CellNetworkProfile) { p.Plugins[0].Name = "Evpn" }, wantErr: "status.networkProfiles[0].plugins[0].name: Invalid value"},
		"no value": {mutate: func(p *CellNetworkProfile) {
			p.Plugins[0].Attributes["evpn.ectobase.dev/fabric"] = NetworkPluginAttribute{}
		}, wantErr: "exactly one of string, int, bool or version"},
		"unknown kind":   {mutate: func(p *CellNetworkProfile) { p.Plugins[0].DeviceKinds = []DeviceKind{"tap"} }, wantErr: "status.networkProfiles[0].plugins[0].deviceKinds[0]: Unsupported value"},
		"duplicate kind": {mutate: func(p *CellNetworkProfile) { p.Plugins[0].DeviceKinds = []DeviceKind{"TAP", "TAP"} }, wantErr: "status.networkProfiles[0].plugins[0].deviceKinds[1]: Duplicate value"},
		"too many attributes": {mutate: func(p *CellNetworkProfile) {
			for i := range capability.MaxAttributes {
				p.Plugins[0].Attributes[fmt.Sprintf("a%d", i)] = NetworkPluginAttribute{Bool: ptr.To(true)}
			}
		}, wantErr: "status.networkProfiles[0].plugins[0].attributes: Too many: 33: must have at most 32 items"},
		"string too long": {mutate: func(p *CellNetworkProfile) {
			p.Plugins[0].Attributes["evpn.ectobase.dev/fabric"] = NetworkPluginAttribute{String: ptr.To(strings.Repeat("x", capability.MaxValueLength+1))}
		}, wantErr: "status.networkProfiles[0].plugins[0].attributes[evpn.ectobase.dev/fabric].string: Too long"},
	} {
		t.Run(name, func(t *testing.T) {
			p := profile()
			tc.mutate(&p)
			mp := &ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a"}, Spec: ComputeCellSpec{Lifecycle: CellActive}, Status: ComputeCellStatus{NetworkProfiles: []CellNetworkProfile{p}}}
			errs := mp.Validate(context.Background()).ToAggregate()
			if tc.wantErr == "" && errs != nil || tc.wantErr != "" && (errs == nil || !strings.Contains(errs.Error(), tc.wantErr)) {
				t.Fatalf("%v, want %q", errs, tc.wantErr)
			}
		})
	}
}
