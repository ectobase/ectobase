// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validMachine() *Machine {
	return &Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "web-0", Namespace: "default"},
		Spec: MachineSpec{
			Interfaces: []MachineInterface{
				{Name: "eth0", Attachment: NetworkAttachmentSource{ClassName: "evpn"}},
			},
			Volumes: []MachineVolume{
				{Name: "root", VolumeRef: &LocalObjectReference{Name: "web-0-root"}},
				{Name: "scratch", EmptyDisk: &EmptyDiskSource{}},
			},
		},
	}
}

func TestValidateMachine(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(m *Machine)
		wantErr string // substring of the aggregated error; empty means valid
	}{
		{name: "valid", mutate: func(*Machine) {}},
		{
			name:    "duplicate interface",
			mutate:  func(m *Machine) { m.Spec.Interfaces = append(m.Spec.Interfaces, m.Spec.Interfaces[0]) },
			wantErr: "spec.interfaces[1].name: Duplicate value",
		},
		{
			name:    "invalid interface name",
			mutate:  func(m *Machine) { m.Spec.Interfaces[0].Name = "Eth_0" },
			wantErr: "spec.interfaces[0].name: Invalid value",
		},
		{
			name:    "missing className",
			mutate:  func(m *Machine) { m.Spec.Interfaces[0].Attachment.ClassName = "" },
			wantErr: "spec.interfaces[0].attachment.className: Required value",
		},
		{
			name:    "className not a label",
			mutate:  func(m *Machine) { m.Spec.Interfaces[0].Attachment.ClassName = "evpn.ectobase.dev" },
			wantErr: "spec.interfaces[0].attachment.className: Invalid value",
		},
		{
			name:    "duplicate volume",
			mutate:  func(m *Machine) { m.Spec.Volumes = append(m.Spec.Volumes, m.Spec.Volumes[0]) },
			wantErr: "spec.volumes[2].name: Duplicate value",
		},
		{
			name:    "volume without source",
			mutate:  func(m *Machine) { m.Spec.Volumes[0].VolumeRef = nil },
			wantErr: "spec.volumes[0]: Required value",
		},
		{
			name:    "volume with both sources",
			mutate:  func(m *Machine) { m.Spec.Volumes[0].EmptyDisk = &EmptyDiskSource{} },
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name:    "volumeRef without name",
			mutate:  func(m *Machine) { m.Spec.Volumes[0].VolumeRef.Name = "" },
			wantErr: "spec.volumes[0].volumeRef.name: Required value",
		},
		{
			name:    "derived object name too long",
			mutate:  func(m *Machine) { m.Name = strings.Repeat("a", 230) },
			wantErr: "spec.interfaces[0].name: Too long",
		},
		{
			name:   "interface and volume may share a name",
			mutate: func(m *Machine) { m.Spec.Volumes[0].Name = "eth0" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := validMachine()
			tt.mutate(m)
			for op, errs := range map[string]error{
				"create": m.Validate(context.Background()).ToAggregate(),
				"update": m.ValidateUpdate(context.Background(), validMachine()).ToAggregate(),
			} {
				if tt.wantErr == "" {
					if errs != nil {
						t.Fatalf("%s: unexpected error: %v", op, errs)
					}
					continue
				}
				if errs == nil || !strings.Contains(errs.Error(), tt.wantErr) {
					t.Fatalf("%s: want error containing %q, got %v", op, tt.wantErr, errs)
				}
			}
		})
	}
}
