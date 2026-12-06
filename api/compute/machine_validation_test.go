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
			MachineClassRef: LocalObjectReference{Name: "small"},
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
			name: "two volumes naming one Volume",
			mutate: func(m *Machine) {
				m.Spec.Volumes = append(m.Spec.Volumes, MachineVolume{Name: "again", VolumeRef: &LocalObjectReference{Name: "web-0-root"}})
			},
			wantErr: "spec.volumes[2].volumeRef.name: Duplicate value",
		},
		{
			name: "volumes naming different Volumes",
			mutate: func(m *Machine) {
				m.Spec.Volumes = append(m.Spec.Volumes, MachineVolume{Name: "data", VolumeRef: &LocalObjectReference{Name: "web-0-data"}})
			},
		},
		{
			name:   "interface and volume may share a name",
			mutate: func(m *Machine) { m.Spec.Volumes[1].Name = "eth0" },
		},
		{
			name:    "missing machineClassRef",
			mutate:  func(m *Machine) { m.Spec.MachineClassRef.Name = "" },
			wantErr: "spec.machineClassRef.name: Required value",
		},
		{
			name: "invalid machinePoolSelector",
			mutate: func(m *Machine) {
				m.Spec.MachinePoolSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "zone", Operator: "Bogus"},
				}}
			},
			wantErr: "spec.machinePoolSelector.matchExpressions[0].operator",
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

func TestValidateMachineName(t *testing.T) {
	m := &Machine{}
	for _, tc := range []struct {
		name   string
		prefix bool
		valid  bool
	}{
		{name: strings.Repeat("a", 63), valid: true},
		{name: strings.Repeat("a", 64), valid: false},
		{name: "web.0", valid: false},
		{name: "web-", prefix: true, valid: true},
	} {
		errs := m.ValidateName(tc.name, tc.prefix)
		if (len(errs) == 0) != tc.valid {
			t.Errorf("ValidateName(%q, prefix=%v) = %v, want valid=%v", tc.name, tc.prefix, errs, tc.valid)
		}
	}
}

func TestValidateMachineUpdateKeepsTheBootVolume(t *testing.T) {
	tests := []struct {
		name    string
		old     func(m *Machine)
		mutate  func(m *Machine)
		wantErr string // substring of the aggregated error; empty means valid
	}{
		{name: "unchanged", mutate: func(*Machine) {}},
		{
			name:   "a later volume removed",
			mutate: func(m *Machine) { m.Spec.Volumes = m.Spec.Volumes[:1] },
		},
		{
			name: "a later volume added",
			mutate: func(m *Machine) {
				m.Spec.Volumes = append(m.Spec.Volumes, MachineVolume{Name: "data", VolumeRef: &LocalObjectReference{Name: "web-0-data"}})
			},
		},
		{
			name:    "the boot volume removed",
			mutate:  func(m *Machine) { m.Spec.Volumes = m.Spec.Volumes[1:] },
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name:    "the only volume removed",
			old:     func(m *Machine) { m.Spec.Volumes = m.Spec.Volumes[:1] },
			mutate:  func(m *Machine) { m.Spec.Volumes = nil },
			wantErr: "spec.volumes: Forbidden",
		},
		{
			name: "the boot volume reordered",
			mutate: func(m *Machine) {
				m.Spec.Volumes[0], m.Spec.Volumes[1] = m.Spec.Volumes[1], m.Spec.Volumes[0]
			},
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name:    "the boot volume renamed",
			mutate:  func(m *Machine) { m.Spec.Volumes[0].Name = "boot" },
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name:    "the boot volume naming another Volume",
			mutate:  func(m *Machine) { m.Spec.Volumes[0].VolumeRef.Name = "web-0-other" },
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name: "the boot volume's source replaced",
			mutate: func(m *Machine) {
				m.Spec.Volumes[0].VolumeRef, m.Spec.Volumes[0].EmptyDisk = nil, &EmptyDiskSource{}
			},
			wantErr: "spec.volumes[0]: Forbidden",
		},
		{
			name:   "a boot volume added to a Machine that had none",
			old:    func(m *Machine) { m.Spec.Volumes = nil },
			mutate: func(*Machine) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old := validMachine()
			if tt.old != nil {
				tt.old(old)
			}
			m := validMachine()
			tt.mutate(m)
			errs := m.ValidateUpdate(context.Background(), old).ToAggregate()
			if tt.wantErr == "" {
				if errs != nil {
					t.Fatalf("unexpected error: %v", errs)
				}
				return
			}
			if errs == nil || !strings.Contains(errs.Error(), tt.wantErr) {
				t.Fatalf("want error containing %q, got %v", tt.wantErr, errs)
			}
		})
	}
}

func TestValidateMachineUpdateNeverLowersTheEpoch(t *testing.T) {
	tests := []struct {
		name     string
		old, new int64
		wantErr  string
	}{
		{name: "unchanged", old: 2, new: 2},
		{name: "initialised", old: 0, new: 1},
		{name: "advanced", old: 2, new: 3},
		{name: "lowered", old: 3, new: 2, wantErr: "status.epoch: Invalid value"},
		{name: "dropped", old: 3, new: 0, wantErr: "status.epoch: Invalid value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old, m := validMachine(), validMachine()
			old.Status.Epoch, m.Status.Epoch = tt.old, tt.new
			errs := m.ValidateUpdate(context.Background(), old).ToAggregate()
			if tt.wantErr == "" {
				if errs != nil {
					t.Fatalf("unexpected error: %v", errs)
				}
				return
			}
			if errs == nil || !strings.Contains(errs.Error(), tt.wantErr) {
				t.Fatalf("want error containing %q, got %v", tt.wantErr, errs)
			}
		})
	}
}
