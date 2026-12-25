// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"errors"
	"fmt"
	"math"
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
		// B7.4b review, I6: an instance's NICs are bounded, so is its allocation entry.
		{
			name: "17 interfaces",
			mutate: func(m *Machine) {
				for i := 1; i <= MaxMachineInterfaces; i++ {
					m.Spec.Interfaces = append(m.Spec.Interfaces, MachineInterface{Name: fmt.Sprintf("eth%d", i), Attachment: NetworkAttachmentSource{ClassName: "evpn"}})
				}
			},
			wantErr: "spec.interfaces: Too many",
		},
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
			name: "invalid cellSelector",
			mutate: func(m *Machine) {
				m.Spec.CellSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "zone", Operator: "Bogus"},
				}}
			},
			wantErr: "spec.cellSelector.matchExpressions[0].operator",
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

func TestValidateMachineMigrationStatus(t *testing.T) {
	now := metav1.Now()
	attempt := func(phase MigrationPhase, target int64) *MachineMigrationStatus {
		return &MachineMigrationStatus{
			TargetEpoch: target, LastAttemptEpoch: target, SourceEpoch: 2, Phase: phase,
			Mode: MigrationModeLive, Trigger: MigrationTriggerManual, StartTime: &now,
		}
	}
	with := func(st *MachineMigrationStatus, mutate func(*MachineMigrationStatus)) *MachineMigrationStatus {
		mutate(st)
		return st
	}
	tests := []struct {
		name    string
		epoch   int64
		st      *MachineMigrationStatus
		wantErr string
	}{
		{name: "none", epoch: 2},
		{name: "preparing above the epoch", epoch: 2, st: attempt(MigrationPhasePreparing, 3)},
		{name: "migrating past burned epochs", epoch: 2, st: attempt(MigrationPhaseMigrating, 5)},
		{name: "rolling back before the advance", epoch: 2, st: attempt(MigrationPhaseRollingBack, 3)},
		{name: "offline, stopping", epoch: 2, st: with(attempt(MigrationPhaseStopping, 3), func(s *MachineMigrationStatus) { s.Mode = MigrationModeOffline })},
		{name: "switching over before the advance", epoch: 2, st: attempt(MigrationPhaseSwitchingOver, 3)},
		{name: "switching over after the advance", epoch: 3, st: attempt(MigrationPhaseSwitchingOver, 3)},
		{
			name: "preparing at the epoch", epoch: 3, st: attempt(MigrationPhasePreparing, 3),
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{
			name: "rolling back after the advance", epoch: 3, st: attempt(MigrationPhaseRollingBack, 3),
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{
			name: "switching over below the epoch", epoch: 4, st: attempt(MigrationPhaseSwitchingOver, 3),
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{
			name: "last attempt below the target", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.LastAttemptEpoch = 2 }),
			wantErr: "status.migration.lastAttemptEpoch: Invalid value",
		},
		{
			name: "unknown phase", epoch: 2, st: attempt("Wandering", 3),
			wantErr: "status.migration.phase: Unsupported value",
		},
		{
			name: "Auto is no chosen mode", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.Mode = MigrationModeAuto }),
			wantErr: "status.migration.mode: Unsupported value",
		},
		{
			name: "no mode", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.Mode = "" }),
			wantErr: "status.migration.mode: Required value",
		},
		{
			name: "unknown trigger", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.Trigger = "Rebalance" }),
			wantErr: "status.migration.trigger: Unsupported value",
		},
		{
			name: "no trigger", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.Trigger = "" }),
			wantErr: "status.migration.trigger: Required value",
		},
		{
			name: "ended, keeping its counters", epoch: 3,
			st: &MachineMigrationStatus{LastAttemptEpoch: 4, SourceEpoch: 3, LiveAttempts: 2, TargetTimedOut: true, EndTime: &now},
		},
		{
			name: "offline, stopping, with its reason", epoch: 2,
			st: with(attempt(MigrationPhaseStopping, 3), func(s *MachineMigrationStatus) {
				s.Mode, s.OfflineReason = MigrationModeOffline, "live refused: class c does not allow Live"
			}),
		},
		{
			name: "live, with an offline reason", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.OfflineReason = "live refused: class c does not allow Live" }),
			wantErr: "status.migration.offlineReason: Invalid value",
		},
		{
			name: "ended with an offline reason", epoch: 3, st: &MachineMigrationStatus{LastAttemptEpoch: 4, OfflineReason: "live refused: class c does not allow Live"},
			wantErr: "status.migration.offlineReason: Invalid value",
		},
		{
			name: "ended with a target", epoch: 3, st: &MachineMigrationStatus{TargetEpoch: 4, LastAttemptEpoch: 4},
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{
			name: "negative live attempts", epoch: 3, st: &MachineMigrationStatus{LastAttemptEpoch: 4, LiveAttempts: -1},
			wantErr: "status.migration.liveAttempts: Invalid value",
		},
		{
			name: "with its hints", epoch: 2,
			st: with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.TargetHost, s.TargetCell = "host-9", "pool-b" }),
		},
		{
			name: "a target host that is not a label", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.TargetHost = "host.example" }),
			wantErr: "status.migration.targetHost: Invalid value",
		},
		{
			name: "a target pool that is not a label", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.TargetCell = "Pool_B" }),
			wantErr: "status.migration.targetCell: Invalid value",
		},
		{
			name: "rolling back, waiting for the source's outcome", epoch: 2,
			st: with(attempt(MigrationPhaseRollingBack, 3), func(s *MachineMigrationStatus) {
				s.HandedOff, s.AttemptID = "fake://web.e3", "0b7e4f2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
			}),
		},
		{
			name: "handed off without its attempt id", epoch: 2,
			st:      with(attempt(MigrationPhaseRollingBack, 3), func(s *MachineMigrationStatus) { s.HandedOff = "fake://web.e3" }),
			wantErr: "status.migration.attemptID: Required value",
		},
		{
			name: "an attempt id that is not one", epoch: 2,
			st:      with(attempt(MigrationPhasePreparing, 3), func(s *MachineMigrationStatus) { s.AttemptID = "a/b" }),
			wantErr: "status.migration.attemptID: Invalid value",
		},
		{
			name: "an offline attempt with an attempt id", epoch: 2,
			st: with(attempt(MigrationPhaseStopping, 3), func(s *MachineMigrationStatus) {
				s.Mode, s.AttemptID = MigrationModeOffline, "a1"
			}),
			wantErr: "status.migration.attemptID: Invalid value",
		},
		{
			name: "ended with an attempt id", epoch: 3, st: &MachineMigrationStatus{LastAttemptEpoch: 4, AttemptID: "a1"},
			wantErr: "status.migration.attemptID: Invalid value",
		},
		{
			name: "an offline attempt handed off", epoch: 2,
			st: with(attempt(MigrationPhaseStopping, 3), func(s *MachineMigrationStatus) {
				s.Mode, s.HandedOff = MigrationModeOffline, "fake://web.e3"
			}),
			wantErr: "status.migration.handedOff: Invalid value",
		},
		{
			name: "ended, handed off", epoch: 3, st: &MachineMigrationStatus{LastAttemptEpoch: 4, HandedOff: "fake://web.e4"},
			wantErr: "status.migration.handedOff: Invalid value",
		},
		{
			name: "rolling back from a lost target", epoch: 2,
			st: with(attempt(MigrationPhaseRollingBack, 3), func(s *MachineMigrationStatus) { s.TargetLost = true }),
		},
		{
			name: "ended, its target lost", epoch: 3, st: &MachineMigrationStatus{LastAttemptEpoch: 4, TargetLost: true},
			wantErr: "status.migration.targetLost: Invalid value",
		},
		{
			name: "switching over with durable writes", epoch: 3,
			st: with(attempt(MigrationPhaseSwitchingOver, 3), func(s *MachineMigrationStatus) { s.DurableWrites = true }),
		},
		{
			name: "durable writes before the switch-over", epoch: 2,
			st:      with(attempt(MigrationPhaseMigrating, 3), func(s *MachineMigrationStatus) { s.DurableWrites = true }),
			wantErr: "status.migration.durableWrites: Invalid value",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := validMachine()
			m.Status.Epoch, m.Status.Migration = tt.epoch, tt.st
			old := validMachine()
			old.Status.Epoch = tt.epoch
			expectErr(t, m.Validate(context.Background()), tt.wantErr)
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

func TestValidateMachineUpdateNeverLowersTheLastAttemptEpoch(t *testing.T) {
	ended := func(last int64) *MachineMigrationStatus { return &MachineMigrationStatus{LastAttemptEpoch: last} }
	tests := []struct {
		name     string
		old, new *MachineMigrationStatus
		wantErr  string
	}{
		{name: "first attempt", old: nil, new: ended(2)},
		{name: "unchanged", old: ended(2), new: ended(2)},
		{name: "raised", old: ended(2), new: ended(4)},
		{name: "lowered", old: ended(4), new: ended(3), wantErr: "status.migration.lastAttemptEpoch: Invalid value"},
		{name: "dropped", old: ended(4), new: nil, wantErr: "status.migration.lastAttemptEpoch: Invalid value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old, m := validMachine(), validMachine()
			old.Status.Epoch, m.Status.Epoch = 1, 1
			old.Status.Migration, m.Status.Migration = tt.old, tt.new
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

// TestValidateMachineRelease: a release is of the current epoch, and stays until
// the next one begins.
func TestValidateMachineRelease(t *testing.T) {
	since := metav1.Unix(100, 0)
	release := func(epoch int64, reason MachineReleaseReason) *MachineRelease {
		return &MachineRelease{Epoch: epoch, Reason: reason, Since: since}
	}
	for _, tt := range []struct {
		name     string
		from, to int64
		old, new *MachineRelease
		wantErr  string
	}{
		{name: "begins", from: 2, to: 2, new: release(2, ReleaseReasonMigration)},
		{name: "kept", from: 2, to: 2, old: release(2, ReleaseReasonMigration), new: release(2, ReleaseReasonMigration)},
		{name: "ends with its epoch", from: 2, to: 3, old: release(2, ReleaseReasonMigration)},
		{name: "taken back", from: 2, to: 2, old: release(2, ReleaseReasonMigration), wantErr: "status.release: Forbidden"},
		{name: "another reason", from: 2, to: 2, old: release(2, ReleaseReasonMigration), new: release(2, ReleaseReasonDeleted), wantErr: "status.release: Forbidden"},
		{name: "kept beyond its epoch", from: 2, to: 3, old: release(2, ReleaseReasonMigration), new: release(2, ReleaseReasonMigration), wantErr: "status.release.epoch: Invalid value"},
		{name: "an unknown reason", from: 2, to: 2, new: release(2, "Bored"), wantErr: "status.release.reason: Unsupported value"},
		{name: "without its time", from: 2, to: 2, new: &MachineRelease{Epoch: 2, Reason: ReleaseReasonDeleted}, wantErr: "status.release.since: Required value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, m := validMachine(), validMachine()
			old.Status.Epoch, m.Status.Epoch = tt.from, tt.to
			old.Status.Release, m.Status.Release = tt.old, tt.new
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

func TestValidateMachineAnnotations(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		wantErr     string
	}{
		{name: "none"},
		{name: "unrelated", annotations: map[string]string{"example.com/note": "anything at all"}},
		{
			name: "a full migrate request",
			annotations: map[string]string{
				AnnotationMigrate: "2", AnnotationMigrateMode: "Live", AnnotationMigrateHost: "host-9", AnnotationMigrateCell: "pool-b",
			},
		},
		{name: "Offline", annotations: map[string]string{AnnotationMigrate: "1", AnnotationMigrateMode: "Offline"}},
		{name: "Auto", annotations: map[string]string{AnnotationMigrate: "12", AnnotationMigrateMode: "Auto"}},
		{name: "a recover request", annotations: map[string]string{AnnotationRecover: "3"}},
		{name: "migrate zero", annotations: map[string]string{AnnotationMigrate: "0"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate leading zero", annotations: map[string]string{AnnotationMigrate: "02"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate negative", annotations: map[string]string{AnnotationMigrate: "-2"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate signed", annotations: map[string]string{AnnotationMigrate: "+2"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate not a number", annotations: map[string]string{AnnotationMigrate: "now"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate empty", annotations: map[string]string{AnnotationMigrate: ""}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate beyond int64", annotations: map[string]string{AnnotationMigrate: "9223372036854775808"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate]: Invalid value"},
		{name: "migrate at int64's max", annotations: map[string]string{AnnotationMigrate: "9223372036854775807"}},
		{name: "unknown mode", annotations: map[string]string{AnnotationMigrate: "2", AnnotationMigrateMode: "live"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-mode]: Unsupported value"},
		{name: "empty mode", annotations: map[string]string{AnnotationMigrateMode: ""}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-mode]: Unsupported value"},
		{name: "host not a label", annotations: map[string]string{AnnotationMigrate: "2", AnnotationMigrateHost: "host.example"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-host]: Invalid value"},
		{name: "host upper case", annotations: map[string]string{AnnotationMigrateHost: "Host-9"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-host]: Invalid value"},
		{name: "empty host", annotations: map[string]string{AnnotationMigrateHost: ""}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-host]: Invalid value"},
		{name: "pool not a label", annotations: map[string]string{AnnotationMigrateCell: "pool_b"}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-cell]: Invalid value"},
		{name: "pool longer than a label", annotations: map[string]string{AnnotationMigrateCell: strings.Repeat("p", 64)}, wantErr: "metadata.annotations[compute.ectobase.dev/migrate-cell]: Invalid value"},
		{name: "recover zero", annotations: map[string]string{AnnotationRecover: "0"}, wantErr: "metadata.annotations[compute.ectobase.dev/recover]: Invalid value"},
		{name: "recover leading zero", annotations: map[string]string{AnnotationRecover: "03"}, wantErr: "metadata.annotations[compute.ectobase.dev/recover]: Invalid value"},
		{name: "recover not a number", annotations: map[string]string{AnnotationRecover: "yes"}, wantErr: "metadata.annotations[compute.ectobase.dev/recover]: Invalid value"},
		{name: "reschedule, any text", annotations: map[string]string{AnnotationReschedule: "power cut, 2nd try"}},
		{name: "reschedule empty", annotations: map[string]string{AnnotationReschedule: ""}, wantErr: "metadata.annotations[compute.ectobase.dev/reschedule]: Required value"},
		{name: "reschedule too long", annotations: map[string]string{AnnotationReschedule: strings.Repeat("x", 254)}, wantErr: "metadata.annotations[compute.ectobase.dev/reschedule]: Too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := validMachine()
			m.Annotations = tt.annotations
			expectErr(t, m.Validate(context.Background()), tt.wantErr)
			expectErr(t, m.ValidateUpdate(context.Background(), validMachine()), tt.wantErr)
		})
	}
}

func TestValidateMachineUpdateStartsAnAttemptPastBurnedEpochs(t *testing.T) {
	start := func(target, last int64) *MachineMigrationStatus {
		return &MachineMigrationStatus{
			TargetEpoch: target, LastAttemptEpoch: last, SourceEpoch: 2, Phase: MigrationPhasePreparing,
			Mode: MigrationModeLive, Trigger: MigrationTriggerManual,
		}
	}
	ended := func(last int64) *MachineMigrationStatus {
		return &MachineMigrationStatus{LastAttemptEpoch: last, SourceEpoch: 2}
	}
	tests := []struct {
		name     string
		old, new *MachineMigrationStatus
		wantErr  string
	}{
		{name: "a first attempt", old: nil, new: start(3, 3)},
		{name: "past the burned epochs", old: ended(4), new: start(5, 5)},
		{
			name: "at the last burned epoch", old: ended(4), new: start(4, 4),
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{
			name: "below the last burned epoch, keeping it", old: ended(4), new: start(3, 4),
			wantErr: "status.migration.targetEpoch: Invalid value",
		},
		{name: "an attempt in progress keeps its target", old: start(3, 4), new: start(3, 4)},
		{name: "an ended attempt", old: start(3, 3), new: ended(3)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old, m := validMachine(), validMachine()
			old.Status.Epoch, m.Status.Epoch = 2, 2
			old.Status.Migration, m.Status.Migration = tt.old, tt.new
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

func TestValidateMachineUpdateKeepsEachInterfacesClass(t *testing.T) {
	old := validMachine()
	m := validMachine()
	m.Spec.Interfaces[0].Attachment.ClassName = "routed"
	errs := m.ValidateUpdate(context.Background(), old).ToAggregate()
	if errs == nil || !strings.Contains(errs.Error(), "spec.interfaces[0].attachment.className: Invalid value") || !strings.Contains(errs.Error(), "immutable") {
		t.Fatalf("changing eth0's class: %v", errs)
	}

	added := validMachine()
	added.Spec.Interfaces = []MachineInterface{{Name: "eth1", Attachment: NetworkAttachmentSource{ClassName: "routed"}}}
	if errs := added.ValidateUpdate(context.Background(), old); len(errs) != 0 {
		t.Fatalf("removing eth0 and adding eth1 of another class: %v", errs)
	}

	// Removing eth0 and adding it back with another class in one update is
	// a class change: the name is what keeps the class.
	readded := validMachine()
	readded.Spec.Interfaces = []MachineInterface{
		{Name: "eth1", Attachment: NetworkAttachmentSource{ClassName: "evpn"}},
		{Name: "eth0", Attachment: NetworkAttachmentSource{ClassName: "routed"}},
	}
	errs = readded.ValidateUpdate(context.Background(), old).ToAggregate()
	if errs == nil || !strings.Contains(errs.Error(), "spec.interfaces[1].attachment.className: Invalid value") || !strings.Contains(errs.Error(), "immutable") {
		t.Fatalf("removing eth0 and re-adding it with another class in one update: %v", errs)
	}
}

func TestValidateNetworkClasses(t *testing.T) {
	known := func(_ context.Context, name string) (bool, error) { return name == "evpn", nil }
	m := validMachine()
	m.Spec.Interfaces = append(m.Spec.Interfaces, MachineInterface{Name: "eth1", Attachment: NetworkAttachmentSource{ClassName: "nope"}})
	errs := ValidateNetworkClasses(context.Background(), m, nil, known).ToAggregate()
	if errs == nil || !strings.Contains(errs.Error(), `spec.interfaces[1].attachment.className: Not found: "nope"`) {
		t.Fatalf("create with an unknown class: %v", errs)
	}

	old := validMachine()
	old.Spec.Interfaces = append(old.Spec.Interfaces, MachineInterface{Name: "eth1", Attachment: NetworkAttachmentSource{ClassName: "nope"}})
	if errs := ValidateNetworkClasses(context.Background(), m, old, known); len(errs) != 0 {
		t.Fatalf("an update whose interfaces are not new looks nothing up (a deleted class keeps its Machines): %v", errs)
	}

	failing := func(context.Context, string) (bool, error) { return false, errors.New("apiserver down") }
	if errs := ValidateNetworkClasses(context.Background(), validMachine(), nil, failing).ToAggregate(); errs == nil || !strings.Contains(errs.Error(), "Internal error") {
		t.Fatalf("a failed lookup: %v", errs)
	}
}

// An attempt's id is set once: it never changes while the attempt is in
// progress ([af] §4.22.1); the next attempt has its own.
func TestValidateMachineUpdateKeepsTheAttemptID(t *testing.T) {
	live := func(target int64, id string) *MachineMigrationStatus {
		return &MachineMigrationStatus{TargetEpoch: target, LastAttemptEpoch: target, Phase: MigrationPhaseMigrating, Mode: MigrationModeLive,
			Trigger: MigrationTriggerManual, AttemptID: id}
	}
	tests := []struct {
		name     string
		old, new *MachineMigrationStatus
		wantErr  string
	}{
		{name: "minted at the start", old: nil, new: live(3, "a1")},
		{name: "kept", old: live(3, "a1"), new: live(3, "a1")},
		{name: "changed", old: live(3, "a1"), new: live(3, "a2"), wantErr: "status.migration.attemptID: Invalid value"},
		{name: "dropped", old: live(3, "a1"), new: live(3, ""), wantErr: "status.migration.attemptID: Invalid value"},
		{name: "the next attempt's own", old: &MachineMigrationStatus{LastAttemptEpoch: 3}, new: live(4, "a2")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, old := validMachine(), validMachine()
			m.Status.Epoch, old.Status.Epoch = 2, 2
			m.Status.Migration, old.Status.Migration = tt.new, tt.old
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}

// TestValidateMachineDelegation: every epoch a cell may have used is below
// the next one central hands out, whatever order the writes take.
func TestValidateMachineDelegation(t *testing.T) {
	st := func(epoch, upTo, execution int64) MachineStatus {
		return MachineStatus{Epoch: epoch, DelegatedUpToEpoch: upTo, ExecutionEpoch: execution}
	}
	for _, tt := range []struct {
		name     string
		old, new MachineStatus
		wantErr  string
	}{
		{name: "first epoch, delegated", old: st(0, 0, 0), new: st(1, 1001, 0)},
		{name: "first epoch, not delegated", old: st(0, 0, 0), new: st(1, 0, 0)},
		{name: "the cell reports an execution", old: st(1, 1001, 0), new: st(1, 1001, 4)},
		{name: "the next range", old: st(1, 1001, 4), new: st(1002, 2002, 4)},
		{name: "no longer delegated", old: st(1, 1001, 4), new: st(1002, 1001, 0)},
		{name: "the epoch after that", old: st(1002, 1001, 0), new: st(1003, 1001, 0)},
		{name: "delegated later", old: st(3, 0, 0), new: st(4, 1004, 0)},
		{name: "an epoch of the range", old: st(1, 1001, 4), new: st(2, 1002, 0), wantErr: "status.epoch: Invalid value"},
		{name: "the last epoch of the range", old: st(1, 1001, 4), new: st(1001, 2001, 0), wantErr: "status.epoch: Invalid value"},
		{name: "the range dropped", old: st(1, 1001, 4), new: st(1, 0, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "the range dropped with a new epoch", old: st(1, 1001, 4), new: st(1002, 0, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "a running epoch delegated", old: st(1, 0, 0), new: st(1, 1001, 0), wantErr: "status.delegatedUpToEpoch: Forbidden"},
		{name: "a short range", old: st(0, 0, 0), new: st(1, 1000, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "an empty range", old: st(0, 0, 0), new: st(1, 1, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "a negative range", old: st(0, 0, 0), new: st(1, -1, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "a range without an epoch", old: st(0, 0, 0), new: st(0, 1000, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "the last range", old: st(1, 0, 0), new: st(math.MaxUint32-1000, math.MaxUint32, 0)},
		{name: "a range above 32 bits", old: st(1, 0, 0), new: st(math.MaxUint32-999, math.MaxUint32+1, 0), wantErr: "status.delegatedUpToEpoch: Invalid value"},
		{name: "an execution above the range", old: st(1, 1001, 0), new: st(1, 1001, 1002), wantErr: "status.executionEpoch: Invalid value"},
		{name: "an execution without a range", old: st(1, 0, 0), new: st(1, 0, 1), wantErr: "status.executionEpoch: Invalid value"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, m := validMachine(), validMachine()
			old.Status, m.Status = tt.old, tt.new
			expectErr(t, m.ValidateUpdate(context.Background(), old), tt.wantErr)
		})
	}
}
