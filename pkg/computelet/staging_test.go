// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// withoutVolumeUID takes the Volume UID label, which the broker copies from the
// central grant, off a volume grant copy.
func withoutVolumeUID(va *runtimev1alpha1.VolumeAttachment) {
	delete(va.Labels, storagev1alpha1.LabelVolumeUID)
}

func TestStageRequest(t *testing.T) {
	va := volumeGrant("root", connected)
	req, err := StageRequest(boundInstance(), va)
	if err != nil {
		t.Fatal(err)
	}
	if req.GetAttachmentId() != "cv-web-root.1" || req.GetVolumeId() != "vu-root" || req.GetEpoch() != 1 ||
		req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE || req.GetReadOnly() || req.GetEncryption() != nil {
		t.Fatalf("StageRequest = %v, want cv-web-root, vu-root, epoch 1, ACTIVE, read-write, no encryption", req)
	}
	if conn := req.GetConnection(); conn.GetDriver() != "fake" || conn.GetHandle() != "web-root" {
		t.Fatalf("connection %v, want the one the copy's context encodes", conn)
	}

	target, err := StageRequest(boundInstance(aTarget), volumeGrant("root", connected, ofATarget))
	if err != nil || target.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET || target.GetEpoch() != 2 {
		t.Fatalf("a target's StageRequest = %v, %v; want MIGRATION_TARGET at epoch 2", target, err)
	}

	for name, bad := range map[string]*runtimev1alpha1.VolumeAttachment{
		"no volume UID":  volumeGrant("root", connected, withoutVolumeUID),
		"no central UID": volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.AssignmentRef = nil }),
		"no epoch":       volumeGrant("root", connected, func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.Epoch = 0 }),
		"no connection":  volumeGrant("root"),
	} {
		if _, err := StageRequest(boundInstance(), bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestUnstageAndPromoteVolumeRequests(t *testing.T) {
	va := volumeGrant("data", connected, func(va *runtimev1alpha1.VolumeAttachment) { va.Spec.Epoch = 3 })
	here := &corev1alpha1.HostIncarnation{Name: testHost, Uid: testHostUID, Generation: testGeneration}
	unstage, err := UnstageRequest(va, here)
	if err != nil || unstage.GetAttachmentId() != "cv-web-data.3" || unstage.GetVolumeId() != "vu-data" || unstage.GetEpoch() != 3 ||
		unstage.GetBindingRevision() != 1 || unstage.GetHost().GetUid() != testHostUID {
		t.Fatalf("UnstageRequest = %v, %v; want cv-web-data.3, vu-data, epoch 3, revision 1", unstage, err)
	}
	promote, err := PromoteVolumeRequest(va)
	if err != nil || promote.GetAttachmentId() != "cv-web-data.3" || promote.GetVolumeId() != "vu-data" || promote.GetEpoch() != 3 {
		t.Fatalf("PromoteVolumeRequest = %v, %v; want cv-web-data.3, vu-data, epoch 3", promote, err)
	}
	// Another incarnation's binding is not this host's.
	if r, err := UnstageRequest(va, &corev1alpha1.HostIncarnation{Name: testHost, Uid: "another"}); err != nil || r.GetBindingRevision() != 0 {
		t.Fatalf("UnstageRequest on another incarnation = %v, %v; want no revision", r, err)
	}
	// A copy's context is not needed to release it.
	if _, err := UnstageRequest(volumeGrant("data"), here); err != nil {
		t.Fatalf("UnstageRequest of a copy without a context: %v", err)
	}
	if _, err := UnstageRequest(volumeGrant("data", withoutVolumeUID), here); !errors.Is(err, ErrInvalid) {
		t.Fatalf("UnstageRequest without a volume UID: %v, want ErrInvalid", err)
	}
	if _, err := PromoteVolumeRequest(volumeGrant("data", withoutVolumeUID)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("PromoteVolumeRequest without a volume UID: %v, want ErrInvalid", err)
	}
}

func TestStagedVolumes(t *testing.T) {
	root := &machinev1alpha1.Volume{Name: "root", BootOrder: BootOrder, Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_Connection{Connection: &corev1alpha1.VolumeConnection{Driver: "ceph-rbd", Handle: "pool/v/disk"}},
	}}
	data := &machinev1alpha1.Volume{Name: "data", Device: &corev1alpha1.VolumeDevice{
		Kind: &corev1alpha1.VolumeDevice_Connection{Connection: &corev1alpha1.VolumeConnection{Driver: "ceph-rbd", Handle: "pool/v/data"}},
	}}
	socket := &corev1alpha1.VolumeDevice{Kind: &corev1alpha1.VolumeDevice_VhostUserBlkSocket{VhostUserBlkSocket: "/run/qsd/att/vhost.sock"}}

	got := StagedVolumes([]*machinev1alpha1.Volume{root, data}, map[string]*corev1alpha1.VolumeDevice{"root": socket})
	if len(got) != 2 || got[0].GetName() != "root" || got[0].GetBootOrder() != BootOrder ||
		got[0].GetDevice().GetVhostUserBlkSocket() != "/run/qsd/att/vhost.sock" {
		t.Fatalf("StagedVolumes = %v, want root on the staged socket, still the boot volume", got)
	}
	if !proto.Equal(got[1], data) {
		t.Fatalf("a volume that is not staged changed: %v", got[1])
	}
	if root.GetDevice().GetConnection() == nil {
		t.Fatal("StagedVolumes changed its input")
	}
	if unstaged := StagedVolumes([]*machinev1alpha1.Volume{root}, nil); !proto.Equal(unstaged[0], root) {
		t.Fatalf("without stagings the volumes changed: %v", unstaged)
	}
}

func TestMigratedAway(t *testing.T) {
	machine := func(phase machinev1alpha1.MigrationPhase) *machinev1alpha1.Machine {
		return &machinev1alpha1.Machine{Migration: &machinev1alpha1.MigrationStatus{Phase: phase, TargetEndpoint: testEndpoint}}
	}
	report := func(phase runtimev1alpha1.InstanceMigrationPhase) func(*runtimev1alpha1.MachineInstance) {
		return reporting(runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: testEndpoint, Phase: phase})
	}
	for _, tc := range []struct {
		name    string
		inst    *runtimev1alpha1.MachineInstance
		machine *machinev1alpha1.Machine
		want    bool
	}{
		{"no migration", boundInstance(), nil, false},
		{"a migration that runs", boundInstance(migratingTo(testEndpoint)), machine(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING), false},
		{"the machine reports it succeeded", boundInstance(migratingTo(testEndpoint)), machine(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED), true},
		{"the report says it succeeded, the machine is gone", boundInstance(report(runtimev1alpha1.InstanceMigrationSucceeded)), nil, true},
		{"a migration that failed", boundInstance(report(runtimev1alpha1.InstanceMigrationFailed)), machine(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED), false},
	} {
		if got := MigratedAway(tc.inst, tc.machine); got != tc.want {
			t.Errorf("MigratedAway, %s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
