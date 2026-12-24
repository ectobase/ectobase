// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"encoding/base64"
	"fmt"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/redact"
)

// volumeGrantIDs returns a volume grant copy's ERI ids for the VolumePlugin:
// the attachment_id is its provider's (attachmentID), the volume_id the
// Volume's UID (label storage.ectobase.dev/volume-uid), and the epoch the
// volume epoch in its spec.
func volumeGrantIDs(va *runtimev1alpha1.VolumeAttachment) (attachment, volume string, epoch int64, err error) {
	attachment, err = attachmentID(va)
	if err != nil {
		return "", "", 0, err
	}
	volume = va.Labels[storagev1alpha1.LabelVolumeUID]
	switch {
	case volume == "":
		return "", "", 0, fmt.Errorf("%w: volume grant %s has no %s label", ErrInvalid, va.Name, storagev1alpha1.LabelVolumeUID)
	case va.Spec.Epoch < 1:
		return "", "", 0, fmt.Errorf("%w: volume grant %s has no epoch", ErrInvalid, va.Name)
	}
	return attachment, volume, va.Spec.Epoch, nil
}

// StageRequest stages the volume the grant copy va grants inst, on the
// host's VolumePlugin: at the volume epoch, in the instance's mode (see
// InstanceGrantMode), with the connection va's context encodes, which has
// no credential (see authorizeStage). The volumeprovider publishes
// read-write, so the volume is staged read-write, and without an at-rest
// key: encryption is out of scope.
func StageRequest(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) (*volumepluginv1alpha1.StageRequest, error) {
	attachment, volume, epoch, err := volumeGrantIDs(va)
	if err != nil {
		return nil, err
	}
	conn, err := VolumeConnection(va)
	if err != nil {
		return nil, err
	}
	return &volumepluginv1alpha1.StageRequest{
		AttachmentId: attachment,
		VolumeId:     volume,
		Epoch:        epoch,
		Mode:         InstanceGrantMode(inst),
		Connection:   conn,
	}, nil
}

// UnstageRequest releases what StageRequest staged on host, or would have: the
// same ids and epoch, and va's binding to host, if it shows one. It needs no
// connection, so a copy whose context is gone is still released.
func UnstageRequest(va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) (*volumepluginv1alpha1.UnstageRequest, error) {
	attachment, volume, epoch, err := volumeGrantIDs(va)
	if err != nil {
		return nil, err
	}
	return &volumepluginv1alpha1.UnstageRequest{AttachmentId: attachment, VolumeId: volume, Epoch: epoch,
		Host: host, BindingRevision: boundHere(va, host)}, nil
}

// PromoteVolumeRequest switches the staging of va, made as a live
// migration's target, to active: the same ids and epoch as its Stage.
func PromoteVolumeRequest(va *runtimev1alpha1.VolumeAttachment) (*volumepluginv1alpha1.PromoteRequest, error) {
	attachment, volume, epoch, err := volumeGrantIDs(va)
	if err != nil {
		return nil, err
	}
	return &volumepluginv1alpha1.PromoteRequest{AttachmentId: attachment, VolumeId: volume, Epoch: epoch}, nil
}

// StagedVolumes returns vols with the device of every volume staged holds,
// by name, replaced by its staged device: the machine reaches every granted
// volume through what the VolumePlugin made of it, never by its connection.
// Everything else, the boot order included, is kept. vols is not changed.
func StagedVolumes(vols []*machinev1alpha1.Volume, staged map[string]*corev1alpha1.VolumeDevice) []*machinev1alpha1.Volume {
	out := make([]*machinev1alpha1.Volume, 0, len(vols))
	for _, v := range vols {
		if dev, ok := staged[v.GetName()]; ok {
			v = proto.CloneOf(v)
			v.Device = proto.CloneOf(dev)
		}
		out = append(out, v)
	}
	return out
}

// MigratedAway reports whether inst's machine, as the host reports it in
// machine (nil when it has none), migrated away: the machine, or inst's
// migration report, shows a migration Succeeded. The Machine then runs on
// the target, which holds its volumes: the source stages nothing again, as
// a volume staged anew would be opened on two hosts. While a migration
// runs, the source is still the volumes' writer.
func MigratedAway(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	if machine.GetMigration().GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		return true
	}
	return inst.Status.Migration != nil && inst.Status.Migration.Phase == runtimev1alpha1.InstanceMigrationSucceeded
}

// ConnectionSecrets adds to s the forms in which a host may echo the
// credential of conn: as is, as base64 (how JSON renders a bytes field),
// and as HTTP Basic auth (base64 of "user:credential"). A connection names
// no user, so every attribute value is tried as one, and so is none.
func ConnectionSecrets(s *redact.Secrets, conn *corev1alpha1.VolumeConnection) {
	cred := conn.GetCredential()
	if len(cred) == 0 {
		return
	}
	s.Add(string(cred), base64.StdEncoding.EncodeToString(cred))
	s.AddBasic("", string(cred))
	for _, user := range conn.GetAttributes() {
		s.AddBasic(user, string(cred))
	}
}
