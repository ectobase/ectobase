// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"fmt"
	"maps"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/resource"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// volumeID is vol's ERI volume_id: its central UID.
func volumeID(vol *storagev1alpha1.Volume) (string, error) {
	if vol.UID == "" {
		return "", fmt.Errorf("%w: volume %s has no UID", computelet.ErrInvalid, vol.Name)
	}
	return string(vol.UID), nil
}

// sizeBytes is vol's requested size in bytes, rounded up.
func sizeBytes(vol *storagev1alpha1.Volume) (int64, error) {
	size := vol.Spec.Size.Value()
	if size <= 0 {
		return 0, fmt.Errorf("%w: volume %s has no positive size", computelet.ErrInvalid, vol.Name)
	}
	return size, nil
}

// CreationSize is the size vol is created with: while it is Provisioning,
// the capacity written on entering the phase (see the volume reconciler's
// provision); otherwise, or when there is none, its spec.size.
//
// Decision: status.capacity, not a new status field or an annotation, keeps
// the creation size. The ERI's size identity is the size_bytes of the first
// CreateVolume, and an import is polled by repeating it, so a spec.size
// grown during the import would be a CONFLICT forever. The capacity is
// written with phase Provisioning before the first CreateVolume, guarded by
// the resourceVersion the spec.size was read at, so it survives a restart
// between the two; it is kept while the volume is Provisioning, and is the
// size the backend reports from Available on. The volume then grows to its
// spec.size by the expand path. The backend's size is not taken while
// Provisioning: a backend may round it up, and a poll with it would be a
// CONFLICT.
func CreationSize(vol *storagev1alpha1.Volume) (int64, error) {
	if c := vol.Status.Capacity; vol.Status.Phase == storagev1alpha1.VolumePhaseProvisioning && c != nil && c.Sign() > 0 {
		return c.Value(), nil
	}
	return sizeBytes(vol)
}

// CreateVolumeRequest creates vol on the backend, with its class's
// parameters, its creation size (see CreationSize) and its source (without
// the registry's credentials, which the reconciler adds from the pull
// Secret).
func CreateVolumeRequest(vol *storagev1alpha1.Volume, class *storagev1alpha1.VolumeClass) (*volumeruntimev1alpha1.CreateVolumeRequest, error) {
	id, err := volumeID(vol)
	if err != nil {
		return nil, err
	}
	size, err := CreationSize(vol)
	if err != nil {
		return nil, err
	}
	source, err := SourceRequest(vol.Spec.Source)
	if err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.CreateVolumeRequest{
		VolumeId:   id,
		SizeBytes:  size,
		Parameters: maps.Clone(class.Spec.Parameters),
		Source:     source,
	}, nil
}

// ExpandVolumeRequest grows vol on the backend to its spec.size.
func ExpandVolumeRequest(vol *storagev1alpha1.Volume) (*volumeruntimev1alpha1.ExpandVolumeRequest, error) {
	id, err := volumeID(vol)
	if err != nil {
		return nil, err
	}
	size, err := sizeBytes(vol)
	if err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: size}, nil
}

// DeleteVolumeRequest deletes vol on the backend.
func DeleteVolumeRequest(vol *storagev1alpha1.Volume) (*volumeruntimev1alpha1.DeleteVolumeRequest, error) {
	id, err := volumeID(vol)
	if err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id}, nil
}

// GrantMode maps a grant's mode to the ERI GrantMode.
func GrantMode(mode runtimev1alpha1.GrantMode) (corev1alpha1.GrantMode, error) {
	switch mode {
	case runtimev1alpha1.GrantModeActive:
		return corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, nil
	case runtimev1alpha1.GrantModeMigrationTarget:
		return corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET, nil
	default:
		return corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED, fmt.Errorf("%w: grant mode %q", computelet.ErrInvalid, mode)
	}
}

// grantIDs returns va's ERI ids and epoch: the attachment_id is its
// BackendAttachmentID, the volume_id the Volume UID its
// storage.ectobase.dev/volume-uid label carries, and the epoch the volume
// epoch in its spec.
func grantIDs(va *runtimev1alpha1.VolumeAttachment) (attachment, volume string, epoch int64, err error) {
	attachment, volume, epoch = va.BackendAttachmentID(), va.Labels[storagev1alpha1.LabelVolumeUID], va.Spec.Epoch
	switch {
	case attachment == "":
		return "", "", 0, fmt.Errorf("%w: volume attachment %s has no UID", computelet.ErrInvalid, va.Name)
	case volume == "":
		return "", "", 0, fmt.Errorf("%w: volume attachment %s has no %s label", computelet.ErrInvalid, va.Name, storagev1alpha1.LabelVolumeUID)
	case epoch < 1:
		return "", "", 0, fmt.Errorf("%w: volume attachment %s has no epoch", computelet.ErrInvalid, va.Name)
	}
	return attachment, volume, epoch, nil
}

// DelegateRequest gives the cell a base grant, va, is placed in the epochs
// above va's, up to the end of its range.
func DelegateRequest(va *runtimev1alpha1.VolumeAttachment) (*volumeruntimev1alpha1.DelegateRequest, error) {
	attachment, volume, epoch, err := grantIDs(va)
	if err != nil {
		return nil, err
	}
	if va.Spec.Delegation == nil || va.Spec.CellRef == nil {
		return nil, fmt.Errorf("%w: volume attachment %s delegates nothing to a cell", computelet.ErrInvalid, va.Name)
	}
	return &volumeruntimev1alpha1.DelegateRequest{VolumeId: volume, Delegation: &corev1alpha1.Delegation{
		AssignmentUid: string(va.Spec.InstanceUID), CellUid: string(va.Spec.CellRef.UID),
		BaseEpoch: epoch, UpToEpoch: va.Spec.Delegation.UpToEpoch, BaseAttachmentId: attachment,
		HandoverFromAssignmentUid: cellconn.TakesOverFrom(va.Spec.Delegation),
	}}, nil
}

// PublishRequest publishes va's Volume to va at va's epoch, read-write.
func PublishRequest(va *runtimev1alpha1.VolumeAttachment) (*volumeruntimev1alpha1.PublishRequest, error) {
	attachment, volume, epoch, err := grantIDs(va)
	if err != nil {
		return nil, err
	}
	mode, err := GrantMode(va.Spec.Mode)
	if err != nil {
		return nil, err
	}
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: attachment, VolumeId: volume, Epoch: epoch, Mode: mode}, nil
}

// Statements are the release statements that va carries, of every host it was
// bound to. The backend picks the one it needs. One that is no statement is left
// out: it says nothing.
func Statements(va *runtimev1alpha1.VolumeAttachment) []*corev1alpha1.SignedStatement {
	var signed []*corev1alpha1.SignedStatement
	for _, revision := range runtimev1alpha1.ReleaseStatements(va.Annotations) {
		if s, err := statement.Decode(va.Annotations[runtimev1alpha1.ReleaseStatementKey(revision)]); err == nil {
			signed = append(signed, s)
		}
	}
	return signed
}

// UnpublishRequest releases what PublishRequest published, with the same ids
// and epoch, and what the hosts said that va was bound to.
//
// The release of a base grant ends its delegation, also one the backend never
// heard of.
func UnpublishRequest(va *runtimev1alpha1.VolumeAttachment) (*volumeruntimev1alpha1.UnpublishRequest, error) {
	attachment, volume, epoch, err := grantIDs(va)
	if err != nil {
		return nil, err
	}
	req := &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: attachment, VolumeId: volume, Epoch: epoch, Statements: Statements(va)}
	if d := va.Spec.Delegation; d != nil {
		req.EndsDelegation = &corev1alpha1.EndedDelegation{AssignmentUid: string(va.Spec.InstanceUID), UpToEpoch: d.UpToEpoch}
	}
	return req, nil
}

// AuthorizeHostRequest asks for va's publication to be permitted on the host
// va's hostBinding names, whose storage-network addresses are addresses. The
// ids, the epoch and the mode are its Publish's; the machine epoch is the
// binding's, another counter than the volume epoch. It carries what the hosts of
// earlier bindings said: the backend takes a new one only once the last let go.
func AuthorizeHostRequest(va *runtimev1alpha1.VolumeAttachment, addresses []string) (*volumeruntimev1alpha1.AuthorizeHostRequest, error) {
	pub, err := PublishRequest(va)
	if err != nil {
		return nil, err
	}
	b := va.Status.HostBinding
	if b == nil || va.Spec.CellRef == nil {
		return nil, fmt.Errorf("%w: volume attachment %s is bound to no host of a cell", computelet.ErrInvalid, va.Name)
	}
	return &volumeruntimev1alpha1.AuthorizeHostRequest{
		AttachmentId:    pub.GetAttachmentId(),
		VolumeId:        pub.GetVolumeId(),
		Epoch:           pub.GetEpoch(),
		Mode:            pub.GetMode(),
		ReadOnly:        pub.GetReadOnly(),
		Host:            &corev1alpha1.HostIncarnation{Name: b.HostRef.Name, Uid: string(b.HostRef.UID), Generation: b.HostRef.Generation},
		Addresses:       addresses,
		CellUid:         string(va.Spec.CellRef.UID),
		InstanceUid:     string(b.InstanceUID),
		MachineEpoch:    b.MachineEpoch,
		BindingRevision: b.Revision,
		Statements:      Statements(va),
	}, nil
}

// GrantContext encodes a published connection as a VolumeAttachment's
// context, following the volume grant context contract (computelet spec §3): a
// protobuf-encoded ERI VolumeConnection, which computelet.VolumeConnection decodes.
// A connection with a credential is refused: a publication is bound to no
// host yet, and only AuthorizeHost issues credentials.
func GrantContext(conn *corev1alpha1.VolumeConnection) ([]byte, error) {
	if conn == nil || conn.GetDriver() == "" {
		return nil, fmt.Errorf("%w: the backend published no connection with a driver", computelet.ErrInvalid)
	}
	if len(conn.GetCredential()) > 0 {
		return nil, fmt.Errorf("%w: the backend published a credential, which only AuthorizeHost issues", computelet.ErrInvalid)
	}
	raw, err := proto.Marshal(conn)
	if err != nil {
		return nil, fmt.Errorf("%w: encoding the connection: %v", computelet.ErrInvalid, err)
	}
	return raw, nil
}

// Capacity is the size the backend reports for a volume.
func Capacity(info *volumeruntimev1alpha1.VolumeInfo) resource.Quantity {
	return *resource.NewQuantity(info.GetSizeBytes(), resource.BinarySI)
}

// NeedsExpansion reports whether vol is Available and its spec.size exceeds
// the capacity its backend reported.
func NeedsExpansion(vol *storagev1alpha1.Volume) bool {
	if vol.Status.Phase != storagev1alpha1.VolumePhaseAvailable || vol.Status.Capacity == nil {
		return false
	}
	return vol.Spec.Size.Cmp(*vol.Status.Capacity) > 0
}

// FenceRequests are the backend Fence calls f owes pool: one per volume of f
// on pool, up to the volume epoch f gives it, with f's reason, the hosts f calls
// lost and f's host addresses, which only the Fence of a lost host has, whatever
// its reason:
// each call carries them, so the backend cuts off every client of the lost
// host however it meets them first. A Fence carries only epochs taken from the fenced
// instance's own grants. A Fence of a whole assignment (delegatedUpToEpoch) also
// ends its delegation of each volume.
func FenceRequests(f *runtimev1alpha1.Fence, pool string) []*volumeruntimev1alpha1.FenceRequest {
	var reqs []*volumeruntimev1alpha1.FenceRequest
	for _, v := range f.Spec.Volumes {
		if v.Pool != pool {
			continue
		}
		req := &volumeruntimev1alpha1.FenceRequest{
			VolumeId:      string(v.VolumeUID),
			UpToEpoch:     v.UpToEpoch,
			Reason:        string(f.Spec.Reason),
			HostAddresses: f.Spec.HostAddresses,
			LostHosts:     cellconn.LostHosts(f),
			CellLost:      f.Spec.CellLost,

			HostExclusionRequired: cellconn.ExclusionOpen(f),
		}
		if f.Spec.DelegatedUpToEpoch != 0 {
			req.EndsDelegation = &corev1alpha1.EndedDelegation{UpToEpoch: v.UpToEpoch}
			if ref := f.Spec.AssignmentRef; ref != nil {
				req.EndsDelegation.AssignmentUid = string(ref.UID)
			}
		}
		reqs = append(reqs, req)
	}
	return reqs
}

// PromoteRequest promotes va's publication, held as a live migration's
// target, to active on the host it is bound to: the same ids and epoch as
// its Publish, and the host and revision of its hostBinding.
func PromoteRequest(va *runtimev1alpha1.VolumeAttachment) (*volumeruntimev1alpha1.PromoteRequest, error) {
	attachment, volume, epoch, err := grantIDs(va)
	if err != nil {
		return nil, err
	}
	b := va.Status.HostBinding
	if b == nil {
		return nil, fmt.Errorf("%w: volume attachment %s is bound to no host", computelet.ErrInvalid, va.Name)
	}
	return &volumeruntimev1alpha1.PromoteRequest{AttachmentId: attachment, VolumeId: volume, Epoch: epoch,
		Host: &corev1alpha1.HostIncarnation{Name: b.HostRef.Name, Uid: string(b.HostRef.UID), Generation: b.HostRef.Generation}, BindingRevision: b.Revision}, nil
}
