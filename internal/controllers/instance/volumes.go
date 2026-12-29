// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// VolumeGrant is what the VolumeAttachment of one machine volume carries at
// the current epoch.
type VolumeGrant struct {
	// UID is the UID of the existing attachment this grant keeps, or empty
	// for a new attachment. The apply of an existing one is guarded by it:
	// re-creating an attachment the cache still shows, but which is gone,
	// would reuse its epoch.
	UID types.UID
	// Epoch is the attachment's epoch, taken from the Volume's counter: the
	// volume's epoch, not the Machine's (ERI spec §7.2).
	Epoch int64
	// VolumeUID is the UID of the Volume the attachment grants.
	VolumeUID types.UID
	// Pool is the VolumePool the Volume is placed on; empty while it is unplaced.
	Pool string
	// PoolUID is that VolumePool's UID, the grant's storage provider
	// (spec.storageProviderRef, set once); empty while the pool is unknown.
	PoolUID types.UID
}

// VolumeIssue is why one machine volume has no VolumeAttachment yet.
type VolumeIssue struct {
	// Volume is the machine volume's name.
	Volume string
	// Reason is a VolumesReady reason.
	Reason  string
	Message string
}

// notThere says why vol, the Volume that has the name mv.VolumeRef now, or nil, is not the one
// that mv means: there is none, or it has another UID than mv expects. It is nil if it is.
func notThere(mv computev1alpha1.MachineVolume, vol *storagev1alpha1.Volume) *VolumeIssue {
	switch {
	case vol == nil:
		return &VolumeIssue{Volume: mv.Name, Reason: computev1alpha1.ReasonVolumeNotFound, Message: fmt.Sprintf("Volume %s does not exist", mv.VolumeRef.Name)}
	case mv.VolumeUID != "" && mv.VolumeUID != vol.UID:
		return &VolumeIssue{Volume: mv.Name, Reason: computev1alpha1.ReasonVolumeUIDMismatch,
			Message: fmt.Sprintf("Volume %s has the UID %s, and the Machine expects %s", vol.Name, vol.UID, mv.VolumeUID)}
	}
	return nil
}

// entryFor is the volume of m that names vol, nil if none does. A Machine names a Volume once.
func entryFor(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume) *computev1alpha1.MachineVolume {
	if i := slices.IndexFunc(m.Spec.Volumes, func(v computev1alpha1.MachineVolume) bool { return v.VolumeRef.Name == vol.Name }); i >= 0 {
		return &m.Spec.Volumes[i]
	}
	return nil
}

// VolumesReady is a Machine's VolumesReady condition, given why some of its
// volumes have no attachment yet, in volume order. It is True when none
// lacks one. Otherwise it is False, with the first issue's reason and every
// issue in its message.
func VolumesReady(issues []VolumeIssue) metav1.Condition {
	if len(issues) == 0 {
		return metav1.Condition{Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionTrue,
			Reason: computev1alpha1.ReasonVolumesReady, Message: "every volume has its attachment"}
	}
	messages := make([]string, 0, len(issues))
	for _, i := range issues {
		messages = append(messages, fmt.Sprintf("volume %s: %s", i.Volume, i.Message))
	}
	return metav1.Condition{Type: computev1alpha1.ConditionVolumesReady, Status: metav1.ConditionFalse,
		Reason: issues[0].Reason, Message: strings.Join(messages, "; ")}
}

// PlacedPool returns the VolumePool vol is placed on, or "".
func PlacedPool(vol *storagev1alpha1.Volume) string {
	if ref := vol.Status.VolumePoolRef; ref != nil {
		return ref.Name
	}
	return ""
}
