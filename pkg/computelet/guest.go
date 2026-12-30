// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// guestActivation is about this attachment in this execution only. A
// repeated name is never enough to tell that a device is the same.
func guestActivation(inst *runtimev1alpha1.MachineInstance, m *machinev1alpha1.Machine, vols map[string]*runtimev1alpha1.VolumeAttachment, nets networks, now time.Time) *runtimev1alpha1.InstanceGuestActivation {
	if len(m.GetVolumeActivation()) == 0 && len(m.GetInterfaceActivation()) == 0 {
		return nil
	}
	// The last read can precede a Migrate in this very pass. The target
	// already runs during promotion, before it owns the guest.
	if !inst.DeletionTimestamp.IsZero() || inst.Spec.Power == runtimev1alpha1.PowerOff ||
		inst.Spec.Role != runtimev1alpha1.RoleExecution || TargetEndpoint(inst) != "" ||
		MigrationHolds(inst, m) || Migrating(inst) || m.GetMigration().GetTransferStarted() ||
		inst.Spec.Migration != nil && inst.Spec.Migration.ReceiveAttemptID != "" && !Promoted(inst) {
		return nil
	}
	ref, err := MachineRef(inst)
	if err != nil || m.GetRef().GetId() != ref.GetId() || !ownMachine(m, ref) || inst.Generation < 1 || inst.Spec.AssignmentRef == nil ||
		m.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE || m.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
		return nil
	}
	report := &runtimev1alpha1.InstanceGuestActivation{ObservedGeneration: inst.Generation, ExecutionEpoch: inst.Spec.Epoch, ObservedAt: metav1.NewTime(now.Truncate(time.Second))}
	for _, v := range inst.Spec.Volumes {
		g := vols[v.AttachmentName]
		if g == nil || g.Spec.InstanceUID != inst.UID || g.Spec.Volume != v.Name || g.Labels[storagev1alpha1.LabelVolumeUID] == "" ||
			!guestGrant(inst, g.Spec.AssignmentRef) || !unobserved(m.GetVolumes(), m.GetVolumeActivation(), v.Name, g.BackendAttachmentID()) {
			continue
		}
		report.Volumes = append(report.Volumes, runtimev1alpha1.GuestDevice{Name: v.Name, GrantUID: g.Spec.AssignmentRef.GrantUID, Epoch: g.Spec.Epoch})
	}
	for _, i := range inst.Spec.Interfaces {
		g := nets[i.AttachmentName]
		if g == nil || g.Spec.InstanceUID != inst.UID || g.Spec.Interface != i.Name ||
			!guestGrant(inst, g.Spec.AssignmentRef) || !unobserved(m.GetInterfaces(), m.GetInterfaceActivation(), i.Name, g.BackendAttachmentID()) {
			continue
		}
		report.Interfaces = append(report.Interfaces, runtimev1alpha1.GuestDevice{Name: i.Name, GrantUID: g.Spec.AssignmentRef.GrantUID, Epoch: g.Spec.Epoch})
	}
	if len(report.Volumes) == 0 && len(report.Interfaces) == 0 {
		return nil
	}
	// A status change enqueues the instance. Refresh a standing hint
	// on ordinary polls, without turning its timestamp into a write loop.
	if old := inst.Status.GuestActivationPending; old != nil && report.ObservedGeneration == old.ObservedGeneration &&
		report.ExecutionEpoch == old.ExecutionEpoch && slices.Equal(report.Volumes, old.Volumes) && slices.Equal(report.Interfaces, old.Interfaces) {
		if age := now.Sub(old.ObservedAt.Time); age >= 0 && age < time.Minute {
			return old
		}
	}
	return report
}

func guestGrant(inst *runtimev1alpha1.MachineInstance, grant *runtimev1alpha1.GrantAssignmentReference) bool {
	a := inst.Spec.AssignmentRef
	return grant != nil && grant.GrantUID != "" && grant.UID == a.UID && grant.Name == a.Name
}

// The reply has to identify one device by both its name and its ID.
func unobserved[T interface {
	GetName() string
	GetAttachmentId() string
}](devices []T, seen map[string]machinev1alpha1.GuestActivation, name, id string) bool {
	if id == "" || seen[id] != machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED {
		return false
	}
	found := false
	for _, d := range devices {
		if d.GetName() != name && d.GetAttachmentId() != id {
			continue
		}
		if found || d.GetName() != name || d.GetAttachmentId() != id {
			return false
		}
		found = true
	}
	return found
}
