// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"

	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status
// update). A VolumeAttachment's epoch and Volume are immutable: the epoch was
// taken from that Volume's counter for this attachment alone, and ERI §7.2
// forbids handing it out again. An attachment for another epoch or Volume is
// a new attachment. spec.cellRef is set once; status.promotedEpoch is
// checked as on create.
func (o *VolumeAttachment) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := append(validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch), validateInstanceUID(o.Spec.InstanceUID)...)
	errs = append(errs, validateCellLabel(o.Labels, o.Spec.CellRef)...)
	errs = append(errs, validateStorageProvider(o.Labels, o.Spec.StorageProviderRef)...)
	errs = append(errs, validateHostBinding(o.Status.HostBinding, o.Spec.InstanceUID)...)
	errs = append(errs, validateAuthorization(o)...)
	errs = append(errs, o.validateDelegation()...)
	prev, ok := old.(*VolumeAttachment)
	if !ok {
		return errs
	}
	errs = append(errs, validateHostBindingUpdate(o.Status.HostBinding, prev.Status.HostBinding)...)
	errs = append(errs, validateAuthorizationUpdate(o.Status.Authorization, prev.Status.Authorization, o.Status.HostBinding)...)
	spec := field.NewPath("spec")
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.Epoch, prev.Spec.Epoch, spec.Child("epoch"))...)
	errs = append(errs, validateCellRefSetOnce(o.Spec.CellRef, prev.Spec.CellRef, spec.Child("cellRef"))...)
	if p := prev.Spec.StorageProviderRef; p != nil && (o.Spec.StorageProviderRef == nil || *o.Spec.StorageProviderRef != *p) {
		errs = append(errs, field.Forbidden(spec.Child("storageProviderRef"), "is set once and never changes"))
	}
	errs = append(errs, validateInstanceImmutable(o.Spec.InstanceName, prev.Spec.InstanceName, o.Spec.InstanceUID, prev.Spec.InstanceUID)...)
	errs = append(errs, validateGrantDelegationUpdate(o.Spec.Delegation, prev.Spec.Delegation, o.Spec.AssignmentRef, prev.Spec.AssignmentRef, o.Spec.Mode, prev.Spec.Mode)...)
	errs = append(errs, validateHostUIDFrozen(o.Annotations, prev.Annotations, o.Labels, prev.Labels)...)
	return append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.VolumeRef, prev.Spec.VolumeRef, spec.Child("volumeRef"))...)
}

// Validate implements apiserver-kit's Validater (create).
func (o *VolumeAttachment) Validate(_ context.Context) field.ErrorList {
	errs := append(validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch), validateInstanceUID(o.Spec.InstanceUID)...)
	errs = append(errs, validateStorageProvider(o.Labels, o.Spec.StorageProviderRef)...)
	errs = append(errs, validateHostBinding(o.Status.HostBinding, o.Spec.InstanceUID)...)
	errs = append(errs, validateAuthorization(o)...)
	errs = append(errs, o.validateDelegation()...)
	return append(errs, validateCellLabel(o.Labels, o.Spec.CellRef)...)
}

func (o *VolumeAttachment) validateDelegation() field.ErrorList {
	return validateGrantDelegation(grantDelegation{
		delegation: o.Spec.Delegation, ref: o.Spec.AssignmentRef, epoch: o.Spec.Epoch, limit: MaxDelegatedVolumeEpoch,
		mode: o.Spec.Mode, cellRef: o.Spec.CellRef, promoted: o.Status.PromotedEpoch, labels: o.Labels, annotations: o.Annotations,
		held: map[string]bool{"hostBinding": o.Status.HostBinding != nil, "authorization": o.Status.Authorization != nil},
	})
}

// labelVolumePool is storage.ectobase.dev/volume-pool
// (storagev1alpha1.LabelVolumePool), by which a volumeprovider selects its
// grants.
const labelVolumePool = "storage.ectobase.dev/volume-pool"

// validateStorageProvider: a grant's storage provider names a VolumePool by
// name and UID, and its volume-pool label, while the provider is set,
// names the same pool: the label can then no longer move the grant to
// another pool's provider.
func validateStorageProvider(labels map[string]string, ref *StorageProviderReference) field.ErrorList {
	if ref == nil {
		return nil
	}
	p := field.NewPath("spec", "storageProviderRef")
	var errs field.ErrorList
	for _, msg := range apimachineryvalidation.NameIsDNSLabel(ref.Name, false) {
		errs = append(errs, field.Invalid(p.Child("name"), ref.Name, msg))
	}
	if ref.UID == "" {
		errs = append(errs, field.Required(p.Child("uid"), "the VolumePool's UID"))
	}
	if labels[labelVolumePool] != ref.Name {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "labels").Key(labelVolumePool), labels[labelVolumePool], "must name spec.storageProviderRef's pool, "+ref.Name))
	}
	return errs
}
