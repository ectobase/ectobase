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
// a new attachment. spec.poolRef is set once; status.promotedEpoch is
// checked as on create.
func (o *VolumeAttachment) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := append(validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch), validateInstanceUID(o.Spec.InstanceUID)...)
	errs = append(errs, validatePoolLabel(o.Labels, o.Spec.PoolRef)...)
	prev, ok := old.(*VolumeAttachment)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.Epoch, prev.Spec.Epoch, spec.Child("epoch"))...)
	errs = append(errs, validatePoolRefSetOnce(o.Spec.PoolRef, prev.Spec.PoolRef, spec.Child("poolRef"))...)
	errs = append(errs, validateInstanceImmutable(o.Spec.InstanceName, prev.Spec.InstanceName, o.Spec.InstanceUID, prev.Spec.InstanceUID)...)
	errs = append(errs, validateHostUIDFrozen(o.Annotations, prev.Annotations, o.Labels, prev.Labels)...)
	return append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.VolumeRef, prev.Spec.VolumeRef, spec.Child("volumeRef"))...)
}

// Validate implements apiserver-kit's Validater (create).
func (o *VolumeAttachment) Validate(_ context.Context) field.ErrorList {
	errs := append(validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch), validateInstanceUID(o.Spec.InstanceUID)...)
	return append(errs, validatePoolLabel(o.Labels, o.Spec.PoolRef)...)
}
