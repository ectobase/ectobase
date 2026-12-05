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
// a new attachment.
func (o *VolumeAttachment) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	prev, ok := old.(*VolumeAttachment)
	if !ok {
		return nil
	}
	spec := field.NewPath("spec")
	errs := apimachineryvalidation.ValidateImmutableField(o.Spec.Epoch, prev.Spec.Epoch, spec.Child("epoch"))
	return append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.VolumeRef, prev.Spec.VolumeRef, spec.Child("volumeRef"))...)
}
