// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"

	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Validate implements apiserver-kit's Validater (create).
func (o *NetworkAttachment) Validate(_ context.Context) field.ErrorList {
	return o.validateStatus()
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update).
func (o *NetworkAttachment) ValidateUpdate(_ context.Context, _ kruntime.Object) field.ErrorList {
	return o.validateStatus()
}

// validateStatus checks the epochs the status names against the grant's:
// promotedEpoch and committedEpoch (see validateGrantEpoch), and the
// binding's, which is the grant's own.
func (o *NetworkAttachment) validateStatus() field.ErrorList {
	status := field.NewPath("status")
	errs := validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch)
	errs = append(errs, validateGrantEpoch(status.Child("committedEpoch"), o.Status.CommittedEpoch, o.Spec.Epoch)...)
	if b := o.Status.Binding; b != nil {
		p := status.Child("binding")
		if b.Node == "" {
			errs = append(errs, field.Required(p.Child("node"), "the host's node Attach reported"))
		}
		if b.Mac == "" {
			errs = append(errs, field.Required(p.Child("mac"), "the interface's mac Attach reported"))
		}
		if b.Epoch != o.Spec.Epoch {
			errs = append(errs, field.Invalid(p.Child("epoch"), b.Epoch, fmt.Sprintf("must equal spec.epoch %d", o.Spec.Epoch)))
		}
	}
	return errs
}

// validatePromotedEpoch checks a grant's status.promotedEpoch: 0 while it
// was never promoted, otherwise an epoch no later than the grant's own. A
// provider promotes a migration target's grant at its epoch, never at one
// the grant does not hold.
func validatePromotedEpoch(promoted, epoch int64) field.ErrorList {
	return validateGrantEpoch(field.NewPath("status", "promotedEpoch"), promoted, epoch)
}

// validateGrantEpoch checks an epoch a provider reports it acted on the
// grant at: 0 while it did not, otherwise an epoch no later than the
// grant's own.
func validateGrantEpoch(p *field.Path, value, epoch int64) field.ErrorList {
	switch {
	case value < 0:
		return field.ErrorList{field.Invalid(p, value, "must not be negative")}
	case value > epoch:
		return field.ErrorList{field.Invalid(p, value, fmt.Sprintf("must not be above spec.epoch %d", epoch))}
	}
	return nil
}
