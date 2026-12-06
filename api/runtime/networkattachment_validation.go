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
	return validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update).
func (o *NetworkAttachment) ValidateUpdate(_ context.Context, _ kruntime.Object) field.ErrorList {
	return validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch)
}

// validatePromotedEpoch checks a grant's status.promotedEpoch: 0 while it
// was never promoted, otherwise an epoch no later than the grant's own. A
// provider promotes a migration target's grant at its epoch, never at one
// the grant does not hold.
func validatePromotedEpoch(promoted, epoch int64) field.ErrorList {
	p := field.NewPath("status", "promotedEpoch")
	switch {
	case promoted < 0:
		return field.ErrorList{field.Invalid(p, promoted, "must not be negative")}
	case promoted > epoch:
		return field.ErrorList{field.Invalid(p, promoted, fmt.Sprintf("must not be above spec.epoch %d", epoch))}
	}
	return nil
}
