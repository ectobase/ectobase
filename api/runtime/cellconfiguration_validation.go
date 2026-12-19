// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"slices"
	"time"

	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// MaxCellClockSkew is the largest MaxClockSkew a cell may declare.
const MaxCellClockSkew = time.Minute

// Validate implements apiserver-kit's Validater (create).
func (o *CellConfiguration) Validate(_ context.Context) field.ErrorList {
	return validateCellConfiguration(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater: a cell admin
// may change any field, within the same bounds.
func (o *CellConfiguration) ValidateUpdate(_ context.Context, _ kruntime.Object) field.ErrorList {
	return validateCellConfiguration(o)
}

func validateCellConfiguration(c *CellConfiguration) field.ErrorList {
	var errs field.ErrorList
	if c.Name != CellConfigurationName {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), c.Name, `a cell's configuration is named "`+CellConfigurationName+`"`))
	}
	spec := field.NewPath("spec")
	if d := c.Spec.LostHostQuarantine.Duration; d <= 0 {
		errs = append(errs, field.Invalid(spec.Child("lostHostQuarantine"), d.String(), "must be positive"))
	}
	if d := c.Spec.HostGracePeriod.Duration; d <= 0 {
		errs = append(errs, field.Invalid(spec.Child("hostGracePeriod"), d.String(), "must be positive"))
	}
	if d := c.Spec.MaxClockSkew.Duration; d <= 0 || d > MaxCellClockSkew {
		errs = append(errs, field.Invalid(spec.Child("maxClockSkew"), d.String(), "must be positive and at most "+MaxCellClockSkew.String()))
	}
	if d := c.Spec.ActivationMargin.Duration; d < 0 {
		errs = append(errs, field.Invalid(spec.Child("activationMargin"), d.String(), "must not be negative"))
	}
	if r := c.Spec.Restore; r != nil {
		if phases := []CellRestorePhase{CellRestoreEstablishing, CellRestoreEstablished}; !slices.Contains(phases, r.Phase) {
			errs = append(errs, field.NotSupported(spec.Child("restore", "phase"), r.Phase, phases))
		}
	}
	// lostAt and quarantineUntil are stamped by the hostwatch's clock and
	// compared by the other processes': the quarantine and the grace period
	// must each outlast the skew between them. A configuration whose skew
	// is itself out of bounds is refused above already.
	if skew := c.Spec.MaxClockSkew.Duration; skew > 0 {
		if d := c.Spec.LostHostQuarantine.Duration; d > 0 && d <= skew {
			errs = append(errs, field.Invalid(spec.Child("lostHostQuarantine"), d.String(), "must exceed maxClockSkew ("+skew.String()+")"))
		}
		if d := c.Spec.HostGracePeriod.Duration; d > 0 && d <= skew {
			errs = append(errs, field.Invalid(spec.Child("hostGracePeriod"), d.String(), "must exceed maxClockSkew ("+skew.String()+")"))
		}
	}
	return errs
}
