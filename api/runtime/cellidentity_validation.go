// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"net/url"
	"regexp"

	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Validate implements apiserver-kit's Validater (create).
func (o *CellIdentity) Validate(_ context.Context) field.ErrorList {
	return validateCellIdentity(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update): the spec is immutable, and a Registered identity never
// goes back to Pending (a confirmed registration stays confirmed).
func (o *CellIdentity) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateCellIdentity(o)
	prev, ok := old.(*CellIdentity)
	if !ok {
		return errs
	}
	if o.Spec != prev.Spec {
		errs = append(errs, field.Forbidden(field.NewPath("spec"), "a CellIdentity's spec is immutable"))
	}
	if prev.Status.Registration == CellRegistrationRegistered && o.Status.Registration != CellRegistrationRegistered {
		errs = append(errs, field.Forbidden(field.NewPath("status", "registration"), "a Registered identity stays Registered"))
	}
	return errs
}

func validateCellIdentity(c *CellIdentity) field.ErrorList {
	var errs field.ErrorList
	if c.Name != CellIdentityName {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), c.Name, `a cell's identity is named "`+CellIdentityName+`"`))
	}
	ref := field.NewPath("spec", "computeCellRef")
	if c.Spec.ComputeCellRef.Name == "" {
		errs = append(errs, field.Required(ref.Child("name"), ""))
	}
	if c.Spec.ComputeCellRef.UID == "" {
		errs = append(errs, field.Required(ref.Child("uid"), ""))
	}
	central := field.NewPath("spec", "central")
	if u, err := url.Parse(c.Spec.Central.Server); err != nil || u.Scheme != "https" || u.Host == "" {
		errs = append(errs, field.Invalid(central.Child("server"), c.Spec.Central.Server, "must be an https URL"))
	}
	if !sha256Hex.MatchString(c.Spec.Central.CASHA256) {
		errs = append(errs, field.Invalid(central.Child("caSHA256"), c.Spec.Central.CASHA256, "must be a SHA-256 in 64 lower-case hex digits"))
	}
	status := field.NewPath("status")
	switch c.Status.Registration {
	case CellRegistrationPending:
		if c.Status.ConfirmedAt != nil {
			errs = append(errs, field.Forbidden(status.Child("confirmedAt"), "is set only once Registered"))
		}
	case CellRegistrationRegistered:
		if c.Status.ConfirmedAt == nil {
			errs = append(errs, field.Required(status.Child("confirmedAt"), "a Registered identity records its confirmation"))
		}
	default:
		errs = append(errs, field.NotSupported(status.Child("registration"), c.Status.Registration,
			[]CellRegistrationState{CellRegistrationPending, CellRegistrationRegistered}))
	}
	return errs
}
