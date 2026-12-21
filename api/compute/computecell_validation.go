// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"net"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// MaxCellNameLength keeps the cell's heartbeat Lease name, "cell-<name>",
// within a DNS-1123 label.
const MaxCellNameLength = validation.DNS1123LabelMaxLength - len("cell-")

// CellProviderKinds are the kinds of a cell's providers (the central
// provider kinds of a HostProviderStatus).
var CellProviderKinds = []string{"VolumePool", "NetworkPlugin"}

var cellLifecycles = []CellLifecycle{CellActive, CellCordoned, CellDraining, CellRetired}

// cellTransitions are the lifecycle changes an update may make (plan A
// D-A6): Active ↔ Cordoned ↔ Draining → Retired. Retired goes back to
// Draining only while the cell is not empty (retiredFinal): a cell retired
// too early keeps its broker's scope to clean up, and Retired is final once
// the CellReconciler found it empty.
var cellTransitions = map[CellLifecycle][]CellLifecycle{
	CellActive:   {CellCordoned},
	CellCordoned: {CellActive, CellDraining},
	CellDraining: {CellCordoned, CellRetired},
	CellRetired:  {CellDraining},
}

// conditionRetired is the CellReconciler's Retired condition
// (computev1alpha1.ConditionRetired): True once a Retired cell is empty.
const conditionRetired = "Retired"

// ReservedCellNames are no cell names: default is the ServiceAccount every
// namespace has, so the cells' namespace has it too, and it must never be a
// cell's principal.
var ReservedCellNames = []string{"default"}

// retiredFinal reports whether c is Retired and empty: its Retired
// condition is True.
func retiredFinal(c *ComputeCell) bool {
	if c.Spec.Lifecycle != CellRetired {
		return false
	}
	for _, cond := range c.Status.Conditions {
		if cond.Type == conditionRetired {
			return cond.Status == metav1.ConditionTrue
		}
	}
	return false
}

// Validate implements apiserver-kit's Validater (create): a cell starts
// Active or Cordoned.
func (o *ComputeCell) Validate(_ context.Context) field.ErrorList {
	errs := validateComputeCell(o)
	if l := o.Spec.Lifecycle; l != CellActive && l != CellCordoned {
		errs = append(errs, field.NotSupported(field.NewPath("spec", "lifecycle"), l, []CellLifecycle{CellActive, CellCordoned}))
	}
	return errs
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update): spec.pool is immutable, the lifecycle moves only along
// cellTransitions.
func (o *ComputeCell) ValidateUpdate(_ context.Context, old runtime.Object) field.ErrorList {
	errs := validateComputeCell(o)
	prev, ok := old.(*ComputeCell)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	if o.Spec.Pool != prev.Spec.Pool {
		errs = append(errs, field.Forbidden(spec.Child("pool"), "is immutable"))
	}
	from, to := prev.Spec.Lifecycle, o.Spec.Lifecycle
	if from != to {
		allowed := false
		for _, l := range cellTransitions[from] {
			allowed = allowed || l == to
		}
		switch {
		case !allowed:
			errs = append(errs, field.Forbidden(spec.Child("lifecycle"), "cannot change from "+string(from)+" to "+string(to)))
		case retiredFinal(prev):
			errs = append(errs, field.Forbidden(spec.Child("lifecycle"), "the cell is Retired and empty: Retired is final"))
		}
	}
	return errs
}

func validateComputeCell(c *ComputeCell) field.ErrorList {
	var errs field.ErrorList
	spec, status := field.NewPath("spec"), field.NewPath("status")
	if len(c.Name) > MaxCellNameLength {
		errs = append(errs, field.TooLong(field.NewPath("metadata", "name"), c.Name, MaxCellNameLength))
	}
	for _, msg := range validation.IsDNS1123Label(c.Name) {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), c.Name, msg))
	}
	if slices.Contains(ReservedCellNames, c.Name) {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), c.Name, "is reserved"))
	}
	if c.Spec.Pool == "" {
		errs = append(errs, field.Required(spec.Child("pool"), ""))
	} else {
		for _, msg := range validation.IsDNS1123Label(c.Spec.Pool) {
			errs = append(errs, field.Invalid(spec.Child("pool"), c.Spec.Pool, msg))
		}
	}
	valid := false
	for _, l := range cellLifecycles {
		valid = valid || l == c.Spec.Lifecycle
	}
	if !valid {
		errs = append(errs, field.NotSupported(spec.Child("lifecycle"), c.Spec.Lifecycle, cellLifecycles))
	}
	if r := c.Status.Registration; r != nil {
		p := status.Child("registration")
		if r.CellIdentityUID == "" {
			errs = append(errs, field.Required(p.Child("cellIdentityUID"), ""))
		}
		if r.PrincipalUID == "" {
			errs = append(errs, field.Required(p.Child("principalUID"), ""))
		}
		if r.RegisteredAt.IsZero() {
			errs = append(errs, field.Required(p.Child("registeredAt"), ""))
		}
	}
	if h := c.Status.Health; h != nil && h.Sequence < 0 {
		errs = append(errs, field.Invalid(status.Child("health", "sequence"), h.Sequence, "must not be negative"))
	}
	hostNames := map[string]bool{}
	for i, h := range c.Status.Hosts {
		path := status.Child("hosts").Index(i)
		for _, msg := range validation.IsDNS1123Subdomain(h.Name) {
			errs = append(errs, field.Invalid(path.Child("name"), h.Name, msg))
		}
		if h.UID == "" {
			errs = append(errs, field.Required(path.Child("uid"), "the Host incarnation"))
		}
		if hostNames[h.Name] {
			errs = append(errs, field.Duplicate(path.Child("name"), h.Name))
		}
		hostNames[h.Name] = true
		for j, a := range h.Addresses {
			if net.ParseIP(a) == nil {
				errs = append(errs, field.Invalid(path.Child("addresses").Index(j), a, "must be an IP address"))
			}
		}
	}
	type key struct{ kind, name string }
	seen := map[key]bool{}
	for i, p := range c.Status.Providers {
		path := status.Child("providers").Index(i)
		if !slices.Contains(CellProviderKinds, p.Kind) {
			errs = append(errs, field.NotSupported(path.Child("kind"), p.Kind, CellProviderKinds))
		}
		if p.Name == "" {
			errs = append(errs, field.Required(path.Child("name"), ""))
		}
		if p.UID == "" {
			errs = append(errs, field.Required(path.Child("uid"), ""))
		}
		if k := (key{p.Kind, p.Name}); seen[k] {
			errs = append(errs, field.Duplicate(path, p.Name))
		} else {
			seen[k] = true
		}
	}
	return errs
}

// validateCellReference: a reference names its cell and the cell's UID.
func validateCellReference(ref *CellReference, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	if ref.Name == "" {
		errs = append(errs, field.Required(p.Child("name"), ""))
	}
	if ref.UID == "" {
		errs = append(errs, field.Required(p.Child("uid"), ""))
	}
	return errs
}
