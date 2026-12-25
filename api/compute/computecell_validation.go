// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/hostrange"
)

// MaxCellNameLength keeps the cell's heartbeat Lease name, "cell-<name>",
// within a DNS-1123 label.
const MaxCellNameLength = validation.DNS1123LabelMaxLength - len("cell-")

// MaxCellCABundle is how many bytes a cell's CA bundle has at most: two or three
// CAs. Every cell and every provider keeps those of all cells.
const MaxCellCABundle = 4096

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
// status update): the lifecycle moves only along cellTransitions.
func (o *ComputeCell) ValidateUpdate(_ context.Context, old runtime.Object) field.ErrorList {
	errs := validateComputeCell(o)
	prev, ok := old.(*ComputeCell)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	// Fences were made by them, and other cells' are held against them: a change
	// would give an address to another cell while it is still fenced as one of
	// this cell. From the creation on, as a registration is admitted by what is
	// stored (admission plugin HostRanges).
	if !slices.Equal(o.Spec.HostRanges, prev.Spec.HostRanges) {
		errs = append(errs, field.Forbidden(spec.Child("hostRanges"), "is immutable: other ranges need a new cell"))
	}
	// An empty report is no reason to forget the CA of a cell that runs Machines:
	// its providers and the other cells would refuse it.
	if prev.Status.Endpoint != nil && o.Status.Endpoint == nil {
		errs = append(errs, field.Forbidden(field.NewPath("status", "endpoint"), "is replaced, never taken away"))
	}
	// Certificates with the earlier numbers would count again.
	if o.Spec.CredentialGeneration < prev.Spec.CredentialGeneration {
		errs = append(errs, field.Forbidden(spec.Child("credentialGeneration"), fmt.Sprintf("is %d and is only ever raised", prev.Spec.CredentialGeneration)))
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

// validateHostRanges checks a cell's ranges by themselves; those of other cells
// are the admission plugin's (HostRanges).
func validateHostRanges(ranges []string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	var parsed []netip.Prefix
	for i, s := range ranges {
		r, err := hostrange.Parse(s)
		if err != nil {
			errs = append(errs, field.Invalid(p.Index(i), s, err.Error()))
		}
		parsed = append(parsed, r)
	}
	if len(errs) > 0 {
		return errs
	}
	if err := hostrange.CheckAll(parsed); err != nil {
		errs = append(errs, field.Invalid(p, len(ranges), err.Error()))
	}
	return errs
}

// validateCellEndpoint checks a cell's address and CAs. Both are in their one
// normal form, so that equal ones are equal texts.
func validateCellEndpoint(e *CellEndpoint, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	u, err := url.Parse(e.Server)
	switch {
	case err != nil:
		errs = append(errs, field.Invalid(p.Child("server"), e.Server, "is no URL"))
	case u.Hostname() == "" || strings.HasSuffix(u.Host, ":") || e.Server != "https://"+strings.ToLower(u.Host):
		errs = append(errs, field.Invalid(p.Child("server"), e.Server, "must be https://<host> or https://<host>:<port> in lower case, with nothing after it"))
	}
	bundle := p.Child("caBundle")
	if len(e.CABundle) > MaxCellCABundle {
		return append(errs, field.TooLong(bundle, "", MaxCellCABundle))
	}
	cas, err := cabundle.Parse(e.CABundle)
	switch {
	case err != nil:
		errs = append(errs, field.Invalid(bundle, "", err.Error()))
	case !bytes.Equal(cabundle.Encode(cas), e.CABundle):
		errs = append(errs, field.Invalid(bundle, "", "must hold nothing but the certificates"))
	}
	return errs
}

// validateServingProviders checks the providers that serve a cell.
func validateServingProviders(serving []CellServingProvider, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	seen := map[CellServingProvider]bool{}
	for i, s := range serving {
		if !slices.Contains(CellProviderKinds, s.Kind) {
			errs = append(errs, field.NotSupported(p.Index(i).Child("kind"), s.Kind, CellProviderKinds))
		}
		if s.Name == "" {
			errs = append(errs, field.Required(p.Index(i).Child("name"), ""))
		}
		if seen[s] {
			errs = append(errs, field.Duplicate(p.Index(i), s.Name))
		}
		seen[s] = true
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
	valid := false
	for _, l := range cellLifecycles {
		valid = valid || l == c.Spec.Lifecycle
	}
	if !valid {
		errs = append(errs, field.NotSupported(spec.Child("lifecycle"), c.Spec.Lifecycle, cellLifecycles))
	}
	if n := c.Spec.CredentialGeneration; n < 0 {
		errs = append(errs, field.Invalid(spec.Child("credentialGeneration"), n, "must not be negative"))
	}
	errs = append(errs, validateHostRanges(c.Spec.HostRanges, spec.Child("hostRanges"))...)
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
	errs = append(errs, validateCellClasses(c.Status.Classes, status.Child("classes"))...)
	errs = append(errs, validateNetworkProfiles(c.Status.NetworkProfiles, status.Child("networkProfiles"))...)
	if e := c.Status.Endpoint; e != nil {
		errs = append(errs, validateCellEndpoint(e, status.Child("endpoint"))...)
	}
	errs = append(errs, validateServingProviders(c.Status.ServingProviders, status.Child("servingProviders"))...)
	if n := c.Status.TrustConfirmed; n < 0 {
		errs = append(errs, field.Invalid(status.Child("trustConfirmed"), n, "must not be negative"))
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
