// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"maps"
	"net/netip"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/eri/capability"
)

// hostResources are the resources a Host may offer.
var hostResources = []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory}

// ValidateName implements apiserver-kit's NameValidator. A Host's name is
// stored as the value of the runtime.ectobase.dev/host label on the
// instances bound to it, so it must be a DNS-1123 label (at most 63
// characters).
func (o *Host) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *Host) Validate(_ context.Context) field.ErrorList {
	return validateHost(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status update).
func (o *Host) ValidateUpdate(_ context.Context, _ kruntime.Object) field.ErrorList {
	return validateHost(o)
}

// validateHost requires positive cpu and memory, and nothing else, in
// spec.resources: the host scheduler fits instances by exactly those two. Its
// status.addresses must be plain IPs (see validateHostAddresses), and its
// status.networkPlugins valid (see validateNetworkPlugins).
func validateHost(h *Host) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("spec", "resources")
	for _, name := range hostResources {
		q, ok := h.Spec.Resources[name]
		switch {
		case !ok:
			errs = append(errs, field.Required(p.Key(string(name)), ""))
		case q.Sign() <= 0:
			errs = append(errs, field.Invalid(p.Key(string(name)), q.String(), "must be greater than zero"))
		}
	}
	for name := range h.Spec.Resources {
		if name != corev1.ResourceCPU && name != corev1.ResourceMemory {
			errs = append(errs, field.NotSupported(p.Key(string(name)), string(name), []string{string(corev1.ResourceCPU), string(corev1.ResourceMemory)}))
		}
	}
	errs = append(errs, validateHostAddresses(h.Status.Addresses, field.NewPath("status", "addresses"))...)
	errs = append(errs, validateNetworkPlugins(h.Status.NetworkPlugins, field.NewPath("status", "networkPlugins"))...)
	return errs
}

// validateHostAddresses checks a host's storage-network addresses: each a
// plain global unicast IP in canonical form, and none twice. A host's storage
// identity is its addresses, never a range: a CIDR is rejected, so a lost
// host's Fence can never cut off a network. Canonical forms make a duplicate
// a repeated string.
func validateHostAddresses(addrs []string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(addrs))
	for i, a := range addrs {
		ip := p.Index(i)
		if ipErrs := validation.IsValidIP(ip, a); len(ipErrs) > 0 {
			errs = append(errs, ipErrs...)
		} else if !netip.MustParseAddr(a).IsGlobalUnicast() {
			errs = append(errs, field.Invalid(ip, a, "must be a global unicast address: no loopback, link-local, multicast or unspecified address"))
		}
		if seen[a] {
			errs = append(errs, field.Duplicate(ip, a))
		}
		seen[a] = true
	}
	return errs
}

// validateNetworkPlugins checks a host's advertised plugins: valid unique
// names, known device kinds, a non-negative capacity, and attributes with
// qualified names and exactly one valid value each.
func validateNetworkPlugins(plugins []NetworkPlugin, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	seen := map[string]bool{}
	for i, np := range plugins {
		pp := p.Index(i)
		if err := capability.ValidName(np.Name); err != nil {
			errs = append(errs, field.Invalid(pp.Child("name"), np.Name, err.Error()))
		} else if seen[np.Name] {
			errs = append(errs, field.Duplicate(pp.Child("name"), np.Name))
		}
		seen[np.Name] = true
		errs = append(errs, validateDeviceKinds(np.DeviceKinds, pp.Child("deviceKinds"))...)
		if np.Capacity < 0 {
			errs = append(errs, field.Invalid(pp.Child("capacity"), np.Capacity, "must not be negative"))
		}
		if len(np.Attributes) > capability.MaxAttributes {
			errs = append(errs, field.TooMany(pp.Child("attributes"), len(np.Attributes), capability.MaxAttributes))
		}
		errs = append(errs, validateAttributes(np.Attributes, pp.Child("attributes"))...)
	}
	return errs
}

// validateAttributes checks typed attributes: each key a qualified name,
// exactly one value set, strings and versions at most 64 characters, a
// version semver 2.0.0.
func validateAttributes(attrs map[string]NetworkPluginAttribute, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, key := range slices.Sorted(maps.Keys(attrs)) {
		a, kp := attrs[key], p.Key(key)
		if err := capability.ValidKey(key); err != nil {
			errs = append(errs, field.Invalid(kp, key, err.Error()))
		}
		set := 0
		for _, isSet := range []bool{a.String != nil, a.Int != nil, a.Bool != nil, a.Version != nil} {
			if isSet {
				set++
			}
		}
		if set != 1 {
			errs = append(errs, field.Invalid(kp, set, "exactly one of string, int, bool or version must be set"))
		}
		if a.String != nil && len(*a.String) > capability.MaxValueLength {
			errs = append(errs, field.TooLong(kp.Child("string"), *a.String, capability.MaxValueLength))
		}
		if a.Version != nil {
			if err := capability.ValidVersion(*a.Version); err != nil {
				errs = append(errs, field.Invalid(kp.Child("version"), *a.Version, err.Error()))
			}
		}
	}
	return errs
}
