// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"net/netip"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/api/internal/netplugin"
	"github.com/ectobase/ectobase/eri/capability"
)

// hostResources are the resources a Host may offer.
var hostResources = []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory}

// ValidateHostName is the one validation of a host's name (cell-apiserver
// spec §4.1): a DNS-1123 label of at most 63 characters, since the name
// becomes the value of the runtime.ectobase.dev/host label. Host creation,
// the cell's authentication of a hypervisor certificate and the issuance of
// one (internal/cellpki) all use it.
func ValidateHostName(name string) []string { return validation.IsDNS1123Label(name) }

// ValidateName implements apiserver-kit's NameValidator (see ValidateHostName).
func (o *Host) ValidateName(name string, prefix bool) []string {
	if prefix {
		return apimachineryvalidation.NameIsDNSLabel(name, true) // generateName
	}
	return ValidateHostName(name)
}

// Validate implements apiserver-kit's Validater (create).
func (o *Host) Validate(_ context.Context) field.ErrorList {
	return validateHost(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status update).
func (o *Host) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateHost(o)
	if prev, ok := old.(*Host); ok {
		errs = append(errs, validateHostGenerationUpdate(&o.Status, &prev.Status)...)
	}
	return errs
}

// validateHost requires positive cpu and memory, and nothing else, in
// spec.resources: the host scheduler fits instances by exactly those two. Its
// status.addresses must be plain IPs (see validateHostAddresses), and its
// status.networkPlugins and status.volumePlugins valid (see
// validateNetworkPlugins and validateVolumePlugins).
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
	errs = append(errs, validateHostGeneration(&h.Status)...)
	if n := h.Status.TrustNumber; n < 0 {
		errs = append(errs, field.Invalid(field.NewPath("status", "trustNumber"), n, "must not be negative"))
	}
	addresses := field.NewPath("status", "addresses")
	if n := len(h.Status.Addresses); n > MaxHostAddresses {
		errs = append(errs, field.Invalid(addresses, n, fmt.Sprintf("a host has at most %d: the computelet's --storage-address must list those of the storage network", MaxHostAddresses)))
	}
	errs = append(errs, validateHostAddresses(h.Status.Addresses, addresses)...)
	errs = append(errs, validateNetworkPlugins(h.Status.NetworkPlugins, field.NewPath("status", "networkPlugins"))...)
	errs = append(errs, validateVolumePlugins(h.Status.VolumePlugins, field.NewPath("status", "volumePlugins"))...)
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
// names, known device kinds without duplicates, a non-negative capacity, and
// valid attributes (see netplugin.ValidateAttributes).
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
		errs = append(errs, netplugin.ValidateDeviceKinds(np.DeviceKinds, pp.Child("deviceKinds"))...)
		if np.Capacity < 0 {
			errs = append(errs, field.Invalid(pp.Child("capacity"), np.Capacity, "must not be negative"))
		}
		if np.Unlimited && np.Capacity != 0 {
			errs = append(errs, field.Invalid(pp.Child("unlimited"), np.Unlimited, "an unlimited plugin has no capacity"))
		}
		errs = append(errs, netplugin.ValidateAttributes(np.Attributes, pp.Child("attributes"))...)
	}
	return errs
}

// validateVolumePlugins checks a host's volume plugins: valid unique names,
// at least one driver each, named once, and every driver that two of them
// support ambiguous in both. A plugin the list leaves out may claim a driver
// too, so one entry alone may also name a driver ambiguous.
func validateVolumePlugins(plugins []VolumePlugin, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	names := map[string]bool{}
	claims := map[string]int{}
	for i, vp := range plugins {
		pp := p.Index(i)
		if err := capability.ValidName(vp.Name); err != nil {
			errs = append(errs, field.Invalid(pp.Child("name"), vp.Name, err.Error()))
		} else if names[vp.Name] {
			errs = append(errs, field.Duplicate(pp.Child("name"), vp.Name))
		}
		names[vp.Name] = true
		if len(vp.Drivers) == 0 {
			errs = append(errs, field.Required(pp.Child("drivers"), "a volume plugin supports a driver"))
		}
		own := map[string]bool{}
		for j, d := range vp.Drivers {
			switch {
			case d == "":
				errs = append(errs, field.Required(pp.Child("drivers").Index(j), ""))
			case own[d]:
				errs = append(errs, field.Duplicate(pp.Child("drivers").Index(j), d))
			default:
				claims[d]++
			}
			own[d] = true
		}
		ambiguous := map[string]bool{}
		for j, d := range vp.AmbiguousDrivers {
			switch {
			case !own[d]:
				errs = append(errs, field.Invalid(pp.Child("ambiguousDrivers").Index(j), d, "is not one of drivers"))
			case ambiguous[d]:
				errs = append(errs, field.Duplicate(pp.Child("ambiguousDrivers").Index(j), d))
			}
			ambiguous[d] = true
		}
	}
	for i, vp := range plugins {
		for _, d := range vp.Drivers {
			if claims[d] > 1 && !slices.Contains(vp.AmbiguousDrivers, d) {
				errs = append(errs, field.Required(p.Index(i).Child("ambiguousDrivers"), "another plugin supports driver "+d+" too"))
			}
		}
	}
	return errs
}

// maxReturnedFrom bounds a Lease's lost marker: two UIDs and a resourceVersion.
const maxReturnedFrom = 256

// validateHostGeneration checks the form of a host's generation, of the one that
// ended, and of the loss it has returned from.
func validateHostGeneration(s *HostStatus) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("status")
	if g := s.HostGeneration; g != nil {
		errs = append(errs, validateGenerationName(g.Name, p.Child("hostGeneration", "name"))...)
		if g.BootID == "" {
			errs = append(errs, field.Required(p.Child("hostGeneration", "bootID"), "a generation is of one boot"))
		}
	}
	if len(s.ReturnedFrom) > maxReturnedFrom {
		errs = append(errs, field.TooLong(p.Child("returnedFrom"), "", maxReturnedFrom))
	}
	if s.EndedHostGeneration != "" {
		errs = append(errs, validateGenerationName(s.EndedHostGeneration, p.Child("endedHostGeneration"))...)
	}
	return errs
}

// validateGenerationName: a generation's name is a label value, and not empty.
func validateGenerationName(name string, p *field.Path) field.ErrorList {
	if name == "" {
		return field.ErrorList{field.Required(p, "the host's generation")}
	}
	var errs field.ErrorList
	for _, msg := range validation.IsValidLabelValue(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	return errs
}

// validateHostGenerationUpdate holds for every writer (M5 contracts, 13.17.9). A
// host has another generation only after a restart, or once the one before has
// ended, and never none again. A generation ends while the host has it, and
// that is never taken back. So the two writes exclude each other if they were
// decided on the same version. That a name was used before cannot be seen here:
// a provider refuses one that has ended.
func validateHostGenerationUpdate(cur, old *HostStatus) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("status")
	g, was := cur.HostGeneration, old.HostGeneration
	switch {
	case was == nil:
	case g == nil:
		errs = append(errs, field.Forbidden(p.Child("hostGeneration"), "is replaced by another one, never removed"))
	case g.Name == was.Name && g.BootID != was.BootID:
		errs = append(errs, field.Forbidden(p.Child("hostGeneration", "bootID"), "another boot takes another generation"))
	case g.Name != was.Name && g.BootID == was.BootID && old.EndedHostGeneration != was.Name:
		errs = append(errs, field.Forbidden(p.Child("hostGeneration", "name"), fmt.Sprintf("generation %s has not ended, and the host did not restart", was.Name)))
	case g.Name != was.Name && g.Name == old.EndedHostGeneration:
		errs = append(errs, field.Forbidden(p.Child("hostGeneration", "name"), fmt.Sprintf("generation %s has ended", g.Name)))
	}
	if cur.EndedHostGeneration != old.EndedHostGeneration && (was == nil || g == nil || g.Name != was.Name || cur.EndedHostGeneration != g.Name) {
		errs = append(errs, field.Forbidden(p.Child("endedHostGeneration"), "only the host's present generation ends, and it stays ended"))
	}
	return errs
}
