// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// storageAddresses returns the addresses the Host reports in
// status.addresses: Options.StorageAddresses when configured, else the
// host's global unicast addresses (see globalUnicastAddresses), detected
// anew every beat. A detection that fails keeps the addresses last detected:
// a host whose interfaces cannot be listed for a moment must stay fenceable
// at the addresses it had.
func (h *heartbeat) storageAddresses() ([]string, error) {
	if len(h.opts.StorageAddresses) > 0 {
		return h.opts.StorageAddresses, nil
	}
	detect := h.detect
	if detect == nil {
		detect = net.InterfaceAddrs
	}
	addrs, err := detect()
	if err != nil {
		return h.detected, fmt.Errorf("detecting the host's addresses: %w", err)
	}
	h.detected = globalUnicastAddresses(addrs)
	return h.detected, nil
}

// globalUnicastAddresses returns the global unicast addresses among addrs as
// plain IPs, sorted and each once: no loopback, link-local, multicast or
// unspecified address. An IPv4-mapped IPv6 address is reported as IPv4.
// Private addresses (10/8, fd00::/8) are kept: storage networks use them.
func globalUnicastAddresses(addrs []net.Addr) []string {
	var found []netip.Addr
	for _, a := range addrs {
		var ip net.IP
		switch a := a.(type) {
		case *net.IPNet:
			ip = a.IP
		case *net.IPAddr:
			ip = a.IP
		default:
			continue
		}
		addr, ok := netip.AddrFromSlice(ip)
		if !ok {
			continue
		}
		addr = addr.Unmap()
		if !addr.IsGlobalUnicast() || slices.Contains(found, addr) {
			continue
		}
		found = append(found, addr)
	}
	if len(found) == 0 {
		return nil
	}
	slices.SortFunc(found, netip.Addr.Compare)
	out := make([]string, len(found))
	for i, addr := range found {
		out[i] = addr.String()
	}
	return out
}

// validateStorageAddresses checks configured storage addresses as the API
// checks Host status.addresses: each a plain global unicast IP in canonical
// form, never a CIDR, none twice, and at most MaxHostAddresses.
func validateStorageAddresses(addrs []string) error {
	var errs field.ErrorList
	if n := len(addrs); n > runtimev1alpha1.MaxHostAddresses {
		errs = append(errs, field.TooMany(field.NewPath("StorageAddresses"), n, runtimev1alpha1.MaxHostAddresses))
	}
	seen := map[string]bool{}
	for i, a := range addrs {
		p := field.NewPath("StorageAddresses").Index(i)
		if ipErrs := validation.IsValidIP(p, a); len(ipErrs) > 0 {
			errs = append(errs, ipErrs...)
		} else if !netip.MustParseAddr(a).IsGlobalUnicast() {
			errs = append(errs, field.Invalid(p, a, "must be a global unicast address: no loopback, link-local, multicast or unspecified address"))
		}
		if seen[a] {
			errs = append(errs, field.Duplicate(p, a))
		}
		seen[a] = true
	}
	if len(errs) > 0 {
		return errors.New("computelet options: " + errs.ToAggregate().Error())
	}
	return nil
}
