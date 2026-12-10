// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"maps"
	"slices"
)

// fencedAddresses are the host addresses the Fence calls of a backend fake
// carried (FenceRequest host_addresses), by subject. A fake records them
// only: it has no clients at addresses to cut off.
type fencedAddresses map[string]map[string]struct{}

// record adds addrs, the host addresses of a Fence of subject.
func (a *fencedAddresses) record(subject string, addrs []string) {
	if len(addrs) == 0 {
		return
	}
	if *a == nil {
		*a = fencedAddresses{}
	}
	set := (*a)[subject]
	if set == nil {
		set = map[string]struct{}{}
		(*a)[subject] = set
	}
	for _, addr := range addrs {
		set[addr] = struct{}{}
	}
}

// of returns every host address a Fence of subject carried, sorted.
func (a fencedAddresses) of(subject string) []string {
	return slices.Sorted(maps.Keys(a[subject]))
}
