// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"maps"
	"slices"
)

// addressFence is one host address a Fence cut off, with the Fence's epoch.
type addressFence struct {
	addr string
	upTo int64
}

// fencedAddresses are the host addresses the Fence calls of a backend fake
// carried (FenceRequest host_addresses), by subject: all of them, and those no
// Unfence ended. A fake records them only: it has no clients at addresses to
// cut off.
type fencedAddresses struct {
	seen     map[string]map[string]struct{}
	standing map[string]map[addressFence]struct{}
}

// record adds addrs, the host addresses of a Fence of subject up to upTo.
func (a *fencedAddresses) record(subject string, upTo int64, addrs []string) {
	for _, addr := range addrs {
		add(&a.seen, subject, addr)
		add(&a.standing, subject, addressFence{addr, upTo})
	}
}

func add[K comparable](sets *map[string]map[K]struct{}, subject string, k K) {
	if *sets == nil {
		*sets = map[string]map[K]struct{}{}
	}
	if (*sets)[subject] == nil {
		(*sets)[subject] = map[K]struct{}{}
	}
	(*sets)[subject][k] = struct{}{}
}

// unfence ends the address fences of subject that Fences above epoch above set.
func (a *fencedAddresses) unfence(subject string, above int64) {
	maps.DeleteFunc(a.standing[subject], func(f addressFence, _ struct{}) bool { return f.upTo > above })
}

// of returns every host address a Fence of subject carried, sorted.
func (a *fencedAddresses) of(subject string) []string {
	return slices.Sorted(maps.Keys(a.seen[subject]))
}

// stand returns the addresses of subject that are still fenced, sorted.
func (a *fencedAddresses) stand(subject string) []string {
	addrs := map[string]struct{}{}
	for f := range a.standing[subject] {
		addrs[f.addr] = struct{}{}
	}
	return slices.Sorted(maps.Keys(addrs))
}
