// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"maps"
	"slices"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// addressFence is one host address a Fence cut off, with the Fence's epoch.
type addressFence struct {
	addr string
	upTo int64
}

// fencedAddresses are the host addresses the Fence calls of a VolumeRuntime
// carried (FenceRequest host_addresses), by volume: all of them, and those no
// Unfence ended. A fake records them only: it has no clients at addresses to
// cut off.
type fencedAddresses struct {
	seen     map[string]map[string]struct{}
	standing map[string]map[addressFence]struct{}
	// made is how many standing ones there ever were.
	made int
	// shown: AssessHosts tells of them (ShowAddressFences).
	shown bool
}

// record adds addrs, the host addresses of a Fence of subject up to upTo.
func (a *fencedAddresses) record(subject string, upTo int64, addrs []string) {
	for _, addr := range addrs {
		add(&a.seen, subject, addr)
		if add(&a.standing, subject, addressFence{addr, upTo}) {
			a.made++
		}
	}
}

// add reports whether k is new in the set of subject.
func add[K comparable](sets *map[string]map[K]struct{}, subject string, k K) (added bool) {
	if *sets == nil {
		*sets = map[string]map[K]struct{}{}
	}
	if (*sets)[subject] == nil {
		(*sets)[subject] = map[K]struct{}{}
	}
	_, there := (*sets)[subject][k]
	(*sets)[subject][k] = struct{}{}
	return !there
}

// unfence ends the address fences of subject that Fences above epoch above set.
func (a *fencedAddresses) unfence(subject string, above int64) {
	maps.DeleteFunc(a.standing[subject], func(f addressFence, _ struct{}) bool { return f.upTo > above })
}

// cutOff makes every one of hosts not Ready that has an address some Fence of
// any subject cut off.
func (a *fencedAddresses) cutOff(targets []*corev1alpha1.HostTarget, hosts []*corev1alpha1.HostReadiness) {
	standing := map[string]bool{}
	for subject := range a.standing {
		for _, addr := range a.stand(subject) {
			standing[addr] = true
		}
	}
	for i, t := range targets {
		if slices.ContainsFunc(t.GetAddresses(), func(addr string) bool { return standing[addr] }) {
			hosts[i].Ready, hosts[i].ReadyReason, hosts[i].Message = false, "OutstandingHostFence", "an address fence cuts the host off"
		}
	}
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
