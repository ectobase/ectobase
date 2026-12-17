// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// NetworkProfiles are a pool's network profiles (network-plugins spec
// §3.5): one per distinct set of network plugins among its live hosts,
// each plugin without its capacity (a pool-level count would be a hint
// only), plugins sorted by name, profiles by their JSON form. A host
// without plugins makes none. nil when no host has any.
func NetworkProfiles(hosts []hostscheduler.HostInfo) []computev1alpha1.MachinePoolNetworkProfile {
	byKey := map[string]computev1alpha1.MachinePoolNetworkProfile{}
	for _, h := range hosts {
		if len(h.NetworkPlugins) == 0 {
			continue
		}
		prof := computev1alpha1.MachinePoolNetworkProfile{}
		for _, p := range h.NetworkPlugins {
			prof.Plugins = append(prof.Plugins, netclass.ToProfile(p))
		}
		slices.SortFunc(prof.Plugins, func(a, b computev1alpha1.MachinePoolNetworkPlugin) int { return strings.Compare(a.Name, b.Name) })
		key, err := json.Marshal(prof) // maps marshal with sorted keys
		if err != nil {
			continue
		}
		byKey[string(key)] = prof
	}
	if len(byKey) == 0 {
		return nil
	}
	profiles := make([]computev1alpha1.MachinePoolNetworkProfile, 0, len(byKey))
	for _, k := range slices.Sorted(maps.Keys(byKey)) {
		profiles = append(profiles, byKey[k])
	}
	return profiles
}
