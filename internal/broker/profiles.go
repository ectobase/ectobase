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
// §3.5): one per distinct set of network plugins among its healthy hosts,
// each plugin without its capacity (a pool-level count would be a hint
// only), plugins sorted by name, profiles by their JSON form. A plugin
// that fails its check is left out: central places nothing new on it. A
// host with no other makes none. nil when no host has any.
func NetworkProfiles(hosts []hostscheduler.HostInfo) []computev1alpha1.CellNetworkProfile {
	byKey := map[string]computev1alpha1.CellNetworkProfile{}
	for _, h := range hosts {
		prof := computev1alpha1.CellNetworkProfile{}
		for _, p := range h.NetworkPlugins {
			if !slices.Contains(h.UnreadyPlugins, p.Name) {
				prof.Plugins = append(prof.Plugins, netclass.ToProfile(p))
			}
		}
		if len(prof.Plugins) == 0 {
			continue
		}
		slices.SortFunc(prof.Plugins, func(a, b computev1alpha1.CellNetworkPlugin) int { return strings.Compare(a.Name, b.Name) })
		key, err := json.Marshal(prof) // maps marshal with sorted keys
		if err != nil {
			continue
		}
		byKey[string(key)] = prof
	}
	if len(byKey) == 0 {
		return nil
	}
	profiles := make([]computev1alpha1.CellNetworkProfile, 0, len(byKey))
	for _, k := range slices.Sorted(maps.Keys(byKey)) {
		profiles = append(profiles, byKey[k])
	}
	return profiles
}
