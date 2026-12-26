// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"maps"
	"slices"

	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/sim/wire"
)

// backend is a simulated provider's backend.
type backend interface{ Held() fake.Held }

// holdings answers wire.Holdings: what the simulated backends and the simulated
// plugins of the hosts keep because of Machines.
func (e *environment) holdings() []wire.Holding {
	e.mu.Lock()
	defer e.mu.Unlock()
	var all []wire.Holding
	for _, name := range slices.Sorted(maps.Keys(e.backends)) {
		h := e.backends[name].Held()
		all = append(all, wire.Holding{Part: "the backend of " + name, Attachments: h.Attachments, Blocks: h.Blocks, Blocked: h.Blocked,
			HalfPromoted: h.HalfPromoted, Contested: h.Contested, Delegations: h.Delegations})
	}
	for _, name := range slices.Sorted(maps.Keys(e.hosts)) {
		h := e.hosts[name]
		for _, n := range h.more {
			all = append(all, wire.Holding{Part: "the plugin of " + n.Provider + " on " + name, Attachments: n.AttachmentIDs()})
		}
		all = append(all,
			wire.Holding{Part: "the network plugin of " + name, Attachments: h.network.AttachmentIDs()},
			wire.Holding{Part: "the volume plugin of " + name, Attachments: h.volumes.AttachmentIDs()},
			wire.Holding{Part: "the plugin of " + wire.LocalEphemeralVolumePool + " on " + name, Attachments: h.ephemeral.AttachmentIDs()})
	}
	return all
}
