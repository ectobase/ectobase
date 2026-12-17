// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
)

// FromHost is a host's advertised plugin (Host.status.networkPlugins).
func FromHost(p runtimev1alpha1.NetworkPlugin) Plugin {
	out := Plugin{Name: p.Name, Capacity: p.Capacity}
	for _, k := range p.DeviceKinds {
		out.DeviceKinds = append(out.DeviceKinds, string(k))
	}
	if len(p.Attributes) > 0 {
		out.Attributes = make(map[string]capability.Value, len(p.Attributes))
		for k, a := range p.Attributes {
			out.Attributes[k] = capability.Value{String: a.String, Int: a.Int, Bool: a.Bool, Version: a.Version}
		}
	}
	return out
}

// FromGrant is what a network grant (central, or its pool copy) asks of a
// host's plugin: what it pinned of its class.
func FromGrant(na *runtimev1alpha1.NetworkAttachment) NIC {
	nic := NIC{Interface: na.Spec.Interface, Plugin: na.Spec.Plugin}
	for _, s := range na.Spec.Selectors {
		if s.CEL != nil {
			nic.Selectors = append(nic.Selectors, s.CEL.Expression)
		}
	}
	for _, k := range na.Spec.DeviceKinds {
		nic.DeviceKinds = append(nic.DeviceKinds, string(k))
	}
	return nic
}
