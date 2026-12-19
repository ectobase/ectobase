// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"slices"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
)

// FromHost is a host's advertised plugin (Host.status.networkPlugins).
func FromHost(p runtimev1alpha1.NetworkPlugin) Plugin {
	out := Plugin{Name: p.Name, Capacity: p.Capacity, Unlimited: p.Unlimited}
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

// ToProfile is p as a pool profile lists it: without its capacity, its
// device kinds sorted.
func ToProfile(p Plugin) computev1alpha1.MachinePoolNetworkPlugin {
	out := computev1alpha1.MachinePoolNetworkPlugin{Name: p.Name}
	for _, k := range slices.Sorted(slices.Values(p.DeviceKinds)) {
		out.DeviceKinds = append(out.DeviceKinds, computev1alpha1.DeviceKind(k))
	}
	if len(p.Attributes) > 0 {
		out.Attributes = make(map[string]computev1alpha1.NetworkPluginAttribute, len(p.Attributes))
		for k, a := range p.Attributes {
			out.Attributes[k] = computev1alpha1.NetworkPluginAttribute{String: a.String, Int: a.Int, Bool: a.Bool, Version: a.Version}
		}
	}
	return out
}

// FromProfile is a pool profile's plugin.
func FromProfile(p computev1alpha1.MachinePoolNetworkPlugin) Plugin {
	out := Plugin{Name: p.Name}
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
