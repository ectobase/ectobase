// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// PluginProbe is what one beat learned of one NetworkPlugin socket: the
// plugin its Identity names, or why it failed its contract check.
type PluginProbe struct {
	Endpoint string
	Plugin   capability.Plugin
	Err      error
}

// HostPlugin is a network plugin the host serves, through Endpoint.
type HostPlugin struct {
	Endpoint string
	capability.Plugin
}

// HostPlugins resolves the sockets' probes into the plugins the host serves,
// sorted by name, and the Host's NetworkPluginsReady condition (spec §3.4):
//   - a socket that failed its check is left out (PluginUnavailable)
//   - two sockets reporting one plugin name are both left out
//     (DuplicatePlugin, which wins as the reason: a configuration error)
//   - each plugin's device kinds are narrowed to those the MachineRuntime
//     consumes (runtimeKinds): what the host can realize through it
//
// The condition is True when every socket is kept. Its message also names
// a kept plugin that shares no device kind with the MachineRuntime: it is
// advertised, with no device kind, and nothing can be attached through it.
func HostPlugins(probes []PluginProbe, runtimeKinds []corev1alpha1.DeviceKind) ([]HostPlugin, metav1.Condition) {
	var problems, unusable []string
	byName := map[string][]PluginProbe{}
	for _, p := range probes {
		if p.Err != nil {
			problems = append(problems, fmt.Sprintf("socket %s: %v", p.Endpoint, p.Err))
			continue
		}
		byName[p.Plugin.Name] = append(byName[p.Plugin.Name], p)
	}
	reason := runtimev1alpha1.ReasonPluginUnavailable
	var plugins []HostPlugin
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		ps := byName[name]
		if len(ps) > 1 {
			endpoints := make([]string, 0, len(ps))
			for _, p := range ps {
				endpoints = append(endpoints, p.Endpoint)
			}
			problems = append(problems, fmt.Sprintf("plugin %s is reported by sockets %s; both are left out", name, strings.Join(endpoints, " and ")))
			reason = runtimev1alpha1.ReasonDuplicatePlugin
			continue
		}
		p := ps[0]
		offered := p.Plugin.DeviceKinds
		p.Plugin.DeviceKinds = slices.DeleteFunc(slices.Clone(offered), func(k corev1alpha1.DeviceKind) bool {
			return !slices.Contains(runtimeKinds, k)
		})
		if len(p.Plugin.DeviceKinds) == 0 {
			unusable = append(unusable, fmt.Sprintf("plugin %s offers device kinds %v, none of which the MachineRuntime consumes (%v): nothing can be attached through it", name, offered, runtimeKinds))
		}
		plugins = append(plugins, HostPlugin{Endpoint: p.Endpoint, Plugin: p.Plugin})
	}
	if len(problems) == 0 {
		return plugins, metav1.Condition{Type: runtimev1alpha1.ConditionNetworkPluginsReady, Status: metav1.ConditionTrue,
			Reason: runtimev1alpha1.ReasonNetworkPluginsReady, Message: strings.Join(append([]string{fmt.Sprintf("%d network plugin(s) serve", len(plugins))}, unusable...), "; ")}
	}
	return plugins, metav1.Condition{Type: runtimev1alpha1.ConditionNetworkPluginsReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: strings.Join(append(problems, unusable...), "; ")}
}

// APIDeviceKind is an ERI device kind's API name: DEVICE_KIND_TAP is TAP.
func APIDeviceKind(k corev1alpha1.DeviceKind) runtimev1alpha1.DeviceKind {
	return runtimev1alpha1.DeviceKind(strings.TrimPrefix(k.String(), "DEVICE_KIND_"))
}

// ERIDeviceKind is an API device kind's ERI kind: TAP is DEVICE_KIND_TAP.
// An unknown name is DEVICE_KIND_UNSPECIFIED.
func ERIDeviceKind(k runtimev1alpha1.DeviceKind) corev1alpha1.DeviceKind {
	return corev1alpha1.DeviceKind(corev1alpha1.DeviceKind_value["DEVICE_KIND_"+string(k)])
}

// AcceptedKinds is what an Attach of a NIC accepts (spec §4.1): the kinds
// the host realizes through the NIC's plugin (offered: the MachineRuntime's
// and the plugin's) that its grant allows (none: all of them), sorted.
func AcceptedKinds(offered []corev1alpha1.DeviceKind, grant []runtimev1alpha1.DeviceKind) []corev1alpha1.DeviceKind {
	var kinds []corev1alpha1.DeviceKind
	for _, k := range offered {
		if len(grant) == 0 || slices.Contains(grant, APIDeviceKind(k)) {
			kinds = append(kinds, k)
		}
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

// NetworkPluginStatus is p as the Host advertises it in
// status.networkPlugins.
func NetworkPluginStatus(p HostPlugin) *runtimeac.NetworkPluginApplyConfiguration {
	np := runtimeac.NetworkPlugin().WithName(p.Name)
	for _, k := range p.DeviceKinds {
		np.WithDeviceKinds(APIDeviceKind(k))
	}
	// ERI's absent or 0 capacity is unlimited; the Host says so with its
	// explicit marker, a capacity of 0 being none (B7.4b review, I5).
	if p.Capacity > 0 {
		np.WithCapacity(p.Capacity)
	} else {
		np.WithUnlimited(true)
	}
	if len(p.Attributes) > 0 {
		attrs := make(map[string]runtimeac.NetworkPluginAttributeApplyConfiguration, len(p.Attributes))
		for k, v := range p.Attributes {
			a := runtimeac.NetworkPluginAttribute()
			switch {
			case v.String != nil:
				a.WithString(*v.String)
			case v.Int != nil:
				a.WithInt(*v.Int)
			case v.Bool != nil:
				a.WithBool(*v.Bool)
			case v.Version != nil:
				a.WithVersion(*v.Version)
			}
			attrs[k] = *a
		}
		np.WithAttributes(attrs)
	}
	return np
}
