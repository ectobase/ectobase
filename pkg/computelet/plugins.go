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
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// PluginProbe is what one beat learned of one plugin socket: what its
// Identity last answered (nil: it never did), and why it fails its check
// now, if it does and that counts (see probed).
type PluginProbe struct {
	Endpoint string
	Info     *identityv1alpha1.GetInfoResponse
	Err      error
}

// HostPlugin is a network plugin the host has, through Endpoint.
type HostPlugin struct {
	Endpoint string
	capability.Plugin
	// Ready: it passes its check, or has not failed it often enough (see probed).
	Ready bool
}

// HostVolumePlugin is a volume plugin the host has, through Endpoint.
type HostVolumePlugin struct {
	Endpoint string
	Name     string
	// Drivers are the volume connection drivers it supports, sorted, and
	// Ambiguous those another plugin of the host claims too.
	Drivers, Ambiguous []string
	// Ready: it passes its check, or has not failed it often enough (see probed).
	Ready bool
	// InstanceID is its process, for diagnosis only.
	InstanceID string
}

// byProvider groups the probes of the sockets serving service by the plugin
// name they report, and says what is wrong with the others and with the
// failing ones. A socket that never said what it serves may serve either
// kind, and is a problem of both.
func byProvider(probes []PluginProbe, service string) (map[string][]PluginProbe, []string) {
	named := map[string][]PluginProbe{}
	var problems []string
	for _, p := range probes {
		if p.Info != nil && !serves(p.Info, service) {
			continue
		}
		if p.Err != nil {
			who := ""
			if p.Info != nil {
				who = " (plugin " + p.Info.GetProvider() + ")"
			}
			problems = append(problems, fmt.Sprintf("socket %s%s: %v", p.Endpoint, who, p.Err))
		}
		if p.Info != nil {
			named[p.Info.GetProvider()] = append(named[p.Info.GetProvider()], p)
		}
	}
	return named, problems
}

// duplicate says that the sockets ps report one plugin name.
func duplicate(name string, ps []PluginProbe) string {
	endpoints := make([]string, 0, len(ps))
	for _, p := range ps {
		endpoints = append(endpoints, p.Endpoint)
	}
	return fmt.Sprintf("plugin %s is reported by sockets %s; all are left out", name, strings.Join(endpoints, " and "))
}

// HostPlugins resolves the sockets' probes into the network plugins the
// host has, sorted by name, and the Host's NetworkPluginsReady condition
// (spec §3.4):
//   - a plugin that fails its check keeps its entry, with what it supports,
//     not ready; a socket that never answered has none (PluginUnavailable)
//   - two sockets reporting one plugin name are both left out
//     (DuplicatePlugin, which wins as the reason: a configuration error)
//   - each plugin's device kinds are narrowed to those the MachineRuntime
//     consumes (runtimeKinds): what the host can realize through it
//
// The condition is True when every plugin is listed and ready. Its message
// also names a plugin that shares no device kind with the MachineRuntime: it
// is advertised, with no device kind, and nothing can be attached through it.
func HostPlugins(probes []PluginProbe, runtimeKinds []corev1alpha1.DeviceKind) ([]HostPlugin, metav1.Condition) {
	named, problems := byProvider(probes, networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName)
	reason := runtimev1alpha1.ReasonPluginUnavailable
	var unusable []string
	var plugins []HostPlugin
	for _, name := range slices.Sorted(maps.Keys(named)) {
		ps := named[name]
		if len(ps) > 1 {
			problems = append(problems, duplicate(name, ps))
			reason = runtimev1alpha1.ReasonDuplicatePlugin
			continue
		}
		p, err := capability.ParsePlugin(ps[0].Info)
		if err != nil {
			problems = append(problems, fmt.Sprintf("socket %s: %v", ps[0].Endpoint, err))
			continue
		}
		offered := p.DeviceKinds
		p.DeviceKinds = slices.DeleteFunc(slices.Clone(offered), func(k corev1alpha1.DeviceKind) bool {
			return !slices.Contains(runtimeKinds, k)
		})
		if len(p.DeviceKinds) == 0 {
			unusable = append(unusable, fmt.Sprintf("plugin %s offers device kinds %v, none of which the MachineRuntime consumes (%v): nothing can be attached through it", name, offered, runtimeKinds))
		}
		plugins = append(plugins, HostPlugin{Endpoint: ps[0].Endpoint, Plugin: p, Ready: ps[0].Err == nil})
	}
	return plugins, pluginsCondition(runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ReasonNetworkPluginsReady,
		fmt.Sprintf("%d network plugin(s) serve", len(plugins)), reason, problems, unusable)
}

// pluginsCondition is a Host's condition of type kind: True for readyReason
// with message while there are no problems, else False for reason, naming
// them; notes are added either way.
func pluginsCondition(kind, readyReason, message, reason string, problems, notes []string) metav1.Condition {
	if len(problems) == 0 {
		return metav1.Condition{Type: kind, Status: metav1.ConditionTrue, Reason: readyReason, Message: strings.Join(append([]string{message}, notes...), "; ")}
	}
	return metav1.Condition{Type: kind, Status: metav1.ConditionFalse, Reason: reason, Message: strings.Join(append(problems, notes...), "; ")}
}

// HostVolumePlugins resolves the sockets' probes into the volume plugins
// the host has, sorted by name, and the Host's VolumePluginsReady
// condition, as HostPlugins does for network plugins. A driver more than
// one plugin claims, a failing or left out one included, is ambiguous in
// each (AmbiguousDriver): no volume is dispatched by it. A plugin that
// names no driver is returned, as it may hold attachments, but is a problem.
func HostVolumePlugins(probes []PluginProbe) ([]HostVolumePlugin, metav1.Condition) {
	named, problems := byProvider(probes, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName)
	claims := map[string][]string{}
	reason := runtimev1alpha1.ReasonPluginUnavailable
	var plugins []HostVolumePlugin
	for _, name := range slices.Sorted(maps.Keys(named)) {
		ps := named[name]
		var all []string
		for _, p := range ps {
			all = append(all, volumeDrivers(p.Info)...)
		}
		slices.Sort(all)
		for _, d := range slices.Compact(all) {
			claims[d] = append(claims[d], name)
		}
		if len(ps) > 1 {
			problems = append(problems, duplicate(name, ps))
			reason = runtimev1alpha1.ReasonDuplicatePlugin
			continue
		}
		if err := capability.ValidName(name); err != nil {
			problems = append(problems, fmt.Sprintf("socket %s: provider: %v", ps[0].Endpoint, err))
			continue
		}
		drivers := volumeDrivers(ps[0].Info)
		if len(drivers) == 0 {
			problems = append(problems, fmt.Sprintf("socket %s: plugin %s names no volume driver (%s)", ps[0].Endpoint, name, capability.VolumeDrivers))
		}
		plugins = append(plugins, HostVolumePlugin{Endpoint: ps[0].Endpoint, Name: name, Drivers: drivers, Ready: ps[0].Err == nil,
			InstanceID: ps[0].Info.GetInstanceId()})
	}
	for _, d := range slices.Sorted(maps.Keys(claims)) {
		if len(claims[d]) < 2 {
			continue
		}
		problems = append(problems, fmt.Sprintf("driver %s is claimed by plugins %s: no volume is dispatched by it", d, strings.Join(claims[d], " and ")))
		if reason != runtimev1alpha1.ReasonDuplicatePlugin {
			reason = runtimev1alpha1.ReasonAmbiguousDriver
		}
		for i := range plugins {
			if slices.Contains(plugins[i].Drivers, d) {
				plugins[i].Ambiguous = append(plugins[i].Ambiguous, d)
			}
		}
	}
	return plugins, pluginsCondition(runtimev1alpha1.ConditionVolumePluginsReady, runtimev1alpha1.ReasonVolumePluginsReady,
		fmt.Sprintf("%d volume plugin(s) serve", len(plugins)), reason, problems, nil)
}

// volumeDrivers are the volume connection drivers info lists, sorted.
func volumeDrivers(info *identityv1alpha1.GetInfoResponse) []string {
	var out []string
	for d := range strings.SplitSeq(info.GetCapabilities()[capability.VolumeDrivers], ",") {
		if d = strings.TrimSpace(d); d != "" {
			out = append(out, d)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// VolumePluginStatus is p as the Host advertises it in
// status.volumePlugins.
func VolumePluginStatus(p HostVolumePlugin) *runtimeac.VolumePluginApplyConfiguration {
	vp := runtimeac.VolumePlugin().WithName(p.Name).WithDrivers(p.Drivers...).WithAmbiguousDrivers(p.Ambiguous...).WithReady(p.Ready)
	if p.InstanceID != "" {
		vp.WithInstanceID(p.InstanceID)
	}
	return vp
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
	np := runtimeac.NetworkPlugin().WithName(p.Name).WithReady(p.Ready)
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
