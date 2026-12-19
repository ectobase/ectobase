// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package netclass decides whether a host's network plugin, or a pool
// profile's, can realize a NIC (network-plugins spec §4.2 rules 1–3): the
// plugin is there, every CEL selector the NIC's grant pinned is true for it,
// and it shares a device kind with the grant. The host scheduler and the
// central scheduler both use it; the NetworkAttachmentClass validation
// compiles selectors with it.
package netclass

import (
	"fmt"
	"slices"

	"github.com/ectobase/ectobase/eri/capability"
)

// Plugin is a network plugin as a host advertises it, or as a pool profile
// lists it.
type Plugin struct {
	Name       string
	Attributes map[string]capability.Value
	// DeviceKinds are the kinds the host realizes through it (API names,
	// e.g. "TAP").
	DeviceKinds []string
	// Capacity is how many NICs it takes on its host, 0 being none unless
	// Unlimited. A pool profile has none.
	Capacity int64
	// Unlimited: it takes any number of NICs (the Host's explicit marker).
	Unlimited bool
}

// NIC is what one network grant asks of a host's plugin.
type NIC struct {
	// Interface names the NIC in messages.
	Interface string
	// Plugin is the grant's pinned plugin.
	Plugin string
	// Selectors are its pinned CEL expressions; every one must be true.
	Selectors []string
	// DeviceKinds restrict the kinds; empty allows any.
	DeviceKinds []string
}

// Misfit says why a NIC cannot be realized by a set of plugins.
type Misfit struct {
	Interface, Plugin, Reason string
}

func (m *Misfit) Error() string { return fmt.Sprintf("interface %s: %s", m.Interface, m.Reason) }

// SharedKinds returns the kinds of offered that accepted allows, sorted:
// an empty accepted allows every one.
func SharedKinds(offered, accepted []string) []string {
	var shared []string
	for _, k := range offered {
		if len(accepted) == 0 || slices.Contains(accepted, k) {
			shared = append(shared, k)
		}
	}
	slices.Sort(shared)
	return slices.Compact(shared)
}

// Fit returns the plugin of plugins that realizes nic, or a *Misfit: rule 1,
// the plugin is among them; rule 2, every selector compiles and is true for
// it (a runtime error is no match, and its message the reason); rule 3, it
// shares a device kind with nic.
func Fit(nic NIC, plugins []Plugin) (Plugin, error) {
	misfit := func(format string, args ...any) error {
		return &Misfit{Interface: nic.Interface, Plugin: nic.Plugin, Reason: fmt.Sprintf(format, args...)}
	}
	if nic.Plugin == "" {
		return Plugin{}, misfit("the grant names no plugin")
	}
	i := slices.IndexFunc(plugins, func(p Plugin) bool { return p.Name == nic.Plugin })
	if i < 0 {
		return Plugin{}, misfit("plugin %s is not offered", nic.Plugin)
	}
	p := plugins[i]
	var act map[string]any // built once, for the first selector
	for _, expr := range nic.Selectors {
		s, err := Compile(expr)
		if err != nil {
			return Plugin{}, misfit("selector %s does not compile: %v", expr, err)
		}
		if act == nil {
			act = activation(p)
		}
		ok, err := s.matches(act)
		if err != nil {
			return Plugin{}, misfit("selector %s failed on plugin %s: %v", expr, p.Name, err)
		}
		if !ok {
			return Plugin{}, misfit("selector %s is false for plugin %s", expr, p.Name)
		}
	}
	if len(SharedKinds(p.DeviceKinds, nic.DeviceKinds)) == 0 {
		return Plugin{}, misfit("plugin %s offers device kinds %v and the grant accepts %v: they share no device kind", p.Name, p.DeviceKinds, nic.DeviceKinds)
	}
	return p, nil
}

// FitAll returns nil when plugins realize every NIC, else the first NIC's
// *Misfit.
func FitAll(nics []NIC, plugins []Plugin) error {
	for _, nic := range nics {
		if _, err := Fit(nic, plugins); err != nil {
			return err
		}
	}
	return nil
}
