// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// NICs are what inst's interfaces ask of a host (netclass.FromGrant), from
// its grant copies nets by name, in the instance's order. An interface
// without a copy, or whose copy another incarnation of a Machine re-created
// under its name owns (see grantOf), is left out: Bindable holds such an
// instance back.
func NICs(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment) []netclass.NIC {
	var nics []netclass.NIC
	for _, iface := range inst.Spec.Interfaces {
		if na, ok := nets[iface.AttachmentName]; ok && grantOf(na, inst) {
			nics = append(nics, netclass.FromGrant(na))
		}
	}
	return nics
}

// PluginUsage counts, per host and plugin, the NICs of the instances bound
// to each host (terminating ones included: they hold their NICs until
// their computelet released them), by their grant copies' plugin. nets are
// the cell's network grant copies. A copy counts only for the instance
// that owns it (see grantOf), so a lingering copy of an earlier
// incarnation of a Machine re-created under its name is not counted.
func PluginUsage(instances []runtimev1alpha1.MachineInstance, nets map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment) map[string]map[string]int64 {
	used := map[string]map[string]int64{}
	for i := range instances {
		inst := &instances[i]
		if inst.Spec.HostRef == nil {
			continue
		}
		for _, iface := range inst.Spec.Interfaces {
			na, ok := nets[types.NamespacedName{Namespace: inst.Namespace, Name: iface.AttachmentName}]
			if !ok || na.Spec.PluginName() == "" || !grantOf(na, inst) {
				continue
			}
			host := inst.Spec.HostRef.Name
			if used[host] == nil {
				used[host] = map[string]int64{}
			}
			used[host][na.Spec.PluginName()]++
		}
	}
	return used
}

// HostMisfit is why one host cannot realize an instance's NICs.
type HostMisfit struct {
	Host, Reason string
}

// NetworkFit returns the hosts among hosts that can realize every NIC
// (network-plugins spec §4.2): rules 1–3 by netclass.Fit on a plugin that
// passed its last check, and rule 4, the plugin is unlimited, or the NICs on
// it of the instances bound to the host (used) plus the instance's own stay
// within its capacity. When none fits, it also returns why each host does
// not, sorted by host. A reason names the NICs and the plugin but not how
// many NICs are bound, so a bind elsewhere does not change it.
func NetworkFit(hosts []HostInfo, nics []netclass.NIC, used map[string]map[string]int64) ([]HostInfo, []HostMisfit) {
	if len(nics) == 0 {
		return hosts, nil
	}
	need := map[string]int64{}
	for _, nic := range nics {
		need[nic.Plugin]++
	}
	var fit []HostInfo
	var misfits []HostMisfit
	for _, h := range hosts {
		if why := hostMisfit(h, nics, need, used[h.Name]); why != "" {
			misfits = append(misfits, HostMisfit{Host: h.Name, Reason: why})
			continue
		}
		fit = append(fit, h)
	}
	if len(fit) > 0 {
		return fit, nil
	}
	slices.SortFunc(misfits, func(a, b HostMisfit) int { return strings.Compare(a.Host, b.Host) })
	return nil, misfits
}

func hostMisfit(h HostInfo, nics []netclass.NIC, need, used map[string]int64) string {
	for _, nic := range nics {
		if _, err := netclass.Fit(nic, h.NetworkPlugins); err != nil {
			return err.Error()
		}
		if slices.Contains(h.UnreadyPlugins, nic.Plugin) {
			return fmt.Sprintf("interface %s: network plugin %s fails its check", nic.Interface, nic.Plugin)
		}
	}
	for _, p := range h.NetworkPlugins {
		if n := need[p.Name]; n > 0 && !p.Unlimited && used[p.Name]+n > p.Capacity {
			var ifaces []string
			for _, nic := range nics {
				if nic.Plugin == p.Name {
					ifaces = append(ifaces, nic.Interface)
				}
			}
			return fmt.Sprintf("interface %s: plugin %s at capacity %d has no room for the instance's %d NIC(s) on it",
				strings.Join(ifaces, ", "), p.Name, p.Capacity, n)
		}
	}
	return ""
}

// The bounds of MisfitMessage, so a cell of many hosts still gets a
// short message.
const (
	maxMisfitReasons       = 5
	maxMisfitHostsPerGroup = 5
)

// MisfitMessage says why no host of cell realizes an instance: its NICs, its
// volumes' drivers, or a provider it needs. It groups the hosts by reason,
// sorted by reason. It lists at most maxMisfitReasons reasons, each with at
// most maxMisfitHostsPerGroup of its hosts (sorted), and counts the rest.
func MisfitMessage(cell string, misfits []HostMisfit) string {
	byReason := map[string][]string{}
	for _, m := range misfits {
		byReason[m.Reason] = append(byReason[m.Reason], m.Host)
	}
	var parts []string
	omitted := 0
	for _, reason := range slices.Sorted(maps.Keys(byReason)) {
		hosts := byReason[reason]
		if len(parts) == maxMisfitReasons {
			omitted += len(hosts)
			continue
		}
		slices.Sort(hosts)
		noun, more := "hosts", ""
		if len(hosts) == 1 {
			noun = "host"
		}
		if len(hosts) > maxMisfitHostsPerGroup {
			more = fmt.Sprintf(" and %d more", len(hosts)-maxMisfitHostsPerGroup)
			hosts = hosts[:maxMisfitHostsPerGroup]
		}
		parts = append(parts, fmt.Sprintf("%s (%s %s%s)", reason, noun, strings.Join(hosts, ", "), more))
	}
	if omitted > 0 {
		parts = append(parts, fmt.Sprintf("and %d more host(s) for other reasons", omitted))
	}
	return fmt.Sprintf("no live host of cell %s can realize the instance: %s", cell, strings.Join(parts, "; "))
}

// UnplacedMessage says why inst is bound to no host of cell: when no host
// realizes it (misfits), MisfitMessage, else NoFitMessage.
// Either way it names the hosts that rejected inst (RejectedHint).
func UnplacedMessage(inst *runtimev1alpha1.MachineInstance, cell string, misfits []HostMisfit) string {
	if len(misfits) == 0 {
		return NoFitMessage(inst, cell)
	}
	msg := MisfitMessage(cell, misfits)
	if hint := RejectedHint(inst, cell); hint != "" {
		msg += "; " + hint
	}
	return msg
}
