// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// NICs are what inst's interfaces ask of a host (netclass.FromGrant), from
// its grant copies nets by name, in the instance's order. An interface
// without a copy is left out: Bindable holds such an instance back.
func NICs(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment) []netclass.NIC {
	var nics []netclass.NIC
	for _, iface := range inst.Spec.Interfaces {
		if na, ok := nets[iface.AttachmentName]; ok {
			nics = append(nics, netclass.FromGrant(na))
		}
	}
	return nics
}

// PluginUsage counts, per host and plugin, the NICs of the instances bound
// to each host (terminating ones included: they hold their NICs until
// their poollet released them), by their grant copies' plugin. nets are
// the pool's network grant copies.
func PluginUsage(instances []runtimev1alpha1.MachineInstance, nets map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment) map[string]map[string]int64 {
	used := map[string]map[string]int64{}
	for i := range instances {
		inst := &instances[i]
		if inst.Spec.HostRef == nil {
			continue
		}
		for _, iface := range inst.Spec.Interfaces {
			na, ok := nets[types.NamespacedName{Namespace: inst.Namespace, Name: iface.AttachmentName}]
			if !ok || na.Spec.Plugin == "" {
				continue
			}
			host := inst.Spec.HostRef.Name
			if used[host] == nil {
				used[host] = map[string]int64{}
			}
			used[host][na.Spec.Plugin]++
		}
	}
	return used
}

// NetworkFit returns the hosts among hosts that can realize every NIC
// (network-plugins spec §4.2): rules 1–3 by netclass.Fit, and rule 4, each
// plugin's capacity is 0 or the NICs on it of the instances bound to the
// host (used) plus the instance's own stay within it. When none fits, it
// also returns why each host does not, sorted.
func NetworkFit(hosts []HostInfo, nics []netclass.NIC, used map[string]map[string]int64) ([]HostInfo, []string) {
	if len(nics) == 0 {
		return hosts, nil
	}
	need := map[string]int64{}
	for _, nic := range nics {
		need[nic.Plugin]++
	}
	var fit []HostInfo
	var misfits []string
	for _, h := range hosts {
		if why := hostMisfit(h, nics, need, used[h.Name]); why != "" {
			misfits = append(misfits, fmt.Sprintf("host %s: %s", h.Name, why))
			continue
		}
		fit = append(fit, h)
	}
	if len(fit) > 0 {
		return fit, nil
	}
	slices.Sort(misfits)
	return nil, misfits
}

func hostMisfit(h HostInfo, nics []netclass.NIC, need, used map[string]int64) string {
	for _, nic := range nics {
		if _, err := netclass.Fit(nic, h.NetworkPlugins); err != nil {
			return err.Error()
		}
	}
	for _, p := range h.NetworkPlugins {
		if n := need[p.Name]; n > 0 && p.Capacity > 0 && used[p.Name]+n > p.Capacity {
			var ifaces []string
			for _, nic := range nics {
				if nic.Plugin == p.Name {
					ifaces = append(ifaces, nic.Interface)
				}
			}
			return fmt.Sprintf("interface %s: plugin %s takes %d NIC(s), %d are bound, and the instance needs %d",
				strings.Join(ifaces, ", "), p.Name, p.Capacity, used[p.Name], n)
		}
	}
	return ""
}

// NetworkMisfitMessage says why no host of pool realizes an instance's NICs.
func NetworkMisfitMessage(pool string, misfits []string) string {
	return fmt.Sprintf("no live host of pool %s can realize the instance's interfaces: %s", pool, strings.Join(misfits, "; "))
}
