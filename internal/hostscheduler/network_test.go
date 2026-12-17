// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/netclass"
)

func TestNetworkFit(t *testing.T) {
	evpn := netclass.Plugin{Name: "evpn.test", DeviceKinds: []string{"TAP"}}
	routed := netclass.Plugin{Name: "routed.test", DeviceKinds: []string{"TAP"}, Capacity: 2}
	hosts := []HostInfo{
		{Name: "h-evpn", NetworkPlugins: []netclass.Plugin{evpn}},
		{Name: "h-routed", NetworkPlugins: []netclass.Plugin{routed}},
		{Name: "h-dual", NetworkPlugins: []netclass.Plugin{evpn, routed}},
	}
	nics := []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test"}, {Interface: "eth1", Plugin: "routed.test"}}

	fit, misfits := NetworkFit(hosts, nics, nil)
	if len(fit) != 1 || fit[0].Name != "h-dual" || misfits != nil {
		t.Fatalf("fit %v, misfits %v: only the dual host realizes both NICs", hostNames(fit), misfits)
	}
	if fit, _ := NetworkFit(hosts, nil, nil); len(fit) != 3 {
		t.Fatalf("an instance without NICs fits every host: %v", hostNames(fit))
	}

	_, misfits = NetworkFit(hosts, nics, map[string]map[string]int64{"h-dual": {"routed.test": 2}})
	want := []string{
		"host h-dual: interface eth1: plugin routed.test takes 2 NIC(s), 2 are bound, and the instance needs 1",
		"host h-evpn: interface eth1: plugin routed.test is not offered",
		"host h-routed: interface eth0: plugin evpn.test is not offered",
	}
	if !reflect.DeepEqual(misfits, want) {
		t.Fatalf("misfits:\n%s\nwant:\n%s", strings.Join(misfits, "\n"), strings.Join(want, "\n"))
	}
	if fit, _ := NetworkFit(hosts, nics, map[string]map[string]int64{"h-dual": {"routed.test": 1}}); len(fit) != 1 {
		t.Fatalf("one NIC bound of two: room for one more: %v", hostNames(fit))
	}
}

func TestPluginUsageAndNICs(t *testing.T) {
	na := func(name, plugin string) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: strings.Split(name, ".")[1], Plugin: plugin}}
	}
	nets := map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment{
		{Namespace: "t", Name: "a.eth0"}: na("a.eth0", "evpn.test"),
		{Namespace: "t", Name: "a.eth1"}: na("a.eth1", "routed.test"),
		{Namespace: "t", Name: "b.eth0"}: na("b.eth0", "routed.test"),
	}
	inst := func(name, host string, ifaces ...string) runtimev1alpha1.MachineInstance {
		i := runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name}}
		if host != "" {
			i.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
		}
		for _, f := range ifaces {
			i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: f, AttachmentName: name + "." + f})
		}
		return i
	}
	used := PluginUsage([]runtimev1alpha1.MachineInstance{inst("a", "h1", "eth0", "eth1"), inst("b", "h1", "eth0"), inst("c", "", "eth0")}, nets)
	if !reflect.DeepEqual(used, map[string]map[string]int64{"h1": {"evpn.test": 1, "routed.test": 2}}) {
		t.Fatalf("usage %v", used)
	}
	a := inst("a", "", "eth0", "eth1")
	byName := map[string]*runtimev1alpha1.NetworkAttachment{"a.eth0": nets[types.NamespacedName{Namespace: "t", Name: "a.eth0"}]}
	if got := NICs(&a, byName); len(got) != 1 || got[0].Interface != "eth0" || got[0].Plugin != "evpn.test" {
		t.Fatalf("NICs %+v: an interface without a copy is left out", got)
	}
}
