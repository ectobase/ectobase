// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/pkg/netclass"
)

func TestNetworkFit(t *testing.T) {
	evpn := netclass.Plugin{Name: "evpn.test", DeviceKinds: []string{"TAP"}, Unlimited: true}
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
	want := []HostMisfit{
		{Host: "h-dual", Reason: "interface eth1: plugin routed.test at capacity 2 has no room for the instance's 1 NIC(s) on it"},
		{Host: "h-evpn", Reason: "interface eth1: plugin routed.test is not offered"},
		{Host: "h-routed", Reason: "interface eth0: plugin evpn.test is not offered"},
	}
	if !reflect.DeepEqual(misfits, want) {
		t.Fatalf("misfits:\n%v\nwant:\n%v", misfits, want)
	}
	if fit, _ := NetworkFit(hosts, nics, map[string]map[string]int64{"h-dual": {"routed.test": 1}}); len(fit) != 1 {
		t.Fatalf("one NIC bound of two: room for one more: %v", hostNames(fit))
	}
}

// A plugin that fails its check is still listed on its Host, and takes no
// new NIC.
func TestNetworkFitNeedsAReadyPlugin(t *testing.T) {
	evpn := netclass.Plugin{Name: "evpn.test", DeviceKinds: []string{"TAP"}, Unlimited: true}
	hosts := []HostInfo{{Name: "h", NetworkPlugins: []netclass.Plugin{evpn}, UnreadyPlugins: []string{"evpn.test"}}}
	fit, misfits := NetworkFit(hosts, []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test"}}, nil)
	want := []HostMisfit{{Host: "h", Reason: "interface eth0: network plugin evpn.test fails its check"}}
	if len(fit) != 0 || !reflect.DeepEqual(misfits, want) {
		t.Fatalf("fit %v, misfits %v; want %v", hostNames(fit), misfits, want)
	}
	if fit, _ := NetworkFit(hosts, nil, nil); len(fit) != 1 {
		t.Fatal("an instance without NICs does not fit a host whose network plugin is down")
	}
}

func TestNetworkFitTwoNICsOnOnePlugin(t *testing.T) {
	hosts := []HostInfo{{Name: "h", NetworkPlugins: []netclass.Plugin{{Name: "routed.test", DeviceKinds: []string{"TAP"}, Capacity: 2}}}}
	nics := []netclass.NIC{{Interface: "eth0", Plugin: "routed.test"}, {Interface: "eth1", Plugin: "routed.test"}}

	_, misfits := NetworkFit(hosts, nics, map[string]map[string]int64{"h": {"routed.test": 1}})
	want := []HostMisfit{{Host: "h", Reason: "interface eth0, eth1: plugin routed.test at capacity 2 has no room for the instance's 2 NIC(s) on it"}}
	if !reflect.DeepEqual(misfits, want) {
		t.Fatalf("capacity 2, 1 bound, 2 needed: misfits %v, want %v", misfits, want)
	}
	if fit, misfits := NetworkFit(hosts, nics, nil); len(fit) != 1 || misfits != nil {
		t.Fatalf("capacity 2, none bound, 2 needed: fit %v, misfits %v", hostNames(fit), misfits)
	}
}

func TestNetworkFitSelectorRuntimeError(t *testing.T) {
	hosts := []HostInfo{{Name: "h", NetworkPlugins: []netclass.Plugin{{Name: "evpn.test", DeviceKinds: []string{"TAP"},
		Attributes: map[string]capability.Value{"evpn.test/fabric": {String: ptr.To("default")}}}}}}
	nics := []netclass.NIC{{Interface: "eth0", Plugin: "evpn.test", Selectors: []string{`plugin.attributes["evpn.test/zone"].string == "a"`}}}

	fit, misfits := NetworkFit(hosts, nics, nil)
	if len(fit) != 0 || len(misfits) != 1 || misfits[0].Host != "h" ||
		!strings.HasPrefix(misfits[0].Reason, `interface eth0: selector plugin.attributes["evpn.test/zone"].string == "a" failed on plugin evpn.test: `) {
		t.Fatalf("a selector reading a missing attribute is a misfit with its error: fit %v, misfits %v", hostNames(fit), misfits)
	}
}

func TestMisfitMessage(t *testing.T) {
	routed := netclass.Plugin{Name: "routed.test", DeviceKinds: []string{"TAP"}, Capacity: 2}
	hosts := []HostInfo{{Name: "h-full", NetworkPlugins: []netclass.Plugin{routed}}}
	for i := range 30 {
		hosts = append(hosts, HostInfo{Name: fmt.Sprintf("h-%02d", i)})
	}
	nics := []netclass.NIC{{Interface: "eth0", Plugin: "routed.test"}}

	_, misfits := NetworkFit(hosts, nics, map[string]map[string]int64{"h-full": {"routed.test": 2}})
	msg := MisfitMessage("p", misfits)
	want := "no live host of cell p can realize the instance: " +
		"interface eth0: plugin routed.test at capacity 2 has no room for the instance's 1 NIC(s) on it (host h-full); " +
		"interface eth0: plugin routed.test is not offered (hosts h-00, h-01, h-02, h-03, h-04 and 25 more)"
	if msg != want {
		t.Fatalf("message:\n%s\nwant:\n%s", msg, want)
	}

	_, misfits = NetworkFit(hosts, nics, map[string]map[string]int64{"h-full": {"routed.test": 3}})
	if again := MisfitMessage("p", misfits); again != msg {
		t.Fatalf("a bind elsewhere changes the message:\n%s\n%s", again, msg)
	}

	// Many reasons: at most maxMisfitReasons are listed, the rest counted.
	var many []HostMisfit
	for i := range 8 {
		many = append(many, HostMisfit{Host: fmt.Sprintf("h-%d", i), Reason: fmt.Sprintf("interface eth0: reason %d", i)},
			HostMisfit{Host: fmt.Sprintf("g-%d", i), Reason: fmt.Sprintf("interface eth0: reason %d", i)})
	}
	msg = MisfitMessage("p", many)
	if strings.Count(msg, "reason ") != maxMisfitReasons || !strings.HasSuffix(msg, "; and 6 more host(s) for other reasons") {
		t.Fatalf("many reasons are not bounded: %s", msg)
	}
	if !strings.Contains(msg, "interface eth0: reason 0 (hosts g-0, h-0)") {
		t.Fatalf("hosts of one reason are grouped, sorted: %s", msg)
	}
}

func TestPluginUsageAndNICs(t *testing.T) {
	na := func(name, plugin string, owner types.UID) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name,
			OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: strings.Split(name, ".")[0], UID: owner}}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: strings.Split(name, ".")[1], PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}}}
	}
	nets := map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment{
		{Namespace: "t", Name: "a.eth0"}: na("a.eth0", "evpn.test", "uid-a"),
		{Namespace: "t", Name: "a.eth1"}: na("a.eth1", "routed.test", "uid-a"),
		{Namespace: "t", Name: "b.eth0"}: na("b.eth0", "routed.test", "uid-b"),
		// A lingering copy of an earlier incarnation of d, whose new instance
		// copy names it before the broker replaced it.
		{Namespace: "t", Name: "d.eth0"}: na("d.eth0", "routed.test", "uid-d-earlier"),
	}
	inst := func(name, host string, ifaces ...string) runtimev1alpha1.MachineInstance {
		i := runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name, UID: types.UID("uid-" + name)}}
		if host != "" {
			i.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: "host-uid", Generation: "x"}
		}
		for _, f := range ifaces {
			i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: f, AttachmentName: name + "." + f})
		}
		return i
	}
	used := PluginUsage([]runtimev1alpha1.MachineInstance{inst("a", "h1", "eth0", "eth1"), inst("b", "h1", "eth0"), inst("c", "", "eth0"), inst("d", "h1", "eth0")}, nets)
	if !reflect.DeepEqual(used, map[string]map[string]int64{"h1": {"evpn.test": 1, "routed.test": 2}}) {
		t.Fatalf("usage %v: a copy another incarnation owns is not counted", used)
	}
	a := inst("a", "", "eth0", "eth1")
	byName := map[string]*runtimev1alpha1.NetworkAttachment{"a.eth0": nets[types.NamespacedName{Namespace: "t", Name: "a.eth0"}]}
	if got := NICs(&a, byName); len(got) != 1 || got[0].Interface != "eth0" || got[0].Plugin != "evpn.test" {
		t.Fatalf("NICs %+v: an interface without a copy is left out", got)
	}
	d := inst("d", "", "eth0")
	lingering := map[string]*runtimev1alpha1.NetworkAttachment{"d.eth0": nets[types.NamespacedName{Namespace: "t", Name: "d.eth0"}]}
	if got := NICs(&d, lingering); len(got) != 0 {
		t.Fatalf("NICs %+v: a copy another incarnation owns is left out", got)
	}
}

func TestUnplacedMessage(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web",
		Annotations: map[string]string{runtimev1alpha1.AnnotationRejectedHosts: "h-a"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 1, Class: runtimev1alpha1.InstanceClass{Name: "small"}}}
	misfits := []HostMisfit{{Host: "h-b", Reason: "interface eth0: plugin evpn.test is not offered"}}

	msg := UnplacedMessage(inst, "p", misfits)
	if !strings.HasPrefix(msg, MisfitMessage("p", misfits)+"; hosts h-a rejected it") ||
		!strings.Contains(msg, "annotate the Machine compute.ectobase.dev/recover=1 to move it to a new epoch") {
		t.Fatalf("a rejected instance's network misfits keep the rejection hint: %s", msg)
	}
	if msg := UnplacedMessage(inst, "p", nil); msg != NoFitMessage(inst, "p") {
		t.Fatalf("without misfits: %s", msg)
	}
	inst.Annotations = nil
	if msg := UnplacedMessage(inst, "p", misfits); msg != MisfitMessage("p", misfits) {
		t.Fatalf("not rejected: %s", msg)
	}
}

// TestNetworkFitZeroSlots (B7.4b review, I5): a plugin is unlimited only by
// its explicit marker; one of 0 slots has no room.
func TestNetworkFitZeroSlots(t *testing.T) {
	nics := []netclass.NIC{{Interface: "eth0", Plugin: "vf.test"}}
	none := []HostInfo{{Name: "h", NetworkPlugins: []netclass.Plugin{{Name: "vf.test", DeviceKinds: []string{"TAP"}}}}}
	if fit, _ := NetworkFit(none, nics, nil); len(fit) != 0 {
		t.Fatalf("a plugin of 0 slots took a NIC: %v", hostNames(fit))
	}
	unlimited := []HostInfo{{Name: "h", NetworkPlugins: []netclass.Plugin{{Name: "vf.test", DeviceKinds: []string{"TAP"}, Unlimited: true}}}}
	if fit, _ := NetworkFit(unlimited, nics, map[string]map[string]int64{"h": {"vf.test": 1000}}); len(fit) != 1 {
		t.Fatal("an unlimited plugin has no room")
	}
}
