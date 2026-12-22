// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"reflect"
	"testing"

	"k8s.io/utils/ptr"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/pkg/netclass"
)

func TestNetworkProfiles(t *testing.T) {
	evpn := func(capacity int64) netclass.Plugin {
		return netclass.Plugin{Name: "evpn.test", DeviceKinds: []string{"TAP"}, Capacity: capacity,
			Attributes: map[string]capability.Value{"evpn.test/fabric": {String: ptr.To("default")}}}
	}
	routed := netclass.Plugin{Name: "routed.test", DeviceKinds: []string{"VF", "TAP"}}
	got := NetworkProfiles([]hostscheduler.HostInfo{
		{Name: "a", NetworkPlugins: []netclass.Plugin{evpn(0)}},
		{Name: "b", NetworkPlugins: []netclass.Plugin{evpn(8)}},         // the same profile: capacity is left out
		{Name: "c", NetworkPlugins: []netclass.Plugin{routed, evpn(0)}}, // plugins sorted by name
		{Name: "d", NetworkPlugins: []netclass.Plugin{evpn(0), routed}}, // the same as c
		{Name: "e"}, // no plugins, no profile
		// One that fails its check is left out: f is as a, g has none.
		{Name: "f", NetworkPlugins: []netclass.Plugin{evpn(0), routed}, UnreadyPlugins: []string{"routed.test"}},
		{Name: "g", NetworkPlugins: []netclass.Plugin{routed}, UnreadyPlugins: []string{"routed.test"}},
	})
	evpnProfile := computev1alpha1.CellNetworkPlugin{Name: "evpn.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP"},
		Attributes: map[string]computev1alpha1.NetworkPluginAttribute{"evpn.test/fabric": {String: ptr.To("default")}}}
	routedProfile := computev1alpha1.CellNetworkPlugin{Name: "routed.test", DeviceKinds: []computev1alpha1.DeviceKind{"TAP", "VF"}}
	// Sorted by JSON form: after the shared first plugin, "," (another
	// plugin follows) sorts before "]".
	want := []computev1alpha1.CellNetworkProfile{
		{Plugins: []computev1alpha1.CellNetworkPlugin{evpnProfile, routedProfile}},
		{Plugins: []computev1alpha1.CellNetworkPlugin{evpnProfile}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NetworkProfiles =\n%+v\nwant\n%+v", got, want)
	}
	if got := NetworkProfiles(nil); got != nil {
		t.Fatalf("no hosts: %+v", got)
	}
}
