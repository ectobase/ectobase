// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"reflect"
	"testing"

	"k8s.io/utils/ptr"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
)

func TestFromHostAndGrant(t *testing.T) {
	got := FromHost(runtimev1alpha1.NetworkPlugin{Name: "evpn.test", Capacity: 4, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP},
		Attributes: map[string]runtimev1alpha1.NetworkPluginAttribute{"evpn.test/fabric": {String: ptr.To("default")}}})
	want := Plugin{Name: "evpn.test", Capacity: 4, DeviceKinds: []string{"TAP"}, Attributes: map[string]capability.Value{"evpn.test/fabric": {String: ptr.To("default")}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FromHost = %+v, want %+v", got, want)
	}
	nic := FromGrant(&runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth1", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "routed.test", UID: "plugin-uid"},
		DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindVF},
		Selectors:   []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "true"}}, {}}}})
	if !reflect.DeepEqual(nic, NIC{Interface: "eth1", Plugin: "routed.test", Selectors: []string{"true"}, DeviceKinds: []string{"VF"}}) {
		t.Fatalf("FromGrant = %+v", nic)
	}
}

func TestProfileRoundTrip(t *testing.T) {
	p := Plugin{Name: "evpn.test", DeviceKinds: []string{"VF", "TAP"}, Capacity: 9, Attributes: map[string]capability.Value{"evpn.test/v": {Version: ptr.To("1.2.3")}}}
	prof := ToProfile(p)
	if prof.Name != "evpn.test" || !reflect.DeepEqual(prof.DeviceKinds, []computev1alpha1.DeviceKind{"TAP", "VF"}) || *prof.Attributes["evpn.test/v"].Version != "1.2.3" {
		t.Fatalf("ToProfile = %+v", prof)
	}
	back := FromProfile(prof)
	p.Capacity, p.DeviceKinds = 0, []string{"TAP", "VF"}
	if !reflect.DeepEqual(back, p) {
		t.Fatalf("FromProfile(ToProfile) = %+v, want %+v (no capacity)", back, p)
	}
}
