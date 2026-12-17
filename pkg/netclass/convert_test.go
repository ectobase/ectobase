// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package netclass

import (
	"reflect"
	"testing"

	"k8s.io/utils/ptr"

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
	nic := FromGrant(&runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth1", Plugin: "routed.test",
		DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindVF},
		Selectors:   []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "true"}}, {}}}})
	if !reflect.DeepEqual(nic, NIC{Interface: "eth1", Plugin: "routed.test", Selectors: []string{"true"}, DeviceKinds: []string{"VF"}}) {
		t.Fatalf("FromGrant = %+v", nic)
	}
}
