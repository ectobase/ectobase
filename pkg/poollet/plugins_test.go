// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"errors"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

var (
	tap = corev1alpha1.DeviceKind_DEVICE_KIND_TAP
	vf  = corev1alpha1.DeviceKind_DEVICE_KIND_VF
)

func probe(endpoint, name string, kinds ...corev1alpha1.DeviceKind) PluginProbe {
	return PluginProbe{Endpoint: endpoint, Plugin: capability.Plugin{Name: name, DeviceKinds: kinds}}
}

func TestHostPlugins(t *testing.T) {
	plugins, ready := HostPlugins([]PluginProbe{probe("b", "routed.test", tap, vf), probe("a", "evpn.test", tap)}, []corev1alpha1.DeviceKind{tap})
	if len(plugins) != 2 || plugins[0].Name != "evpn.test" || plugins[1].Name != "routed.test" || plugins[1].Endpoint != "b" {
		t.Fatalf("plugins %+v: sorted by name, with their sockets", plugins)
	}
	if !slices.Equal(plugins[1].DeviceKinds, []corev1alpha1.DeviceKind{tap}) {
		t.Fatalf("routed's kinds %v: only those the MachineRuntime consumes", plugins[1].DeviceKinds)
	}
	if ready.Status != metav1.ConditionTrue || ready.Reason != runtimev1alpha1.ReasonNetworkPluginsReady {
		t.Fatalf("ready = %+v", ready)
	}

	failing := PluginProbe{Endpoint: "broken", Err: errors.New("does not serve NetworkPlugin")}
	plugins, ready = HostPlugins([]PluginProbe{probe("a", "evpn.test", tap), failing}, []corev1alpha1.DeviceKind{tap})
	if len(plugins) != 1 || ready.Status != metav1.ConditionFalse || ready.Reason != runtimev1alpha1.ReasonPluginUnavailable ||
		!strings.Contains(ready.Message, "socket broken") || !strings.Contains(ready.Message, "does not serve NetworkPlugin") {
		t.Fatalf("a failing socket: %+v, %+v", plugins, ready)
	}

	plugins, ready = HostPlugins([]PluginProbe{probe("a", "evpn.test", tap), probe("x", "twin.test", tap), probe("y", "twin.test", tap), failing}, []corev1alpha1.DeviceKind{tap})
	if len(plugins) != 1 || plugins[0].Name != "evpn.test" {
		t.Fatalf("both sockets of a duplicate name are left out: %+v", plugins)
	}
	if ready.Reason != runtimev1alpha1.ReasonDuplicatePlugin || !strings.Contains(ready.Message, "plugin twin.test is reported by sockets x and y") || !strings.Contains(ready.Message, "socket broken") {
		t.Fatalf("duplicate: %+v", ready)
	}

	if plugins, ready := HostPlugins(nil, nil); len(plugins) != 0 || ready.Status != metav1.ConditionTrue {
		t.Fatalf("no sockets: %+v %+v", plugins, ready)
	}
}

func TestAcceptedKinds(t *testing.T) {
	offered := []corev1alpha1.DeviceKind{vf, tap}
	if got := AcceptedKinds(offered, nil); !slices.Equal(got, []corev1alpha1.DeviceKind{tap, vf}) {
		t.Errorf("no restriction: %v", got)
	}
	if got := AcceptedKinds(offered, []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindVF}); !slices.Equal(got, []corev1alpha1.DeviceKind{vf}) {
		t.Errorf("restricted: %v", got)
	}
	if got := AcceptedKinds(offered, []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindMACVTAP}); len(got) != 0 {
		t.Errorf("nothing shared: %v", got)
	}
	if APIDeviceKind(tap) != runtimev1alpha1.DeviceKindTAP || ERIDeviceKind(runtimev1alpha1.DeviceKindVhostUser) != corev1alpha1.DeviceKind_DEVICE_KIND_VHOST_USER {
		t.Error("device kind names")
	}
}

func TestNetworkPluginStatus(t *testing.T) {
	np := NetworkPluginStatus(HostPlugin{Endpoint: "a", Plugin: capability.Plugin{Name: "evpn.test", Capacity: 8, DeviceKinds: []corev1alpha1.DeviceKind{tap},
		Attributes: map[string]capability.Value{"evpn.test/fabric": {String: ptr.To("default")}, "evpn.test/mtu": {Int: ptr.To(int64(9000))}}}})
	if *np.Name != "evpn.test" || *np.Capacity != 8 || !slices.Equal(np.DeviceKinds, []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}) {
		t.Fatalf("%+v", np)
	}
	if *np.Attributes["evpn.test/fabric"].String != "default" || *np.Attributes["evpn.test/mtu"].Int != 9000 {
		t.Fatalf("attributes %+v", np.Attributes)
	}
	if NetworkPluginStatus(HostPlugin{Plugin: capability.Plugin{Name: "x", DeviceKinds: []corev1alpha1.DeviceKind{tap}}}).Capacity != nil {
		t.Fatal("an unlimited plugin writes no capacity")
	}
}
