// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	apiruntime "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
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
	// ERI's absent or 0 capacity is unlimited: the Host says so explicitly
	// (B7.4b review, I5).
	if u := NetworkPluginStatus(HostPlugin{Plugin: capability.Plugin{Name: "x", DeviceKinds: []corev1alpha1.DeviceKind{tap}}}); u.Capacity != nil || u.Unlimited == nil || !*u.Unlimited {
		t.Fatalf("an unlimited plugin: %+v", u)
	}
	if np.Unlimited != nil {
		t.Fatal("a finite plugin is marked unlimited")
	}
}

// A plugin that shares no device kind with the MachineRuntime is still
// advertised (the host realizes nothing through it, and the schedulers see
// that), and the condition names it, staying True.
func TestHostPluginsNamesAPluginWithoutAKindTheRuntimeConsumes(t *testing.T) {
	plugins, ready := HostPlugins([]PluginProbe{probe("a", "evpn.test", tap), probe("b", "sriov.test", vf)}, []corev1alpha1.DeviceKind{tap})
	if len(plugins) != 2 || len(plugins[1].DeviceKinds) != 0 {
		t.Fatalf("plugins %+v, want both, sriov.test with no kind", plugins)
	}
	if ready.Status != metav1.ConditionTrue || !strings.Contains(ready.Message, "sriov.test") || !strings.Contains(ready.Message, "DEVICE_KIND_VF") {
		t.Fatalf("ready = %+v, want True naming sriov.test and the kinds it offers", ready)
	}

	failing := PluginProbe{Endpoint: "broken", Err: errors.New("does not serve NetworkPlugin")}
	_, ready = HostPlugins([]PluginProbe{probe("b", "sriov.test", vf), failing}, []corev1alpha1.DeviceKind{tap})
	if ready.Status != metav1.ConditionFalse || !strings.Contains(ready.Message, "sriov.test") || !strings.Contains(ready.Message, "socket broken") {
		t.Fatalf("ready = %+v, want False naming the broken socket and sriov.test", ready)
	}
}

// What HostPlugins resolves from an Identity at the parser's bounds (the
// most attributes, the longest key, string and version, a 63-character
// name) is a Host status the apiserver accepts: the parser in
// eri/capability and the API's validation agree.
func TestHostPluginsAtTheBoundsPassHostValidation(t *testing.T) {
	// A key of capability.MaxKeyLength: a 253-character subdomain prefix
	// and a 63-character name.
	prefix := strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 61)
	longKey := prefix + "/" + strings.Repeat("k", 63)
	if len(longKey) != capability.MaxKeyLength {
		t.Fatalf("the long key has %d characters, want %d", len(longKey), capability.MaxKeyLength)
	}
	longString := strings.Repeat("s", capability.MaxValueLength)
	longVersion := "1.2.3-" + strings.Repeat("r", capability.MaxValueLength-len("1.2.3-"))
	caps := map[string]string{
		"eri.ectobase.dev/device-kinds": "DEVICE_KIND_TAP,DEVICE_KIND_VF",
		"eri.ectobase.dev/capacity":     "int:9000",
		longKey:                         longString,
		"bounds.test/version":           "version:" + longVersion,
		"bounds.test/int":               "int:-9223372036854775808",
		"bounds.test/bool":              "bool:true",
	}
	for i := len(caps) - 2; i < capability.MaxAttributes; i++ {
		caps[fmt.Sprintf("bounds.test/attr-%02d", i)] = longString
	}
	name := strings.Repeat("n", capability.MaxNameLength)
	plugin, err := capability.ParsePlugin(&identityv1alpha1.GetInfoResponse{Provider: name, Capabilities: caps})
	if err != nil {
		t.Fatalf("the Identity at the bounds does not parse: %v", err)
	}
	if len(plugin.Attributes) != capability.MaxAttributes {
		t.Fatalf("%d attributes, want %d", len(plugin.Attributes), capability.MaxAttributes)
	}

	plugins, _ := HostPlugins([]PluginProbe{{Endpoint: "bounds", Plugin: plugin}}, []corev1alpha1.DeviceKind{tap, vf})
	host := &apiruntime.Host{Spec: apiruntime.HostSpec{Resources: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi"),
	}}}
	for _, p := range plugins {
		raw, err := json.Marshal(NetworkPluginStatus(p))
		if err != nil {
			t.Fatal(err)
		}
		var versioned runtimev1alpha1.NetworkPlugin
		if err := json.Unmarshal(raw, &versioned); err != nil {
			t.Fatal(err)
		}
		var internal apiruntime.NetworkPlugin
		if err := runtimev1alpha1.Convert_v1alpha1_NetworkPlugin_To_runtime_NetworkPlugin(&versioned, &internal, nil); err != nil {
			t.Fatal(err)
		}
		host.Status.NetworkPlugins = append(host.Status.NetworkPlugins, internal)
	}
	if errs := host.Validate(context.Background()); len(errs) > 0 {
		t.Fatalf("the Host status HostPlugins gives at the bounds is rejected: %v", errs.ToAggregate())
	}
}
