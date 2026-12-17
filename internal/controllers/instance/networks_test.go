// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func pinned(m *computev1alpha1.Machine, epoch int64, iface, class, plugin string, live bool) runtimev1alpha1.NetworkAttachment {
	return runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: GrantName(m, epoch, iface), Labels: Labels(m, epoch)},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: class, Interface: iface, Epoch: epoch, Plugin: plugin, LiveMigration: live,
			Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "plugin.name == '" + plugin + "'"}}}},
	}
}

func TestResolveNetworks(t *testing.T) {
	m := testMachine() // eth0 and eth1 of class evpn
	class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "evpn"}, Spec: networkingv1alpha1.NetworkAttachmentClassSpec{
		Plugin: "evpn.ectobase.dev", LiveMigration: true, DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"},
		Selectors: []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: "now"}}},
	}}
	classes := map[string]*networkingv1alpha1.NetworkAttachmentClass{"evpn": class}

	got, missing := ResolveNetworks(m, 1, nil, classes)
	want := NetworkResolution{Plugin: "evpn.ectobase.dev", LiveMigration: true, DeviceKinds: []runtimev1alpha1.DeviceKind{"TAP"},
		Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "now"}}}}
	if len(missing) != 0 || !reflect.DeepEqual(got["eth0"], want) || !reflect.DeepEqual(got["eth1"], want) {
		t.Fatalf("first grants from the class: %+v, missing %v", got, missing)
	}

	grants := []runtimev1alpha1.NetworkAttachment{
		pinned(m, 1, "eth0", "evpn", "old.test", false),
		pinned(m, 2, "eth0", "evpn", "older.test", false),  // the highest epoch below 3 wins
		pinned(m, 3, "eth1", "evpn", "current.test", true), // the grant at the epoch keeps its own
		pinned(m, 2, "eth1", "evpn", "stale.test", false),
	}
	got, missing = ResolveNetworks(m, 3, grants, nil)
	if len(missing) != 0 || got["eth0"].Plugin != "older.test" || got["eth0"].LiveMigration || got["eth1"].Plugin != "current.test" {
		t.Fatalf("later epochs copy the grants: %+v, missing %v", got, missing)
	}

	other := pinned(m, 2, "eth0", "routed", "routed.test", false) // another class: an interface re-added under its name
	foreign := pinned(m, 2, "eth1", "evpn", "foreign.test", false)
	foreign.Labels[runtimev1alpha1.LabelMachineUID] = "another-incarnation"
	got, missing = ResolveNetworks(m, 3, []runtimev1alpha1.NetworkAttachment{other, foreign}, nil)
	if len(got) != 0 || !reflect.DeepEqual(missing, []string{"eth0", "eth1"}) {
		t.Fatalf("a grant of another class or incarnation is not copied, and without the class nothing resolves: %+v, missing %v", got, missing)
	}
}
