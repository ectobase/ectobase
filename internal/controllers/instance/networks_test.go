// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func pinned(m *computev1alpha1.Machine, epoch int64, iface, class, plugin string, live bool) runtimev1alpha1.NetworkAttachment {
	return runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: GrantName(m, epoch, iface), Labels: Labels(m, epoch)},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: class, Interface: iface, Epoch: epoch, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, LiveMigration: live,
			Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "plugin.name == '" + plugin + "'"}}}},
	}
}

func TestResolveNetworks(t *testing.T) {
	m := testMachine() // eth0 and eth1 of class evpn
	class := &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "evpn"}, Spec: networkingv1alpha1.NetworkAttachmentClassSpec{
		Plugin: "evpn.ectobase.dev", LiveMigration: true, HostFencing: networkingv1alpha1.HostFencingNotRequired, DeviceKinds: []networkingv1alpha1.DeviceKind{"TAP"},
		Selectors: []networkingv1alpha1.NetworkPluginSelector{{CEL: &networkingv1alpha1.CELSelector{Expression: "now"}}},
	}}
	classes := map[string]NetworkResolution{"evpn": ResolutionOfClass(class, "p1")}

	got, missing := ResolveNetworks(m, 1, nil, classes)
	want := NetworkResolution{PluginRef: runtimev1alpha1.NetworkPluginReference{Name: "evpn.ectobase.dev", UID: "p1"}, LiveMigration: true, HostFencing: runtimev1alpha1.HostFencingNotRequired, DeviceKinds: []runtimev1alpha1.DeviceKind{"TAP"},
		Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "now"}}}}
	if len(missing) != 0 || !reflect.DeepEqual(got["eth0"], want) || !reflect.DeepEqual(got["eth1"], want) {
		t.Fatalf("first grants from the class: %+v, missing %v", got, missing)
	}

	notRequired := pinned(m, 2, "eth0", "evpn", "older.test", false) // the highest epoch below 3 wins
	notRequired.Spec.HostFencing = runtimev1alpha1.HostFencingNotRequired
	grants := []runtimev1alpha1.NetworkAttachment{
		pinned(m, 1, "eth0", "evpn", "old.test", false),
		notRequired,
		pinned(m, 3, "eth1", "evpn", "current.test", true), // the grant at the epoch keeps its own
		pinned(m, 2, "eth1", "evpn", "stale.test", false),
	}
	got, missing = ResolveNetworks(m, 3, grants, nil)
	if len(missing) != 0 || got["eth0"].PluginRef.Name != "older.test" || got["eth0"].LiveMigration || got["eth0"].HostFencing != runtimev1alpha1.HostFencingNotRequired ||
		got["eth1"].PluginRef.Name != "current.test" || got["eth1"].HostFencing != "" {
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

// TestNetworksReads checks what networks reads: the grants at the epoch and
// at the epoch below by name past the cache, the Machine's grants listed
// past the cache only when an interface is still unresolved, and a class
// only for an interface no grant resolves, from the cache and else past it,
// with the class's plugin always past it: a grant pins its UID.
func TestNetworksReads(t *testing.T) {
	scheme := k8sruntime.NewScheme()
	for _, add := range []func(*k8sruntime.Scheme) error{runtimev1alpha1.AddToScheme, networkingv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	m := testMachine() // eth0 and eth1 of class evpn, at epoch 3 below
	grant := func(epoch int64, iface, class, plugin string) client.Object {
		na := pinned(m, epoch, iface, class, plugin, false)
		na.Namespace = m.Namespace
		return &na
	}
	fencing := func(plugin string, fencing networkingv1alpha1.HostFencing) client.Object {
		return &networkingv1alpha1.NetworkAttachmentClass{ObjectMeta: metav1.ObjectMeta{Name: "evpn"}, Spec: networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: plugin, HostFencing: fencing}}
	}
	class := func(plugin string) client.Object { return fencing(plugin, networkingv1alpha1.HostFencingNotRequired) }
	plugin := func(name string) client.Object {
		return &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name, UID: "plugin-uid"}}
	}
	fences := func(name string) client.Object {
		p := plugin(name).(*networkingv1alpha1.NetworkPlugin)
		p.Status.Capabilities = []string{networkingv1alpha1.NetworkPluginCapabilitySubjectFencing}
		return p
	}
	get := func(name string) string { return "get " + name }
	const list = "list grants"

	for _, tc := range []struct {
		name string
		// stored is what the apiserver holds; cached is what the cache shows
		// besides the grants (a class the cache may not show yet).
		stored, cached []client.Object
		epoch          int64
		want           map[string]string // interface: plugin
		missing        []MissingClass
		reads          []string
	}{{
		name:   "the grants at the epoch",
		stored: []client.Object{grant(3, "eth0", "evpn", "at.test"), grant(3, "eth1", "evpn", "at.test"), grant(2, "eth0", "evpn", "below.test")},
		cached: []client.Object{class("class.test"), plugin("class.test")},
		epoch:  3,
		want:   map[string]string{"eth0": "at.test", "eth1": "at.test"},
		reads:  []string{get("web-0.e3.eth0"), get("web-0.e3.eth1")},
	}, {
		name:   "the grants at the epoch below",
		stored: []client.Object{grant(3, "eth0", "evpn", "at.test"), grant(2, "eth1", "evpn", "below.test")},
		epoch:  3,
		want:   map[string]string{"eth0": "at.test", "eth1": "below.test"},
		reads:  []string{get("web-0.e3.eth0"), get("web-0.e3.eth1"), get("web-0.e2.eth1")},
	}, {
		name:   "an epoch gap falls through to the list",
		stored: []client.Object{grant(1, "eth0", "evpn", "gap.test"), grant(1, "eth1", "evpn", "gap.test")},
		cached: []client.Object{class("class.test"), plugin("class.test")},
		epoch:  3,
		want:   map[string]string{"eth0": "gap.test", "eth1": "gap.test"},
		reads:  []string{get("web-0.e3.eth0"), get("web-0.e3.eth1"), get("web-0.e2.eth0"), get("web-0.e2.eth1"), list},
	}, {
		name:   "a class change falls through to the class",
		stored: []client.Object{grant(2, "eth0", "routed", "routed.test"), grant(2, "eth1", "evpn", "below.test"), plugin("class.test")},
		cached: []client.Object{class("class.test")},
		epoch:  3,
		want:   map[string]string{"eth0": "class.test", "eth1": "below.test"},
		reads:  []string{get("web-0.e3.eth0"), get("web-0.e3.eth1"), get("web-0.e2.eth0"), get("web-0.e2.eth1"), list, "cached get evpn", get("class.test")},
	}, {
		name:   "the first grants at epoch 1 read the class",
		cached: []client.Object{class("class.test")},
		stored: []client.Object{plugin("class.test")},
		epoch:  1,
		want:   map[string]string{"eth0": "class.test", "eth1": "class.test"},
		reads:  []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("class.test")},
	}, {
		name:   "a plugin registered again, the cache still showing the earlier registration",
		stored: []client.Object{plugin("class.test")},
		cached: []client.Object{class("class.test"), &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: "class.test", UID: "earlier-uid"}}},
		epoch:  1,
		want:   map[string]string{"eth0": "class.test", "eth1": "class.test"},
		reads:  []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("class.test")},
	}, {
		name:   "a class the cache does not show yet is read past it",
		stored: []client.Object{class("stored.test"), plugin("stored.test")},
		epoch:  1,
		want:   map[string]string{"eth0": "stored.test", "eth1": "stored.test"},
		reads:  []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("evpn"), get("stored.test")},
	}, {
		name:    "a class whose plugin is not registered",
		cached:  []client.Object{class("ghost.test")},
		epoch:   1,
		missing: []MissingClass{{Interface: "eth0", Class: "evpn", Plugin: "ghost.test"}, {Interface: "eth1", Class: "evpn", Plugin: "ghost.test"}},
		reads:   []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("ghost.test")},
	}, {
		name:    "a class that requires host fencing its plugin does not declare, whatever the cache shows",
		cached:  []client.Object{fencing("class.test", ""), fences("class.test")},
		stored:  []client.Object{plugin("class.test")},
		epoch:   1,
		missing: []MissingClass{{Interface: "eth0", Class: "evpn", Plugin: "class.test", Unfenced: true}, {Interface: "eth1", Class: "evpn", Plugin: "class.test", Unfenced: true}},
		reads:   []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("class.test")},
	}, {
		name:   "a class that requires host fencing its plugin declares",
		cached: []client.Object{fencing("class.test", networkingv1alpha1.HostFencingRequired), plugin("class.test")},
		stored: []client.Object{fences("class.test")},
		epoch:  1,
		want:   map[string]string{"eth0": "class.test", "eth1": "class.test"},
		reads:  []string{get("web-0.e1.eth0"), get("web-0.e1.eth1"), list, "cached get evpn", get("class.test")},
	}, {
		name:   "grants to copy, whose class's plugin does not declare the host fencing they require",
		stored: []client.Object{grant(2, "eth0", "evpn", "class.test"), grant(2, "eth1", "evpn", "class.test"), plugin("class.test")},
		cached: []client.Object{fencing("class.test", "")},
		epoch:  3,
		want:   map[string]string{"eth0": "class.test", "eth1": "class.test"},
		reads:  []string{get("web-0.e3.eth0"), get("web-0.e3.eth1"), get("web-0.e2.eth0"), get("web-0.e2.eth1")},
	}, {
		name:    "an interface with neither a grant to copy nor a class",
		stored:  []client.Object{grant(2, "eth1", "evpn", "below.test")},
		epoch:   3,
		missing: []MissingClass{{Interface: "eth0", Class: "evpn"}},
		reads:   []string{get("web-0.e3.eth0"), get("web-0.e3.eth1"), get("web-0.e2.eth0"), get("web-0.e2.eth1"), list, "cached get evpn", get("evpn")},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var reads []string
			var grants []client.Object
			for _, o := range tc.stored {
				if _, ok := o.(*runtimev1alpha1.NetworkAttachment); ok {
					grants = append(grants, o)
				}
			}
			api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.stored...).WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					reads = append(reads, get(key.Name))
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
					reads = append(reads, list)
					return c.List(ctx, l, opts...)
				},
			}).Build()
			cache := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(grants, tc.cached...)...).WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					reads = append(reads, "cached get "+key.Name)
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()
			r := &Reconciler{Client: cache, APIReader: api}

			got, err := r.networks(context.Background(), m, tc.epoch)
			if !reflect.DeepEqual(reads, tc.reads) {
				t.Errorf("reads = %q, want %q", reads, tc.reads)
			}
			if tc.missing != nil {
				var notFound *ClassNotFoundError
				if !errors.As(err, &notFound) || !reflect.DeepEqual(notFound.Missing, tc.missing) {
					t.Fatalf("networks = %v, want a ClassNotFoundError of %v", err, tc.missing)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			plugins := map[string]string{}
			for iface, res := range got {
				plugins[iface] = res.PluginRef.Name
				if res.PluginRef.UID != "plugin-uid" {
					t.Errorf("%s pins the registration %s, want the current one", iface, res.PluginRef.UID)
				}
			}
			if !reflect.DeepEqual(plugins, tc.want) {
				t.Errorf("networks = %v, want %v", plugins, tc.want)
			}
		})
	}
}
