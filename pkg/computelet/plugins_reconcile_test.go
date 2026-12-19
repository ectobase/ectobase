// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("network plugin advertisement", func() {
	ctx := context.Background()

	It("advertises each socket's plugin on its Host, leaves out a failing and a duplicated one, says why, and stays Ready", func() {
		routed := fake.NewNetworkPlugin()
		routed.Provider = "routed.test"
		routed.SetCapability("routed.test/mtu", "int:9000")
		routed.SetCapability("eri.ectobase.dev/capacity", "8")
		broken := fake.NewNetworkPlugin()
		broken.SetIdentity(broken.Provider, nil)
		twinA, twinB := fake.NewNetworkPlugin(), fake.NewNetworkPlugin()
		twinA.Provider, twinB.Provider = "twin.test", "twin.test"
		h := newFakeHost()
		h.start(func(o *computelet.Options) {
			o.NetworkPlugins = append(o.NetworkPlugins,
				computelet.NetworkPluginEndpoint{Endpoint: "routed", Conn: fake.Serve(GinkgoT(), routed.Register)},
				computelet.NetworkPluginEndpoint{Endpoint: "broken", Conn: fake.Serve(GinkgoT(), broken.Register)},
				computelet.NetworkPluginEndpoint{Endpoint: "twin-a", Conn: fake.Serve(GinkgoT(), twinA.Register)},
				computelet.NetworkPluginEndpoint{Endpoint: "twin-b", Conn: fake.Serve(GinkgoT(), twinB.Register)})
		})

		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(host.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue(), "a plugin socket never fails the host")
			g.Expect(host.Status.NetworkPlugins).To(ConsistOf(
				runtimev1alpha1.NetworkPlugin{Name: "evpn", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Unlimited: true},
				runtimev1alpha1.NetworkPlugin{Name: "routed.test", DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}, Capacity: 8,
					Attributes: map[string]runtimev1alpha1.NetworkPluginAttribute{"routed.test/mtu": {Int: ptr.To(int64(9000))}}},
			))
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionNetworkPluginsReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonDuplicatePlugin))
			g.Expect(c.Message).To(And(ContainSubstring("socket broken"), ContainSubstring("plugin twin.test is reported by sockets twin-a and twin-b")))
		}).Should(Succeed())

		By("a plugin that comes right is advertised at a later beat")
		broken.SetIdentity("late.test", []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName})
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			names := []string{}
			for _, p := range host.Status.NetworkPlugins {
				names = append(names, p.Name)
			}
			g.Expect(names).To(ContainElement("late.test"))
		}).Should(Succeed())
	})
})
