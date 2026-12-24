// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("host reports", func() {
	const assessCall = networkruntimev1alpha1.NetworkRuntime_AssessHosts_FullMethodName

	DescribeTable("a host's addresses are given to be assessed only to a backend that declares subject-fencing",
		func(declared bool, want []string) {
			b := newBackend()
			if !declared {
				delete(b.network.Capabilities, capability.SubjectFencing)
			}
			b.start()
			plugin := &networkingv1alpha1.NetworkPlugin{}
			Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
			host := uuid.NewUUID()
			r := &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderNetworkPlugin, plugin.UID),
					Labels: map[string]string{runtimev1alpha1.LabelProvider: b.plugin, runtimev1alpha1.LabelCell: "cell-x"}},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: "h-" + string(host)[:8], UID: host, Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: b.plugin, UID: plugin.UID},
					Addresses:   []string{"192.0.2.1"},
				},
			}
			Expect(central.Create(ctx, r)).To(Succeed())
			DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, r)) })

			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(r), r)).To(Succeed())
				g.Expect(r.Status.ObservedHostUID).To(Equal(host), "the host is assessed either way")
			}).Should(Succeed())
			for _, req := range b.calls.requests(assessCall) {
				for _, h := range req.(*networkruntimev1alpha1.AssessHostsRequest).GetHosts() {
					Expect(h.GetAddresses()).To(Equal(want))
				}
			}
		},
		Entry("declared", true, []string{"192.0.2.1"}),
		Entry("not declared", false, nil),
	)
})
