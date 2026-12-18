// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"os"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/networkprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("provider Lease", func() {
	It("is renewed for the plugin served, in the provider Lease namespace, by this replica", func() {
		holder, err := os.Hostname()
		Expect(err).NotTo(HaveOccurred())
		if pod := os.Getenv("POD_NAME"); pod != "" {
			holder = pod
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "provider-leases-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		b := newBackend()
		b.start(func(o *networkprovider.Options) { o.ProviderLeaseNamespace = ns.Name })

		Eventually(func(g Gomega) {
			lease := &coordinationv1.Lease{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: runtimev1alpha1.ProviderLeaseName(b.plugin)}, lease)).To(Succeed())
			g.Expect(lease.Spec.HolderIdentity).To(HaveValue(Equal(holder)))
			g.Expect(lease.Spec.LeaseDurationSeconds).To(HaveValue(BeEquivalentTo(networkprovider.ProviderLeaseDuration.Seconds())))
			g.Expect(lease.Spec.RenewTime).NotTo(BeNil())
		}).Should(Succeed())
	})
})
