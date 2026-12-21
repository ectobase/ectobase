// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a ComputeCell", func() {
	ctx := envtest.Context()

	It("is served by central, Active by default, with a status of its own", func() {
		cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-api"}}
		Expect(k8sClient.Create(ctx, cc)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, cc)
		Expect(cc.Spec.Lifecycle).To(Equal(computev1alpha1.CellActive))

		cc.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i1", PrincipalUID: "p1", RegisteredAt: metav1.Now()}
		Expect(k8sClient.Status().Update(ctx, cc)).To(Succeed())
		got := &computev1alpha1.ComputeCell{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
		Expect(got.Status.Registration).NotTo(BeNil())
		Expect(got.Status.Registration.PrincipalUID).To(BeEquivalentTo("p1"))

	})

	It("is listed in central's discovery", func() {
		dc := discovery.NewDiscoveryClientForConfigOrDie(testEnv.GetRESTConfig())
		rl, err := dc.ServerResourcesForGroupVersion(computev1alpha1.SchemeGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		Expect(rl.APIResources).To(ContainElement(HaveField("Name", "computecells")))
		Expect(rl.APIResources).To(ContainElement(HaveField("Name", "computecells/status")))
	})

	It("leaves a cell's CellIdentity, CellConfiguration, Hosts and HostAllocations out of central's runtime group", func() {
		dc := discovery.NewDiscoveryClientForConfigOrDie(testEnv.GetRESTConfig())
		rl, err := dc.ServerResourcesForGroupVersion(runtimev1alpha1.SchemeGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		Expect(rl.APIResources).To(ContainElement(HaveField("Name", "fences")))
		// Provider reports are central's too (design §4.26).
		Expect(rl.APIResources).To(ContainElement(HaveField("Name", "hostproviderstatuses")))
		Expect(rl.APIResources).To(ContainElement(HaveField("Name", "hostproviderstatuses/status")))
		Expect(rl.APIResources).NotTo(ContainElement(HaveField("Name", "cellidentities")))
		Expect(rl.APIResources).NotTo(ContainElement(HaveField("Name", "cellconfigurations")))
		Expect(rl.APIResources).NotTo(ContainElement(HaveField("Name", "hostallocations")))
		Expect(rl.APIResources).NotTo(ContainElement(HaveField("Name", "hosts")))
	})
})
