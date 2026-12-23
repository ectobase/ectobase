// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"os"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providerreport"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("NetworkPlugin status", func() {
	It("reports the endpoint's capabilities, and keeps them through an outage, which changes only Ready", func() {
		b := newBackend()
		b.network.SetCapability(capability.AddressFencing, "true")
		b.start()
		plugin := &networkingv1alpha1.NetworkPlugin{}
		ready := func(g Gomega) metav1.ConditionStatus {
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
			g.Expect(plugin.Status.Capabilities).To(Equal([]string{networkingv1alpha1.NetworkPluginCapabilityAddressFencing, networkingv1alpha1.NetworkPluginCapabilityDelegation}))
			c := meta.FindStatusCondition(plugin.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)
			g.Expect(c).NotTo(BeNil())
			return c.Status
		}
		Eventually(ready).Should(Equal(metav1.ConditionTrue))
		b.calls.failWith(identityv1alpha1.Identity_GetInfo_FullMethodName, status.Error(codes.Unavailable, "down"))
		Eventually(ready).Should(Equal(metav1.ConditionFalse))
		b.calls.failWith(identityv1alpha1.Identity_GetInfo_FullMethodName, nil)
		Eventually(ready).Should(Equal(metav1.ConditionTrue))

		By("an endpoint that no longer has the capability says so itself")
		b.network.SetCapability(capability.AddressFencing, "")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
			g.Expect(plugin.Status.Capabilities).To(Equal([]string{networkingv1alpha1.NetworkPluginCapabilityDelegation}))
		}).Should(Succeed())
	})
})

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
			g.Expect(lease.Spec.LeaseDurationSeconds).To(HaveValue(BeEquivalentTo(providerreport.LeaseDuration.Seconds())))
			g.Expect(lease.Spec.RenewTime).NotTo(BeNil())
			g.Expect(providerreport.Sequence(lease)).To(BeNumerically(">", 1), "a round without hosts is complete")
		}).Should(Succeed())
	})

	It("goes on from the stored sequence after a restart, which changes no grant, binding or report", func() {
		b := newBackend()
		ns := newNamespace()
		stop := b.run()
		plugin := &networkingv1alpha1.NetworkPlugin{}
		Expect(central.Get(ctx, client.ObjectKey{Name: b.plugin}, plugin)).To(Succeed())
		rep := newReport(plugin)
		na := b.newGrant(ns, "web", 1, runtimev1alpha1.GrantModeActive, true)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, na).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(rep), rep)).To(Succeed())
			g.Expect(rep.Status.ObservedGeneration).To(Equal(rep.Generation))
		}).Should(Succeed())
		bind(na, "node-1")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil())
		}).Should(Succeed())
		stop()
		lease := &coordinationv1.Lease{}
		key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName(b.plugin)}
		Expect(central.Get(ctx, key, lease)).To(Succeed())
		before, uid := providerreport.Sequence(lease), lease.UID

		b.network.Restart()
		b.run()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key, lease)).To(Succeed())
			g.Expect(providerreport.Sequence(lease)).To(BeNumerically(">", before))
		}).Should(Succeed())
		Expect(lease.UID).To(Equal(uid))
		after := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(na), after)).To(Succeed())
		Expect(after.UID).To(Equal(na.UID))
		Expect(after.Spec).To(Equal(na.Spec))
		Expect(after.Status.Binding).To(Equal(na.Status.Binding))
		Expect(after.Status.Phase).To(Equal(na.Status.Phase))
		again := &runtimev1alpha1.HostProviderStatus{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(rep), again)).To(Succeed())
		Expect(again.Spec).To(Equal(rep.Spec))
		Expect(again.Status).To(Equal(rep.Status))
	})

	It("keeps being renewed while the assessments hang, and its sequence stands still", func() {
		b := newBackend()
		b.start(func(o *networkprovider.Options) { o.CallTimeout = 500 * time.Millisecond })
		plugin := &networkingv1alpha1.NetworkPlugin{}
		Eventually(central.Get).WithArguments(ctx, client.ObjectKey{Name: b.plugin}, plugin).Should(Succeed())
		rep := newReport(plugin)
		lease := &coordinationv1.Lease{}
		sequence := func(g Gomega) int64 {
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName(b.plugin)}, lease)).To(Succeed())
			return providerreport.Sequence(lease)
		}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(rep), rep)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(rep.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue())
			g.Expect(sequence(g)).To(BeNumerically(">", 1))
		}).Should(Succeed())

		By("the backend not answering")
		b.calls.hang(networkruntimev1alpha1.NetworkRuntime_AssessHosts_FullMethodName)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(rep), rep)).To(Succeed())
			g.Expect(meta.FindStatusCondition(rep.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(HaveField("Status", metav1.ConditionUnknown))
		}).Should(Succeed())
		Expect(rep.Status.ExclusionGuarantee).To(Equal(runtimev1alpha1.ExclusionProvided), "the declaration outlasts the outage")
		stood, renewed := sequence(Default), lease.Spec.RenewTime.Time
		Eventually(func(g Gomega) {
			g.Expect(sequence(g)).To(Equal(stood))
			g.Expect(lease.Spec.RenewTime.Time).To(BeTemporally(">", renewed))
		}).WithTimeout(providerreport.LeaseDuration / 2).Should(Succeed())

		By("the backend answering that it is unavailable: an answer, so the sequence goes on")
		b.calls.failWith(networkruntimev1alpha1.NetworkRuntime_AssessHosts_FullMethodName, status.Error(codes.Unavailable, "down"))
		b.calls.unhang(networkruntimev1alpha1.NetworkRuntime_AssessHosts_FullMethodName)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(rep), rep)).To(Succeed())
			g.Expect(meta.FindStatusCondition(rep.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(
				And(HaveField("Status", metav1.ConditionUnknown), HaveField("Message", ContainSubstring("down"))))
		}).Should(Succeed())
		answered := sequence(Default)
		Eventually(func(g Gomega) { g.Expect(sequence(g)).To(BeNumerically(">", answered+1)) }).Should(Succeed())
	})
})
