// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/providerreport"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A provider whose process runs but whose assessments hang (contracts
// §2.2): its Lease is renewed, its last report says Ready, and yet no
// placement that needs it may rest on that report.
var _ = Describe("a provider whose assessments stall", func() {
	ctx := context.Background()

	It("blocks the placements that need it, and no other, until it assessed the hosts afresh", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "stall-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())

		By("both providers' readiness required for placement")
		require := func(plugin networkingv1alpha1.HostReadinessPolicy, pool storagev1alpha1.HostReadinessPolicy) {
			Eventually(func(g Gomega) {
				p := &networkingv1alpha1.NetworkPlugin{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: network.Plugin}, p)).To(Succeed())
				p.Spec.HostReadiness = plugin
				g.Expect(central.Update(ctx, p)).To(Succeed())
				v := &storagev1alpha1.VolumePool{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: storage.Pool}, v)).To(Succeed())
				v.Spec.HostReadiness = pool
				g.Expect(central.Update(ctx, v)).To(Succeed())
			}).Should(Succeed())
		}
		DeferCleanup(require, networkingv1alpha1.HostReadinessPolicy(""), storagev1alpha1.HostReadinessPolicy(""))
		require(networkingv1alpha1.HostReadinessRequired, storagev1alpha1.HostReadinessRequired)

		// current returns whether every copy of the golden cell's reports of
		// provider kind is required, and the ones that are current and Ready.
		current := func(g Gomega, kind runtimev1alpha1.ProviderKind) (ready, all int) {
			l := &runtimev1alpha1.HostProviderStatusList{}
			g.Expect(golden.List(ctx, l)).To(Succeed())
			for _, r := range l.Items {
				if r.Spec.ProviderRef.Kind != kind {
					continue
				}
				g.Expect(r.Spec.ReadinessRequired).To(BeTrue(), r.Name)
				all++
				if r.Status.ObservedGeneration == r.Generation && meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady) {
					ready++
				}
			}
			g.Expect(all).To(BeNumerically(">=", len(hosts)))
			return ready, all
		}
		allCurrent := func(kind runtimev1alpha1.ProviderKind) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				ready, all := current(g, kind)
				g.Expect(ready).To(Equal(all))
			}).Should(Succeed())
		}
		allCurrent(runtimev1alpha1.ProviderNetworkPlugin)
		allCurrent(runtimev1alpha1.ProviderVolumePool)

		By("evpn's assessments hanging past every deadline, while its process renews its Lease")
		lease := func(g Gomega) *coordinationv1.Lease {
			l := &coordinationv1.Lease{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName(network.Plugin)}, l)).To(Succeed())
			return l
		}
		network.StallAssessments()
		DeferCleanup(network.ResumeAssessments)
		var stalled *coordinationv1.Lease
		Eventually(func(g Gomega) {
			ready, _ := current(g, runtimev1alpha1.ProviderNetworkPlugin)
			g.Expect(ready).To(BeZero())
			stalled = lease(g)
		}).Should(Succeed())
		reports := &runtimev1alpha1.HostProviderStatusList{}
		Expect(central.List(ctx, reports, client.MatchingLabels{runtimev1alpha1.LabelProvider: network.Plugin})).To(Succeed())
		for _, r := range reports.Items {
			Expect(meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)).To(BeTrue(), "the last assessment said Ready: only its age blocks")
			Expect(r.Status.ObservedGeneration).To(BeNumerically("<", r.Generation))
		}

		By("a Machine that needs evpn staying unplaced, naming it")
		selector := &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}}
		blocked := createMachine(ns.Name, "blocked", "small", selector)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "blocked.e1"}, inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Message).To(And(ContainSubstring("NetworkPlugin "+network.Plugin), ContainSubstring("StaleProviderReport")))
		}).Should(Succeed())

		By("a Machine that needs only the pool running meanwhile")
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		free := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "free"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    selector,
				Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
			},
		}
		Expect(central.Create(ctx, free)).To(Succeed())
		free = waitRunning(free, 1)
		allCurrent(runtimev1alpha1.ProviderVolumePool)

		By("the Lease still renewed, its sequence standing still, and evpn's reports still stale")
		Eventually(func(g Gomega) {
			l := lease(g)
			g.Expect(l.Spec.RenewTime.Time).To(BeTemporally(">", stalled.Spec.RenewTime.Time))
			g.Expect(providerreport.Sequence(l)).To(Equal(providerreport.Sequence(stalled)))
		}).WithTimeout(providerreport.LeaseDuration).Should(Succeed())
		ready, _ := current(Default, runtimev1alpha1.ProviderNetworkPlugin)
		Expect(ready).To(BeZero())

		By("the assessments resuming: fresh reports, and the Machine placed")
		network.ResumeAssessments()
		allCurrent(runtimev1alpha1.ProviderNetworkPlugin)
		// The host scheduler reads the reports but does not watch them: a
		// report that is current again wakes no waiting instance by itself.
		// An instance deleted in the cell does.
		releaseMachine(free, 1, golden, hosts)
		blocked = waitRunning(blocked, 1)
		Eventually(func(g Gomega) {
			g.Expect(providerreport.Sequence(lease(g))).To(BeNumerically(">", providerreport.Sequence(stalled)))
		}).Should(Succeed())

		releaseMachine(blocked, 1, golden, hosts)
		deleteVolume(vol)
	})
})
