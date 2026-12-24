// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders_test

import (
	"sort"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Central's reports (design §4.26; plan B PR.4): one per Host incarnation
// a cell lists and provider that applies to it, labelled with its cell's name;
// a replaced incarnation's go, and the provider writes each status.
var _ = Describe("a cell's provider reports", func() {
	It("follow the cell's incarnations and providers, and take their provider's status", func(ctx SpecContext) {
		cell := testenv.CreateCell(ctx, central, "c2", map[string]string{"zone": "c2"})
		providerCfg := testenv.RegisterVolumePool(ctx, central, centralCfg, "ceph-c2", "ceph-c2")
		pool := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: "ceph-c2"}, pool)).To(Succeed())
		pool.Status.ReachableFrom = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "c2"}}
		asProvider := testenv.ProviderClient(providerCfg, central.Scheme())
		Expect(asProvider.Status().Update(ctx, pool)).To(Succeed())

		hosts := func(hs ...computev1alpha1.CellHost) {
			Eventually(func(g Gomega) {
				cc := &computev1alpha1.ComputeCell{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cell), cc)).To(Succeed())
				cc.Status.Hosts = hs
				g.Expect(central.Status().Update(ctx, cc)).To(Succeed())
			}).Should(Succeed())
		}
		names := func() []string {
			l := &runtimev1alpha1.HostProviderStatusList{}
			Expect(central.List(ctx, l, client.MatchingLabels{runtimev1alpha1.LabelCell: "c2"})).To(Succeed())
			var out []string
			for _, r := range l.Items {
				out = append(out, r.Name)
			}
			sort.Strings(out)
			return out
		}
		hosts(computev1alpha1.CellHost{Name: "h1", UID: "u1", Generation: "x", Addresses: []string{"192.0.2.1"}}, computev1alpha1.CellHost{Name: "h2", UID: "u2", Generation: "x"})
		name := func(host string) string {
			return runtimev1alpha1.HostProviderStatusName(cell.UID, types.UID(host), runtimev1alpha1.ProviderVolumePool, pool.UID)
		}
		Eventually(names).Should(Equal([]string{name("u1"), name("u2")}))

		By("the provider reports on its host")
		report := &runtimev1alpha1.HostProviderStatus{}
		Expect(central.Get(ctx, client.ObjectKey{Name: name("u1")}, report)).To(Succeed())
		Expect(report.Spec.Addresses).To(Equal([]string{"192.0.2.1"}))
		report.Status = runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: "u1", ObservedGeneration: report.Generation,
			ExclusionGuarantee: runtimev1alpha1.ExclusionProvided,
			Conditions:         []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()}}}
		Expect(asProvider.Status().Update(ctx, report)).To(Succeed())

		By("h1 under another generation: the same report names it, and one without any gets no report")
		hosts(computev1alpha1.CellHost{Name: "h1", UID: "u1", Generation: "y", Addresses: []string{"192.0.2.1"}},
			computev1alpha1.CellHost{Name: "h2", UID: "u2", Generation: "x"}, computev1alpha1.CellHost{Name: "h3", UID: "u3"})
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKey{Name: name("u1")}, report)).To(Succeed())
			g.Expect(report.Spec.HostRef.Generation).To(Equal("y"))
		}).Should(Succeed())
		Expect(names()).To(Equal([]string{name("u1"), name("u2")}))

		By("h1 replaced: its old incarnation's report goes, the new one gets its own")
		hosts(computev1alpha1.CellHost{Name: "h1", UID: "u1b", Generation: "x", Addresses: []string{"192.0.2.1"}}, computev1alpha1.CellHost{Name: "h2", UID: "u2", Generation: "x"})
		Eventually(names).Should(ConsistOf(name("u1b"), name("u2")))
	})
})

// A cell says itself which UIDs its hosts have. B, which learnt the UID of a
// new host of A and lists it first, does not get in the way of A's report
// (security review, finding 8).
var _ = Describe("the reports of two cells that list the same host UID", func() {
	It("are two, each named after its own cell", func(ctx SpecContext) {
		a := testenv.CreateCell(ctx, central, "same-a", map[string]string{"zone": "same"})
		b := testenv.CreateCell(ctx, central, "same-b", map[string]string{"zone": "same"})
		providerCfg := testenv.RegisterVolumePool(ctx, central, centralCfg, "ceph-same", "ceph-same")
		pool := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: "ceph-same"}, pool)).To(Succeed())
		pool.Status.ReachableFrom = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "same"}}
		Expect(testenv.ProviderClient(providerCfg, central.Scheme()).Status().Update(ctx, pool)).To(Succeed())

		lists := func(cell *computev1alpha1.ComputeCell, h computev1alpha1.CellHost) {
			GinkgoHelper()
			Eventually(func() error {
				cc := &computev1alpha1.ComputeCell{}
				if err := central.Get(ctx, client.ObjectKeyFromObject(cell), cc); err != nil {
					return err
				}
				cc.Status.Hosts = []computev1alpha1.CellHost{h}
				return central.Status().Update(ctx, cc)
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				r := &runtimev1alpha1.HostProviderStatus{}
				g.Expect(central.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.HostProviderStatusName(cell.UID, h.UID, runtimev1alpha1.ProviderVolumePool, pool.UID)}, r)).To(Succeed())
				g.Expect(r.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cell.Name))
				g.Expect(r.Spec.HostRef.Name).To(Equal(h.Name))
				g.Expect(r.Spec.Addresses).To(Equal(h.Addresses))
			}).Should(Succeed())
		}
		lists(b, computev1alpha1.CellHost{Name: "mine-now", UID: "same-uid", Generation: "x", Addresses: []string{"192.0.2.66"}})
		lists(a, computev1alpha1.CellHost{Name: "h1", UID: "same-uid", Generation: "x", Addresses: []string{"192.0.2.1"}})
	})
})
