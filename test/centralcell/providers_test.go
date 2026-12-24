// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Provider discovery preserves cell isolation (user decision 2026-12-20;
// design §4.26): a cell's broker learns its providers from its own
// ComputeCell's status.providers, which central projects and the cell
// cannot write; it reads no provider object, no report and no other cell's
// providers.
var _ = Describe("provider discovery", func() {
	It("gives a cell its own providers only, from its own ComputeCell", func(ctx SpecContext) {
		a, b := newCell(ctx, "pa"), newCell(ctx, "pb")
		private := uniq("private-b")
		testenv.RegisterVolumePool(ctx, central, centralCfg, private, private)
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(central.Delete(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: private}}))).To(Succeed())
		})
		pool := &storagev1alpha1.VolumePool{}
		Expect(central.Get(ctx, client.ObjectKey{Name: private}, pool)).To(Succeed())
		project := func(name string, ps ...computev1alpha1.CellProvider) {
			status := computeac.ComputeCellStatus()
			for _, p := range ps {
				status.WithProviders(computeac.CellProvider().WithKind(p.Kind).WithName(p.Name).WithUID(p.UID))
			}
			Expect(central.Status().Apply(ctx, computeac.ComputeCell(name).WithStatus(status),
				client.FieldOwner(cellproviders.FieldManager), client.ForceOwnership)).To(Succeed())
		}
		project(b.Name, computev1alpha1.CellProvider{Kind: cellproviders.KindVolumePool, Name: private, UID: pool.UID})
		project(a.Name)

		By("its own ComputeCell lists none of the other cell's providers")
		own := &computev1alpha1.ComputeCell{}
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, own)).To(Succeed())
		Expect(own.Status.Providers).To(BeEmpty())

		By("another cell's ComputeCell, provider objects and reports: denied")
		Expect(apierrors.IsForbidden(a.C.Get(ctx, client.ObjectKey{Name: b.Name}, &computev1alpha1.ComputeCell{}))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.Get(ctx, client.ObjectKey{Name: private}, &storagev1alpha1.VolumePool{}))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &storagev1alpha1.VolumePoolList{}))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &networkingv1alpha1.NetworkPluginList{}))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.List(ctx, &runtimev1alpha1.HostProviderStatusList{}))).To(BeTrue())

		By("and it cannot list another cell's provider on its own ComputeCell")
		Expect(a.C.Get(ctx, client.ObjectKey{Name: a.Name}, own)).To(Succeed())
		own.Status.Providers = []computev1alpha1.CellProvider{{Kind: cellproviders.KindVolumePool, Name: private, UID: pool.UID}}
		Expect(apierrors.IsForbidden(a.C.Status().Update(ctx, own))).To(BeTrue())
	})
})

// A cell reads the reports central made for its own hosts, by its cell's
// label, and no other cell's (design §4.26; plan B PR.4).
var _ = Describe("central provider reports", func() {
	It("are read by their own cell only", func(ctx SpecContext) {
		a, b := newCell(ctx, "ra"), newCell(ctx, "rb")
		report := func(cell, host string) *runtimev1alpha1.HostProviderStatus {
			r := &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", types.UID(host), runtimev1alpha1.ProviderVolumePool, "pool-uid"),
					Labels: map[string]string{runtimev1alpha1.LabelCell: cell}},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: "h", UID: types.UID(host), Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph", UID: "pool-uid"},
				},
			}
			Expect(central.Create(ctx, r)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(central.Delete(ctx, r))).To(Succeed()) })
			return r
		}
		ra, rb := report(a.Name, uniq("ha")), report(b.Name, uniq("hb"))

		own := &runtimev1alpha1.HostProviderStatusList{}
		Expect(a.C.List(ctx, own, client.MatchingLabels{runtimev1alpha1.LabelCell: a.Name})).To(Succeed())
		Expect(own.Items).To(HaveLen(1))
		Expect(own.Items[0].Name).To(Equal(ra.Name))
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(ra), &runtimev1alpha1.HostProviderStatus{})).To(Succeed())
		err := a.C.Get(ctx, client.ObjectKeyFromObject(rb), &runtimev1alpha1.HostProviderStatus{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "another cell's report: %v", err)
		Expect(apierrors.IsForbidden(a.C.List(ctx, &runtimev1alpha1.HostProviderStatusList{}, client.MatchingLabels{runtimev1alpha1.LabelCell: b.Name}))).To(BeTrue())

		By("and writes none of them")
		got := &runtimev1alpha1.HostProviderStatus{}
		Expect(a.C.Get(ctx, client.ObjectKeyFromObject(ra), got)).To(Succeed())
		got.Status.ObservedHostUID = got.Spec.HostRef.UID
		Expect(apierrors.IsForbidden(a.C.Status().Update(ctx, got))).To(BeTrue())
		Expect(apierrors.IsForbidden(a.C.Delete(ctx, got))).To(BeTrue())

		By("nor makes one, under any name")
		for _, cell := range []types.UID{a.CellUID, b.CellUID} {
			made := got.DeepCopy()
			made.ObjectMeta = metav1.ObjectMeta{Labels: map[string]string{runtimev1alpha1.LabelCell: a.Name},
				Name: runtimev1alpha1.HostProviderStatusName(cell, "a-new-host", runtimev1alpha1.ProviderVolumePool, "pool-uid")}
			made.Spec.HostRef.UID, made.Status = "a-new-host", runtimev1alpha1.HostProviderStatusStatus{}
			Expect(apierrors.IsForbidden(a.C.Create(ctx, made))).To(BeTrue())
			Expect(apierrors.IsForbidden(a.C.Apply(ctx, runtimeac.HostProviderStatus(made.Name).WithLabels(made.Labels), client.FieldOwner("cell")))).To(BeTrue(), "created by an apply")
		}
	})
})
