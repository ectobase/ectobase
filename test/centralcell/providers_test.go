// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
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
