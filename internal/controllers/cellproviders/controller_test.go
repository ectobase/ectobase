// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The projection (user decision 2026-12-20; design §4.26): a cell's
// ComputeCell lists the pools reachable from its labels, and keeps a
// provider listed while a Fence of the cell's instances names it, even
// once the cell no longer reaches it.
var _ = Describe("a cell's providers", func() {
	It("follow reachability, and stay while an obligation names them", func(ctx SpecContext) {
		cell := testenv.CreateCell(ctx, central, "c1", map[string]string{"zone": "c1"})
		// pool registers its provider and reports itself reachable from zone.
		pool := func(name, zone string) *storagev1alpha1.VolumePool {
			cfg := testenv.RegisterVolumePool(ctx, central, centralCfg, name, name)
			p := &storagev1alpha1.VolumePool{}
			Expect(central.Get(ctx, client.ObjectKey{Name: name}, p)).To(Succeed())
			p.Status.ReachableFrom = &metav1.LabelSelector{MatchLabels: map[string]string{"zone": zone}}
			Expect(testenv.ProviderClient(cfg, central.Scheme()).Status().Update(ctx, p)).To(Succeed())
			return p
		}
		near, far := pool("near-c1", "c1"), pool("far-c1", "elsewhere")
		providers := func() []computev1alpha1.CellProvider {
			got := &computev1alpha1.ComputeCell{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(cell), got)).To(Succeed())
			return got.Status.Providers
		}
		Eventually(providers).Should(Equal([]computev1alpha1.CellProvider{{Kind: cellproviders.KindVolumePool, Name: near.Name, UID: near.UID}}))

		By("a Fence of the cell's instances naming the far pool keeps it listed")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "obligation-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		fence := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, 1), Labels: map[string]string{runtimev1alpha1.FenceCellLabel("c1"): ""}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost,
				Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 1, Pool: far.Name}},
				Enforcers: []string{runtimev1alpha1.VolumePoolEnforcer(far.Name)},
			},
		}
		Expect(central.Create(ctx, fence)).To(Succeed())
		Eventually(providers).Should(ConsistOf(
			computev1alpha1.CellProvider{Kind: cellproviders.KindVolumePool, Name: near.Name, UID: near.UID},
			computev1alpha1.CellProvider{Kind: cellproviders.KindVolumePool, Name: far.Name, UID: far.UID}))

		By("the near pool stops reaching the cell, with no obligation: it goes")
		pool("near-c1", "elsewhere")
		Eventually(providers).Should(Equal([]computev1alpha1.CellProvider{{Kind: cellproviders.KindVolumePool, Name: far.Name, UID: far.UID}}))

		By("the obligation settled: the far pool goes too")
		Expect(central.Delete(context.Background(), fence)).To(Succeed())
		Eventually(providers).Should(BeEmpty())
	})
})

// Direct cell placement: a grant is a cell's by its cellRef, name and UID.
// A grant assigned to an earlier cell of the name (another UID) is no
// grant of the cell recreated under it, and names none of its providers.
var _ = Describe("a recreated cell's providers", func() {
	It("leave out the grants of an earlier cell of its name", func(ctx SpecContext) {
		cell := testenv.CreateCell(ctx, central, "c3", nil)
		testenv.RegisterNetworkPlugin(ctx, central, centralCfg, "mine-c3", "mine-c3")
		testenv.RegisterNetworkPlugin(ctx, central, centralCfg, "earlier-c3", "earlier-c3")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "recreated-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		grant := func(machine, plugin string, ref *runtimev1alpha1.CellObjectReference) {
			inst := machine + ".e1"
			uid := testenv.NewAssignment(ctx, central, ns.Name, inst, ref, runtimev1alpha1.DelegatedSubjects{
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0"}}}}})
			Expect(central.Create(ctx, &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: inst + ".eth0"},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, InstanceName: inst, InstanceUID: uid,
					Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive, CellRef: ref, Delegation: testenv.DelegatedRange(1)},
			})).To(Succeed())
		}
		grant("mine", "mine-c3", &runtimev1alpha1.CellObjectReference{Name: cell.Name, UID: cell.UID})
		grant("earlier", "earlier-c3", &runtimev1alpha1.CellObjectReference{Name: cell.Name, UID: "uid-of-an-earlier-c3"})
		names := func() []string {
			got := &computev1alpha1.ComputeCell{}
			Expect(central.Get(ctx, client.ObjectKeyFromObject(cell), got)).To(Succeed())
			var out []string
			for _, p := range got.Status.Providers {
				out = append(out, p.Name)
			}
			return out
		}
		Eventually(names).Should(Equal([]string{"mine-c3"}))
		Consistently(names, "2s").Should(Equal([]string{"mine-c3"}), "the earlier cell's grant names no provider of this one")
	})
})
