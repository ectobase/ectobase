// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The host ranges of a cell bound what central fences on its word (M5
// contracts, 12.1 to 12.3). Class evpn requires that a lost host is cut off.
var _ = Describe("what a cell states of its hosts' addresses", func() {
	var a, b *computev1alpha1.ComputeCell
	var awayA func()

	BeforeEach(func() {
		a, awayA = connectedCell("a-"+ns.Name, hostRange())
		b, _ = connectedCell("b-"+ns.Name, otherRange())
	})

	loseA := func() {
		cc := a
		awayA()
		loss := "loss-" + cc.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
	}
	// on is the Machine name in cc.
	on := func(name string, cc *computev1alpha1.ComputeCell) *computev1alpha1.Machine {
		GinkgoHelper()
		m := newMachineNamed(name, "small")
		placeOn(name+".e1", cc)
		return m
	}

	DescribeTable("never has another cell's host cut off: the Fence leaves the address out, and requires that somebody else cuts its own host off",
		func(lost bool) {
			on("victim", a)
			asBroker("victim.e1", onHost(2, 1))
			if lost {
				loseA()
				Eventually(func(g Gomega) { fenceOf(g, "victim.e1") }).Should(Succeed())
			}
			m := on("web", b)
			lists(b, 2, true)
			asBroker("web.e1", onHost(2, 2).WithHostAddresses(address(1)))
			annotate(m, "1")
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.HostAddresses).To(BeEmpty(), "the addresses are cell a's")
				g.Expect(f.Spec.HostExclusionRequired).To(BeTrue(), "nothing cut b's host off")
			}).Should(Succeed())
		},
		Entry("a is connected", false),
		Entry("a is Lost", true),
	)

	DescribeTable("never keeps another cell's lost host from being cut off, by claiming its address",
		func(cell bool) {
			on("claim", b)
			asBroker("claim.e1", onHost(2, 1).WithHostAddresses(otherAddress(1)))
			m := on("web", a)
			lists(a, 1, true)
			asBroker("web.e1", onHost(2, 1))
			if cell {
				loseA()
			} else {
				annotate(m, "1")
			}
			Eventually(func(g Gomega) {
				f := fenceOf(g, "web.e1")
				g.Expect(f.Spec.CellLost).To(Equal(cell))
				g.Expect(f.Spec.HostAddresses).To(Equal([]string{address(1)}))
			}).Should(Succeed())
			active(1 + w + 1)
		},
		Entry("its host is lost", false),
		Entry("its cell is lost", true),
	)

	It("is fenced where it is the cell's own, less the addresses of unrelated interfaces, and an event names those", func() {
		m := on("web", a)
		lists(a, 1, true)
		asBroker("web.e1", onHost(2, 1).WithHostAddresses("172.17.0.1", otherAddress(1), address(2)))
		annotate(m, "1")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.HostAddresses).To(Equal([]string{address(1), address(2)}))
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
			var notes []string
			for _, e := range events.Items {
				if e.Reason == lifecycle.ReasonForeignHostAddresses && e.InvolvedObject.Name == "web" {
					notes = append(notes, e.Message)
				}
			}
			g.Expect(notes).To(ConsistOf(And(ContainSubstring("172.17.0.1"), ContainSubstring(otherAddress(1)), Not(ContainSubstring(address(1)+",")))))
		}).Should(Succeed())
	})

	It("requires the exclusion of a lost host the operator recovers by hand, also with none of its addresses left", func() {
		cc := testenv.CreateCell(ctx, k8sClient, "silent-"+ns.Name, nil, "192.0.2.0/24")
		m := on("web", cc)
		lists(cc, 1, true)
		asBroker("web.e1", onHost(2, 1))
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty())
			g.Expect(f.Spec.HostExclusionRequired).To(BeTrue())
		}).Should(Succeed())
	})
})
