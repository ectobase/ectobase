// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The registration state machine (spec §3.5) against central, with real
// brokers (broker.Assemble) on real cells: the compare-and-swap through
// central's admission and boundary, and the conflicts.
var _ = Describe("registration", func() {
	// unregistered creates a cell bound to its pool, without a
	// registration, and returns its name, its pool and its principal.
	unregistered := func(ctx context.Context, base string) (string, string, *rest.Config) {
		name, pool := uniq("cell-"+base), uniq("pool-"+base)
		createCell(ctx, name, pool)
		cfg, _ := testenv.CellPrincipal(ctx, name)
		return name, pool, cfg
	}
	// localCell starts a cell and returns it with an admin client of it.
	localCell := func() (*testenv.Cell, client.Client) {
		c := testenv.StartCell()
		return c, clientFor(c.AdminConfig())
	}
	start := func(c *testenv.Cell, cell, pool string, cfg *rest.Config) func() {
		stop := testenv.StartBroker(c, central.Scheme(), broker.Config{Cell: cell, Pool: pool, CentralConfig: cfg, DisableHealthReports: true})
		DeferCleanup(stop)
		return stop
	}
	identityOf := func(g Gomega, local client.Client) *runtimev1alpha1.CellIdentity {
		id := &runtimev1alpha1.CellIdentity{}
		g.Expect(local.Get(context.Background(), client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
		return id
	}
	registration := func(g Gomega, cell string) *computev1alpha1.CellRegistration {
		cc := &computev1alpha1.ComputeCell{}
		g.Expect(central.Get(context.Background(), client.ObjectKey{Name: cell}, cc)).To(Succeed())
		return cc.Status.Registration
	}
	conflicting := func(g Gomega, local client.Client) {
		id := identityOf(g, local)
		g.Expect(meta.IsStatusConditionTrue(id.Status.Conditions, runtimev1alpha1.ConditionIdentityConflict)).To(BeTrue(), "%+v", id.Status)
	}

	It("lets exactly one of two concurrent first registrations win", func(ctx SpecContext) {
		cell, pool, cfg := unregistered(ctx, "race")
		a, localA := localCell()
		b, localB := localCell()
		start(a, cell, pool, cfg)
		start(b, cell, pool, cfg)
		Eventually(func(g Gomega) {
			reg := registration(g, cell)
			g.Expect(reg).NotTo(BeNil())
			idA, idB := identityOf(g, localA), identityOf(g, localB)
			winner, loser, loserClient := idA, idB, localB
			if reg.CellIdentityUID == idB.UID {
				winner, loser, loserClient = idB, idA, localA
			}
			g.Expect(reg.CellIdentityUID).To(Equal(winner.UID))
			g.Expect(winner.Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
			g.Expect(loser.Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationPending), "the loser never confirms")
			conflicting(g, loserClient)
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})

	It("rejects a second local cell", func(ctx SpecContext) {
		cell, pool, cfg := unregistered(ctx, "second")
		first, localFirst := localCell()
		start(first, cell, pool, cfg)
		Eventually(func(g Gomega) {
			g.Expect(identityOf(g, localFirst).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())

		second, localSecond := localCell()
		start(second, cell, pool, cfg)
		// §3.5 "Missing / Present": blocked, no automatic adoption. The
		// second cell creates no identity of its own (it would only be
		// another identity central does not record).
		noIdentity := func() bool {
			return apierrors.IsNotFound(localSecond.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, &runtimev1alpha1.CellIdentity{}))
		}
		Consistently(noIdentity).WithTimeout(3 * time.Second).Should(BeTrue())

		By("placing an instance on the pool: the registered cell gets it, the second nothing")
		inst := placed(ctx, pool, uniq("reg"))
		Eventually(localFirst.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
			WithTimeout(30 * time.Second).Should(Succeed())
		Consistently(func() bool {
			return apierrors.IsNotFound(localSecond.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}))
		}).WithTimeout(3 * time.Second).Should(BeTrue())
		Expect(noIdentity()).To(BeTrue())
		Expect(registration(Default, cell).CellIdentityUID).To(Equal(identityOf(Default, localFirst).UID))
	})

	It("rejects the old cell after its ComputeCell is recreated", func(ctx SpecContext) {
		cell, pool, cfg := unregistered(ctx, "recreated")
		local, localClient := localCell()
		stop := start(local, cell, pool, cfg)
		Eventually(func(g Gomega) {
			g.Expect(identityOf(g, localClient).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		stop()

		By("recreating the ComputeCell and its pool under the same names")
		Expect(central.Delete(ctx, &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: pool}})).To(Succeed())
		Expect(central.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: cell}})).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(central.Get(ctx, client.ObjectKey{Name: cell}, &computev1alpha1.ComputeCell{}))
		}).Should(BeTrue())
		createCell(ctx, cell, pool)

		By("starting the old cell's broker again: a conflict, and the new cell stays unregistered")
		start(local, cell, pool, cfg)
		Eventually(func(g Gomega) { conflicting(g, localClient) }).WithTimeout(30 * time.Second).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(registration(g, cell)).To(BeNil()) }).WithTimeout(3 * time.Second).Should(Succeed())

		By("central denies the principal everything but its registration")
		err := clientFor(cfg).List(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelPool: pool})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})

	It("resumes a registration that crashed before the central CAS", func(ctx SpecContext) {
		cell, pool, cfg := unregistered(ctx, "resume")
		cc := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: cell}, cc)).To(Succeed())
		endpoint, err := broker.CentralEndpointOf(cfg)
		Expect(err).NotTo(HaveOccurred())
		local, localClient := localCell()
		id := &runtimev1alpha1.CellIdentity{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
			Spec: runtimev1alpha1.CellIdentitySpec{
				ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID},
				Central:        endpoint,
			},
			Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending},
		}
		Expect(localClient.Create(ctx, id)).To(Succeed())

		start(local, cell, pool, cfg)
		Eventually(func(g Gomega) {
			reg := registration(g, cell)
			g.Expect(reg).NotTo(BeNil())
			g.Expect(reg.CellIdentityUID).To(Equal(id.UID), "central records the identity made before the crash")
			g.Expect(identityOf(g, localClient).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})
})

// createCell creates the cell name designated to pool and the pool bound
// back to it, without a registration; the spec's end deletes both.
func createCell(ctx context.Context, name, pool string) {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: computev1alpha1.ComputeCellSpec{Pool: pool, Lifecycle: computev1alpha1.CellActive}}
	Expect(central.Create(ctx, cell)).To(Succeed())
	mp := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: pool},
		Spec: computev1alpha1.MachinePoolSpec{CellRef: &computev1alpha1.CellReference{Name: name, UID: cell.UID}}}
	Expect(central.Create(ctx, mp)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		_ = central.Delete(ctx, mp)
		_ = central.Delete(ctx, cell)
	})
}
