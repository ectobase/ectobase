// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
	// unregistered creates a cell without a registration, and returns its
	// name and its config of central.
	unregistered := func(ctx context.Context, base string) (string, *rest.Config) {
		name := uniq("cell-" + base)
		createCell(ctx, name)
		return name, testenv.CellPrincipal(ctx, name)
	}
	// localCell starts a cell and returns it with an admin client of it.
	localCell := func() (*testenv.Cell, client.Client) {
		c := testenv.StartCell()
		return c, clientFor(c.AdminConfig())
	}
	start := func(c *testenv.Cell, cell string, cfg *rest.Config) func() {
		stop := testenv.StartBroker(c, central.Scheme(), broker.Config{Cell: cell, CentralConfig: cfg, DisableHealthReports: true})
		DeferCleanup(stop)
		return stop
	}
	// run is start for a broker that may stop by itself; it revalidates a
	// confirmed registration every 500ms.
	run := func(c *testenv.Cell, cell string, cfg *rest.Config) *testenv.Broker {
		b := testenv.RunBroker(c, central.Scheme(), broker.Config{Cell: cell, CentralConfig: cfg, DisableHealthReports: true,
			RevalidationInterval: 500 * time.Millisecond})
		DeferCleanup(b.Stop)
		return b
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
		cell, cfg := unregistered(ctx, "race")
		a, localA := localCell()
		b, localB := localCell()
		start(a, cell, cfg)
		start(b, cell, cfg)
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
		cell, cfg := unregistered(ctx, "second")
		first, localFirst := localCell()
		start(first, cell, cfg)
		Eventually(func(g Gomega) {
			g.Expect(identityOf(g, localFirst).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())

		second, localSecond := localCell()
		secondBroker := run(second, cell, cfg)
		Eventually(func(g Gomega) {
			state, err := secondBroker.Registration.State()
			g.Expect(state).To(Equal(broker.Unregistered))
			g.Expect(err).To(MatchError(broker.ErrRegistrationBlocked))
		}).WithTimeout(30*time.Second).Should(Succeed(), "the second cell is blocked")
		// §3.5 "Missing / Present": blocked, no automatic adoption. The
		// second cell creates no identity of its own (it would only be
		// another identity central does not record).
		noIdentity := func() bool {
			return apierrors.IsNotFound(localSecond.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, &runtimev1alpha1.CellIdentity{}))
		}
		Consistently(noIdentity).WithTimeout(3 * time.Second).Should(BeTrue())

		By("holding a place in the cell: the registered cell gets it, the second nothing")
		inst := placeOn(ctx, liveRef(ctx, cell), uniq("reg"))
		Eventually(localFirst.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
			WithTimeout(30 * time.Second).Should(Succeed())
		Consistently(func() bool {
			return apierrors.IsNotFound(localSecond.Get(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}))
		}).WithTimeout(3 * time.Second).Should(BeTrue())
		Expect(noIdentity()).To(BeTrue())
		Expect(registration(Default, cell).CellIdentityUID).To(Equal(identityOf(Default, localFirst).UID))
		state, err := secondBroker.Registration.State()
		Expect(state).To(Equal(broker.Unregistered))
		Expect(err).To(MatchError(broker.ErrRegistrationBlocked), "still blocked")
		Expect(secondBroker.Exited()).NotTo(BeClosed(), "a cell never confirmed waits for an operator: it does not stop")
	})

	It("rejects the old cell after its ComputeCell is recreated", func(ctx SpecContext) {
		cell, cfg := unregistered(ctx, "recreated")
		local, localClient := localCell()
		stop := start(local, cell, cfg)
		Eventually(func(g Gomega) {
			g.Expect(identityOf(g, localClient).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		stop()

		By("recreating the ComputeCell under the same name")
		Expect(central.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: cell}})).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(central.Get(ctx, client.ObjectKey{Name: cell}, &computev1alpha1.ComputeCell{}))
		}).Should(BeTrue())
		createCell(ctx, cell)

		By("central denies the old cell's certificate everything, its registration too")
		c := clientFor(cfg)
		Expect(apierrors.IsForbidden(c.Get(ctx, client.ObjectKey{Name: cell}, &computev1alpha1.ComputeCell{}))).To(BeTrue())
		fresh := &computev1alpha1.ComputeCell{}
		Expect(central.Get(ctx, client.ObjectKey{Name: cell}, fresh)).To(Succeed())
		fresh.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "id-old", RegisteredAt: metav1.Now()}
		Expect(apierrors.IsForbidden(c.Status().Update(ctx, fresh))).To(BeTrue())

		By("the old cell joins the new ComputeCell: a conflict, and the new cell stays unregistered")
		cfg = testenv.CellPrincipal(ctx, cell)
		start(local, cell, cfg)
		Eventually(func(g Gomega) { conflicting(g, localClient) }).WithTimeout(30 * time.Second).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(registration(g, cell)).To(BeNil()) }).WithTimeout(3 * time.Second).Should(Succeed())

		By("central denies an unregistered cell everything but its registration")
		err := clientFor(cfg).List(ctx, &runtimev1alpha1.MachineInstanceList{}, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelCell: cell})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})

	It("resumes a registration that crashed before the central CAS", func(ctx SpecContext) {
		cell, cfg := unregistered(ctx, "resume")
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

		start(local, cell, cfg)
		Eventually(func(g Gomega) {
			reg := registration(g, cell)
			g.Expect(reg).NotTo(BeNil())
			g.Expect(reg.CellIdentityUID).To(Equal(id.UID), "central records the identity made before the crash")
			g.Expect(identityOf(g, localClient).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})

	// A registration confirmed and lost later ends the broker (spec §3.5:
	// a conflict stops synchronization): what it attached to central —
	// delivery, reflection, capacity — stops with it, and a restarted
	// broker stays detached. lost runs the scenario; lose loses the
	// registration of cell, whose cell local serves.
	lost := func(ctx SpecContext, base string, want error, lose func(cell string, local client.Client)) {
		cell, cfg := unregistered(ctx, base)
		local, localClient := localCell()
		b := run(local, cell, cfg)
		Eventually(func(g Gomega) {
			g.Expect(identityOf(g, localClient).Status.Registration).To(Equal(runtimev1alpha1.CellRegistrationRegistered))
		}).WithTimeout(30 * time.Second).Should(Succeed())

		// reflect sets HostScheduled of the cell's copy to reason; reflected reports
		// whether central's instance carries it.
		reflect := func(inst *runtimev1alpha1.MachineInstance, reason string) {
			Eventually(func() error {
				cp := &runtimev1alpha1.MachineInstance{}
				if err := localClient.Get(ctx, client.ObjectKeyFromObject(inst), cp); err != nil {
					return err
				}
				meta.SetStatusCondition(&cp.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionHostScheduled, Status: metav1.ConditionFalse, Reason: reason, Message: "a spec", ObservedGeneration: cp.Generation})
				return localClient.Status().Update(ctx, cp)
			}).Should(Succeed())
		}
		reflected := func(inst *runtimev1alpha1.MachineInstance, reason string) func(g Gomega) bool {
			return func(g Gomega) bool {
				cur := &runtimev1alpha1.MachineInstance{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
				c := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
				return c != nil && c.Reason == reason
			}
		}

		By("delivering and reflecting while the registration holds")
		inst := placeOn(ctx, liveRef(ctx, cell), uniq(base))
		Eventually(localClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
			WithTimeout(30 * time.Second).Should(Succeed())
		reflect(inst, "BeforeTheLoss")
		Eventually(reflected(inst, "BeforeTheLoss")).WithTimeout(30 * time.Second).Should(BeTrue())

		By("losing the registration")
		lose(cell, localClient)

		By("the broker stops by itself")
		Eventually(b.Exited()).WithTimeout(30 * time.Second).Should(BeClosed())
		Expect(b.Err()).To(MatchError(want))

		By("nothing is delivered or reflected any more")
		later := placeOn(ctx, liveRef(ctx, cell), uniq(base))
		reflect(inst, "AfterTheLoss")
		Consistently(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(localClient.Get(ctx, client.ObjectKeyFromObject(later), &runtimev1alpha1.MachineInstance{}))).To(BeTrue(), "delivered")
			g.Expect(reflected(inst, "AfterTheLoss")(g)).To(BeFalse(), "reflected")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("a restarted broker stays detached")
		again := run(local, cell, cfg)
		Eventually(func(g Gomega) {
			_, err := again.Registration.State()
			g.Expect(err).To(MatchError(want))
		}).WithTimeout(30 * time.Second).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(apierrors.IsNotFound(localClient.Get(ctx, client.ObjectKeyFromObject(later), &runtimev1alpha1.MachineInstance{}))).To(BeTrue(), "delivered")
			g.Expect(reflected(inst, "AfterTheLoss")(g)).To(BeFalse(), "reflected")
			g.Expect(again.Exited()).NotTo(BeClosed(), "a broker that never confirmed waits for an operator")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	}

	It("stops an attached broker whose registration is replaced", func(ctx SpecContext) {
		lost(ctx, "replaced", broker.ErrIdentityConflict, func(cell string, _ client.Client) {
			// What an operator's reset and another cell's registration
			// leave: another identity. Central still authorizes the cell's
			// certificate, so only the broker can stop.
			updateCell(ctx, cell, func(c *computev1alpha1.ComputeCell) {
				c.Status.Registration.CellIdentityUID = "another-identity"
			}, true, nil)
		})
	})

	It("stops an attached broker whose CellIdentity is deleted", func(ctx SpecContext) {
		lost(ctx, "deleted", broker.ErrRegistrationBlocked, func(_ string, local client.Client) {
			Expect(local.Delete(ctx, &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}})).To(Succeed())
		})
	})
})

// createCell creates the cell name without a registration; the spec's end
// deletes it.
func createCell(ctx context.Context, name string, hostRanges ...string) {
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive, HostRanges: hostRanges}}
	Expect(central.Create(ctx, cell)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		_ = central.Delete(ctx, cell)
	})
}

// placeOn creates the instance that holds a place for machine in the cell ref: what the
// broker delivers and reflects without any grant. It is of no Machine, so no controller of
// central writes to it.
func placeOn(ctx context.Context, ref *runtimev1alpha1.CellObjectReference, machine string) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: machine + ".e1", Labels: map[string]string{runtimev1alpha1.LabelCell: ref.Name}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + machine)}, Epoch: 1,
			Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{},
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")}},
			CellRef: ref},
	}
	Expect(central.Create(ctx, inst)).To(Succeed())
	return inst
}
