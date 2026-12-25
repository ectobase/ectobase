// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a cell without its CellConfiguration", func() {
	ctx := context.Background()

	// That the cell binds nothing it was given before is shown by internal/hostscheduler:
	// central gives a cell nothing that takes no placement.
	It("registers and heartbeats, tells central it takes no placement, gets no Machine, and recovers once a cell admin creates it", func() {
		const name = "cell-unconfigured"
		By("a cell whose installer has not created its CellConfiguration yet, with its three processes and one host")
		c, cell := testenv.StartCellClient(scheme, testenv.WithoutCellConfiguration())
		h := newFakeHost("host-u1", c, cell)
		testenv.CreateCell(ctx, central, name, map[string]string{"golden": name}, h.elsewhere()...)
		cells.add(name, c)
		b := testenv.RunBroker(cell, scheme, brokerConfig(name))
		stopControllers := testenv.StartCellControllers(cell, scheme)
		h.start()
		DeferCleanup(func(ctx SpecContext) {
			h.stop()
			stopControllers()
			b.Stop()
			cells.remove(name)
			// Nothing renews the cell's heartbeat any more: retire and
			// delete the cell.
			testenv.DeleteCell(ctx, central, name)
		})
		computeCell := func(g Gomega) *computev1alpha1.ComputeCell {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, cc)).To(Succeed())
			return cc
		}
		condition := func(g Gomega, t string) *metav1.Condition {
			cond := meta.FindStatusCondition(computeCell(g).Status.Conditions, t)
			g.Expect(cond).NotTo(BeNil(), t)
			return cond
		}
		room := func(g Gomega) int64 {
			got := computeCell(g)
			for _, cl := range got.Status.Classes {
				if cl.Name == "small" {
					return cl.Allocatable
				}
			}
			g.Expect(got.Status.Classes).NotTo(BeEmpty(), "reported")
			return 0
		}

		By("failing the broker's readiness check cell-configuration")
		Eventually(b.Ready).WithArguments("cell-configuration").Should(Equal(http.StatusInternalServerError))

		By("registering and heartbeating all the same, and reporting why the cell takes no placement")
		Eventually(func(g Gomega) {
			for _, t := range []string{computev1alpha1.ConditionRegistered, computev1alpha1.ConditionConnected, computev1alpha1.ConditionHealthReported} {
				g.Expect(condition(g, t).Status).To(Equal(metav1.ConditionTrue), t)
			}
			sr := condition(g, computev1alpha1.ConditionSchedulingReady)
			g.Expect(sr.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(sr.Reason).To(Equal(computev1alpha1.ReasonCellConfigurationMissing))
			eh := condition(g, computev1alpha1.ConditionExecutionHealthy)
			g.Expect(eh.Status).To(Equal(metav1.ConditionUnknown))
			g.Expect(eh.Reason).To(Equal(computev1alpha1.ReasonCellConfigurationMissing))
			health := computeCell(g).Status.Health
			g.Expect(health).NotTo(BeNil())
			g.Expect(health.Hosts.Total).To(Equal(int32(1)), "the host is counted")
			g.Expect(health.Hosts.Ready).To(Equal(int32(1)))
			g.Expect(health.Hosts.Schedulable).To(BeZero())
			g.Expect(room(g)).To(BeZero(), "central sees no room in the cell")
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(condition(g, computev1alpha1.ConditionSchedulingReady).Status).To(Equal(metav1.ConditionFalse))
			g.Expect(condition(g, computev1alpha1.ConditionConnected).Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("a Machine for that cell: central gives it to no cell, and says why")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "unconfigured-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		m := createMachine(ns.Name, "idle", "small", &metav1.LabelSelector{MatchLabels: map[string]string{"golden": name}})
		DeferCleanup(func() { releaseMachine(m, []*fakeHost{h}) })
		waitRefused(m, "cell "+name+" is not SchedulingReady")

		By("a cell admin creating the configuration: the broker is ready, the cell takes placement again, and the Machine runs")
		created := time.Now()
		testenv.SetCellConfiguration(ctx, c, cellConfiguration())
		const bound = 30 * time.Second
		Eventually(b.Ready).WithArguments("cell-configuration").WithTimeout(bound).Should(Equal(http.StatusOK))
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(got.Status.Host).To(Equal(h.name))
			g.Expect(condition(g, computev1alpha1.ConditionSchedulingReady).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(condition(g, computev1alpha1.ConditionExecutionHealthy).Reason).NotTo(Equal(computev1alpha1.ReasonCellConfigurationMissing))
			g.Expect(computeCell(g).Status.Health.Hosts.Schedulable).To(Equal(int32(1)))
			g.Expect(room(g)).To(Equal(int64(1)), "the host's room, net of the Machine")
		}).WithTimeout(bound).Should(Succeed())
		Expect(time.Since(created)).To(BeNumerically("<", bound))
	})
})
