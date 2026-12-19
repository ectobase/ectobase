// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("a cell without its CellConfiguration", func() {
	ctx := context.Background()

	It("registers and heartbeats, tells central it takes no placement, binds nothing, and recovers once a cell admin creates it", func() {
		const name = "pool-unconfigured"
		By("a cell whose installer has not created its CellConfiguration yet, with its three processes and one host")
		c, cell := testenv.StartPool(scheme, name, testenv.WithoutCellConfiguration())
		_, mp := testenv.CreateCell(ctx, central, cellOf(name), name, map[string]string{"golden": name})
		b := testenv.RunBroker(cell, scheme, brokerConfig(name))
		stopControllers := testenv.StartCellControllers(cell, scheme)
		h := newFakeHost("host-u1", name, c, cell)
		h.start()
		DeferCleanup(func(ctx SpecContext) {
			h.stop()
			stopControllers()
			b.Stop()
			// Nothing renews the cell's heartbeat any more: remove the pool
			// before the CellReconciler declares it Lost, then the cell.
			Expect(client.IgnoreNotFound(central.Delete(ctx, mp))).To(Succeed())
			testenv.DeleteCell(ctx, central, cellOf(name))
		})
		computeCell := func(g Gomega) *computev1alpha1.ComputeCell {
			cc := &computev1alpha1.ComputeCell{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: cellOf(name)}, cc)).To(Succeed())
			return cc
		}
		condition := func(g Gomega, t string) *metav1.Condition {
			cond := meta.FindStatusCondition(computeCell(g).Status.Conditions, t)
			g.Expect(cond).NotTo(BeNil(), t)
			return cond
		}
		room := func(g Gomega) int64 {
			got := &computev1alpha1.MachinePool{}
			g.Expect(central.Get(ctx, client.ObjectKey{Name: name}, got)).To(Succeed())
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
			g.Expect(room(g)).To(BeZero(), "central sees no room in the pool")
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(condition(g, computev1alpha1.ConditionSchedulingReady).Status).To(Equal(metav1.ConditionFalse))
			g.Expect(condition(g, computev1alpha1.ConditionConnected).Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("an instance committed to the pool: delivered to the cell, and bound to no host")
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "unconfigured-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "idle.e1", Labels: map[string]string{runtimev1alpha1.LabelPool: name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "idle", UID: "m-idle"}, // a copy is reserved by its Machine
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
				}},
				PoolRef: &runtimev1alpha1.LocalObjectReference{Name: name},
			},
		}
		Expect(central.Create(ctx, inst)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(central.Delete(ctx, inst))).To(Succeed())
			Eventually(c.Get).WithArguments(ctx, client.ObjectKeyFromObject(inst), &runtimev1alpha1.MachineInstance{}).
				WithTimeout(recoveryTimeout).Should(Satisfy(apierrors.IsNotFound))
		})
		copyOf := func(g Gomega) *runtimev1alpha1.MachineInstance {
			cp := &runtimev1alpha1.MachineInstance{}
			g.Expect(c.Get(ctx, client.ObjectKeyFromObject(inst), cp)).To(Succeed())
			return cp
		}
		Eventually(copyOf).Should(Not(BeNil()))
		Consistently(func(g Gomega) {
			g.Expect(copyOf(g).Spec.HostRef).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("a cell admin creating the configuration: the broker is ready, binds the instance, and the cell takes placement again")
		created := time.Now()
		testenv.SetCellConfiguration(ctx, c, cellConfiguration())
		const bound = 30 * time.Second
		Eventually(b.Ready).WithArguments("cell-configuration").WithTimeout(bound).Should(Equal(http.StatusOK))
		Eventually(func(g Gomega) {
			g.Expect(copyOf(g).Spec.HostRef).To(HaveValue(HaveField("Name", h.name)))
			g.Expect(condition(g, computev1alpha1.ConditionSchedulingReady).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(condition(g, computev1alpha1.ConditionExecutionHealthy).Reason).NotTo(Equal(computev1alpha1.ReasonCellConfigurationMissing))
			g.Expect(computeCell(g).Status.Health.Hosts.Schedulable).To(Equal(int32(1)))
			g.Expect(room(g)).To(Equal(int64(1)), "the host's room, net of the bound instance")
		}).WithTimeout(bound).Should(Succeed())
		Expect(time.Since(created)).To(BeNumerically("<", bound))
	})
})
