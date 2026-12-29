// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("drain", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	newHost := func() string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(testenv.DeleteHost(ctx, pool, h.Name)) })
		return h.Name
	}
	setDrain := func(host string, drain bool) {
		Expect(pool.Apply(ctx, runtimeac.Host(host).WithSpec(runtimeac.HostSpec().WithDrain(drain)),
			client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
	}
	// newPlace creates central's instance db.e2, which holds a place on host for a move.
	newPlace := func(host string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "db.e2", Labels: map[string]string{runtimev1alpha1.LabelHost: host}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "db", UID: types.UID("m-" + ns.Name + "-db")},
				Epoch:      2, Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{},
				Class:   runtimev1alpha1.InstanceClass{Name: "small"},
				HostRef: &runtimev1alpha1.HostReference{Name: host, UID: "host-uid", Generation: "x"},
			},
		}
		Expect(testenv.CreateBound(ctx, pool, inst)).To(Succeed())
		return inst
	}
	requested := func(g Gomega, name string) (*metav1.Condition, int64) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested), inst.Generation
	}
	drained := func(g Gomega, host string) *metav1.Condition {
		h := &runtimev1alpha1.Host{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
		return meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionDrained)
	}

	BeforeEach(func() {
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("drain-")}}
	})

	It("asks the executions of a draining host to migrate, counts what is still bound, and reports Drained once none is", func() {
		h := newHost()
		web := newExecution(ctx, ns.Name, "web", h).inst
		place := newPlace(h)
		leaving := newExecution(ctx, ns.Name, "old", h).inst
		setDrain(h, true)
		Expect(pool.Delete(ctx, leaving)).To(Succeed())

		Eventually(func(g Gomega) {
			c, generation := requested(g, web.Name)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonDrain))
			g.Expect(c.ObservedGeneration).To(Equal(generation), "current for the execution")
			d := drained(g, h)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(d.Reason).To(Equal(runtimev1alpha1.ReasonDraining))
			g.Expect(d.Message).To(ContainSubstring("3 instance(s)"), "everything bound counts, a place and what is being deleted included")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			for _, name := range []string{place.Name, leaving.Name} {
				c, _ := requested(g, name)
				g.Expect(c).To(BeNil(), "only an execution that is not being deleted is asked to migrate: %s", name)
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("letting all of it go")
		for _, inst := range []*runtimev1alpha1.MachineInstance{web, place, leaving} {
			Expect(pool.Delete(ctx, inst)).To(Succeed())
			// DropFinalizer patches the entry at the index the object it is given shows.
			err := pool.Get(ctx, key(inst.Name), inst)
			Expect(client.IgnoreNotFound(err)).To(Succeed())
			if err == nil {
				Expect(applyutil.DropFinalizer(ctx, pool, pool, inst, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
			}
		}
		Eventually(func(g Gomega) {
			d := drained(g, h)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(d.Reason).To(Equal(runtimev1alpha1.ReasonDrained))
		}).Should(Succeed())
	})

	It("names the Machines that their own controllers are to evict, and those that cannot move, for as long as that is so", func() {
		h := newHost()
		web := newExecution(ctx, ns.Name, "web", h)
		newExecution(ctx, ns.Name, "db", h)
		setDrain(h, true)
		says := func(message string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				d := drained(g, h)
				g.Expect(d).NotTo(BeNil())
				g.Expect(d.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(d.Message).To(Equal("2 instance(s) are still bound to the host" + message))
			}).Should(Succeed())
		}
		says("")
		strategy := func(s runtimev1alpha1.EvictionStrategy) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				asg := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(web.asg), asg)).To(Succeed())
				asg.Spec.EvictionStrategy = s
				g.Expect(pool.Update(ctx, asg)).To(Succeed())
			}).Should(Succeed())
		}
		strategy(runtimev1alpha1.EvictionStrategyExternal)
		says("; 1 of them stay until their controllers replace and delete the Machines (evictionStrategy External): " + ns.Name + "/web")
		strategy("")
		says("")

		By("the guest of one stands still, so the cell does not move it, and then it runs again")
		state := func(s runtimev1alpha1.InstanceState) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				x := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, key("web.e2"), x)).To(Succeed())
				x.Status.State = s
				g.Expect(pool.Status().Update(ctx, x)).To(Succeed())
			}).Should(Succeed())
		}
		state(runtimev1alpha1.InstanceStatePaused)
		says("; 1 of them cannot move for now: " + ns.Name + "/web (AwaitingOperator: epoch 2 stays on host " + h + ", which is drained: " + lifecycle.PausedMessage + ")")
		state(runtimev1alpha1.InstanceStateRunning)
		says("")
	})

	It("counts only what is bound to the Host's current incarnation toward Drained", func() {
		h := newHost()
		newExecution(ctx, ns.Name, "web", h)
		setDrain(h, true)
		Eventually(func(g Gomega) {
			c := drained(g, h)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		}).Should(Succeed())
		By("the Host recreated under its name: web.e2 is bound to a lost incarnation")
		old := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		Expect(testenv.DeleteHost(ctx, pool, h)).To(Succeed())
		Expect(pool.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h, Labels: old.Labels}, Spec: old.Spec})).To(Succeed())
		Eventually(func(g Gomega) {
			c := drained(g, h)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("takes the request and Drained back once the drain is unset, under its own field manager", func() {
		h := newHost()
		newExecution(ctx, ns.Name, "web", h)
		Consistently(func(g Gomega) {
			c, _ := requested(g, "web.e2")
			g.Expect(c).To(BeNil())
			g.Expect(drained(g, h)).To(BeNil())
		}).WithTimeout(time.Second).Should(Succeed())

		setDrain(h, true)
		Eventually(func(g Gomega) {
			c, _ := requested(g, "web.e2")
			g.Expect(c).NotTo(BeNil())
			g.Expect(drained(g, h)).NotTo(BeNil())
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.ManagedFields).To(ContainElement(HaveField("Manager", hostwatch.DrainFieldManager)))
		}).Should(Succeed())

		setDrain(h, false)
		Eventually(func(g Gomega) {
			c, _ := requested(g, "web.e2")
			g.Expect(c).To(BeNil())
			g.Expect(drained(g, h)).To(BeNil())
		}).Should(Succeed())
	})
})
