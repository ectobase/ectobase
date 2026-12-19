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
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("drain", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	newHost := func(drain bool) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: ns.Name + "-h", Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a"}},
			Spec: runtimev1alpha1.HostSpec{Drain: drain, Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		return h.Name
	}
	setDrain := func(host string, drain bool) {
		Expect(pool.Apply(ctx, runtimeac.Host(host).WithSpec(runtimeac.HostSpec().WithDrain(drain)),
			client.FieldOwner("test-operator"), client.ForceOwnership)).To(Succeed())
	}
	newCopy := func(name, host string, role runtimev1alpha1.Role) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelHost: host}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-" + name)},
				Epoch:      1, Role: role,
				Class:   runtimev1alpha1.InstanceClass{Name: "small"},
				HostRef: &runtimev1alpha1.HostReference{Name: host, UID: "host-uid"},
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

	It("asks the Active copies of a draining host to migrate, counts what is still bound, and reports Drained once none is", func() {
		h := newHost(true)
		web := newCopy("web.e1", h, runtimev1alpha1.RoleActive)
		target := newCopy("db.e2", h, runtimev1alpha1.RoleMigrationTarget)
		leaving := newCopy("old.e1", h, runtimev1alpha1.RoleActive)
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), leaving)).To(Succeed())
		Expect(pool.Delete(ctx, leaving)).To(Succeed())

		Eventually(func(g Gomega) {
			c, generation := requested(g, "web.e1")
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonDrain))
			g.Expect(c.ObservedGeneration).To(Equal(generation), "current for the copy, so the broker reflects it")
			d := drained(g, h)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(d.Reason).To(Equal(runtimev1alpha1.ReasonDraining))
			g.Expect(d.Message).To(ContainSubstring("3 instance(s)"), "every copy bound counts, a target and one being deleted included")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			for _, name := range []string{"db.e2", "old.e1"} {
				c, _ := requested(g, name)
				g.Expect(c).To(BeNil(), "only an Active copy that is not being deleted is asked to migrate: %s", name)
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("letting every copy go")
		Expect(pool.Delete(ctx, web)).To(Succeed())
		Expect(pool.Delete(ctx, target)).To(Succeed())
		// DropFinalizer patches the entry at the index the object it is given
		// shows: read the copy, which the computelet's apply gave its finalizer.
		Expect(pool.Get(ctx, key(leaving.Name), leaving)).To(Succeed())
		Expect(applyutil.DropFinalizer(ctx, pool, pool, leaving, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
		Eventually(func(g Gomega) {
			d := drained(g, h)
			g.Expect(d).NotTo(BeNil())
			g.Expect(d.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(d.Reason).To(Equal(runtimev1alpha1.ReasonDrained))
		}).Should(Succeed())
	})

	It("counts only the copies of the Host's current incarnation toward Drained", func() {
		h := newHost(true)
		newCopy("web.e1", h, runtimev1alpha1.RoleActive)
		Eventually(func(g Gomega) {
			c := drained(g, h)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		}).Should(Succeed())
		By("the Host recreated under its name: web.e1 is bound to a lost incarnation")
		old := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: h}, old)).To(Succeed())
		Expect(pool.Delete(ctx, old)).To(Succeed())
		Expect(pool.Create(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h, Labels: old.Labels}, Spec: old.Spec})).To(Succeed())
		Eventually(func(g Gomega) {
			c := drained(g, h)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("takes the request and Drained back once the drain is unset, under its own field manager", func() {
		h := newHost(false)
		newCopy("web.e1", h, runtimev1alpha1.RoleActive)
		Consistently(func(g Gomega) {
			c, _ := requested(g, "web.e1")
			g.Expect(c).To(BeNil())
			g.Expect(drained(g, h)).To(BeNil())
		}).WithTimeout(time.Second).Should(Succeed())

		setDrain(h, true)
		Eventually(func(g Gomega) {
			c, _ := requested(g, "web.e1")
			g.Expect(c).NotTo(BeNil())
			g.Expect(drained(g, h)).NotTo(BeNil())
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.ManagedFields).To(ContainElement(HaveField("Manager", hostwatch.DrainFieldManager)))
		}).Should(Succeed())

		setDrain(h, false)
		Eventually(func(g Gomega) {
			c, _ := requested(g, "web.e1")
			g.Expect(c).To(BeNil())
			g.Expect(drained(g, h)).To(BeNil())
		}).Should(Succeed())
	})
})
