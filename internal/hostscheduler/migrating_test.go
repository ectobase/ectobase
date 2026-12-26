// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("host scheduler and migration", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	hostName := func(suffix string) string { return ns.Name + "-" + suffix }

	// newHost creates a live, Ready 2 cpu / 2Gi host of this spec's pool (named after
	// its namespace) with labels, draining or not.
	newHost := func(suffix string, labels map[string]string, drain bool) string {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: hostName(suffix), Labels: map[string]string{}},
			Spec: runtimev1alpha1.HostSpec{Drain: drain, Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}},
		}
		for k, v := range labels {
			h.Labels[k] = v
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, h)
		// Renewed twice: the scheduler takes a host only once it saw a
		// renewal happen.
		for range 2 {
			lease := coordinationv1ac.Lease(h.Name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, h.Name)).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
			Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
		markReady(ctx, h.Name, metav1.ConditionTrue)
		Expect(testenv.ReadyHost(ctx, pool, h.Name)).To(Succeed())
		return h.Name
	}
	group := func(g string) map[string]string {
		return map[string]string{runtimev1alpha1.LabelLiveMigration: "true", runtimev1alpha1.LabelMigrationGroup: g}
	}

	hostOf := func(name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, key(name), inst); err != nil || inst.Spec.HostRef == nil {
			return ""
		}
		return inst.Spec.HostRef.Name
	}
	// newExecution creates the execution of the Machine web at epoch on this spec's pool,
	// with no grant. It waits until the scheduler bound it to host, if that is not empty.
	newExecution := func(epoch int64, host string, mutate func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Labels: map[string]string{runtimev1alpha1.LabelCell: testCell}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-web")},
				Epoch:      epoch,
				Power:      runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
				}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
			},
		}
		if host != "" {
			inst.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
		}
		if mutate != nil {
			mutate(inst)
		}
		Expect(testenv.CreateExecution(ctx, pool, inst)).To(Succeed())
		if host != "" {
			Eventually(hostOf).WithArguments(inst.Name).Should(Equal(host))
		}
		return inst
	}
	// newTarget creates the target of a live migration of web.e2 out of the group g1, as
	// the cell does: it holds a place, which is all that it is placed for.
	newTarget := func() *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		return newExecution(3, "", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role, i.Spec.MigrationGroup = runtimev1alpha1.RoleMigrationTarget, "g1"
			i.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}
			i.Spec.Reservation = &runtimev1alpha1.InstanceReservation{}
		})
	}
	noFit := func(g Gomega, name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
		return c.Message
	}

	BeforeEach(func() {
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("hostsched-mig-")}}
		deleteInstances(ns.Name)
	})

	It("binds a migration target only to a live-migration host of its group, never to its source's host", func() {
		src := newHost("src", group("g1"), false)
		newHost("other-group", group("g2"), false)
		newHost("not-live", map[string]string{runtimev1alpha1.LabelMigrationGroup: "g1"}, false)
		newExecution(2, src, nil)
		newTarget()

		Eventually(func(g Gomega) { g.Expect(noFit(g, "web.e3")).To(ContainSubstring(`migration group "g1"`)) }).Should(Succeed())
		Consistently(hostOf).WithArguments("web.e3").WithTimeout(2*time.Second).Should(BeEmpty(), "the source's own host is of the group, but holds the source")

		By("adding a host of the group")
		same := newHost("same-group", group("g1"), false)
		Eventually(hostOf).WithArguments("web.e3").Should(Equal(same))
	})

	It("holds both copies' entries for the whole migration: the source's on its host, the target's on its own, reserved before its bind (design §4.7)", func() {
		src := newHost("src", group("g1"), false)
		dst := newHost("dst", group("g1"), false)
		source := newExecution(2, src, nil)
		target := newTarget()
		Eventually(hostOf).WithArguments("web.e3").Should(Equal(dst))

		entry := func(g Gomega, host string, inst *runtimev1alpha1.MachineInstance) runtimev1alpha1.AllocationState {
			rec := &runtimev1alpha1.HostAllocation{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
			for _, e := range rec.Spec.Entries {
				if e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch {
					return e.State
				}
			}
			return ""
		}
		Eventually(func(g Gomega) {
			g.Expect(entry(g, src, source)).To(Equal(runtimev1alpha1.AllocationBound), "the source keeps its entry")
			g.Expect(entry(g, dst, target)).To(Equal(runtimev1alpha1.AllocationBound), "the target holds its own, on its host")
			g.Expect(entry(g, dst, source)).To(BeEmpty())
			g.Expect(entry(g, src, target)).To(BeEmpty())
		}).Should(Succeed())
	})

	It("prefers the host an offline migration's hint names, and binds elsewhere when the hint names no host", func() {
		a := newHost("a", nil, false)
		b := newHost("b", nil, false)
		newExecution(2, "", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: b}
		})
		Eventually(hostOf).WithArguments("web.e2").Should(Equal(b), "preferred over a, which bin-packing would pick")

		newExecution(4, "", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "nowhere"}
		})
		Eventually(hostOf).WithArguments("web.e4").Should(Equal(a), "a hint naming no host strands nothing")
	})

	It("binds nothing new to a draining host", func() {
		newHost("draining", nil, true)
		newExecution(2, "", nil)
		Eventually(func(g Gomega) { noFit(g, "web.e2") }).Should(Succeed())
		Consistently(hostOf).WithArguments("web.e2").WithTimeout(2 * time.Second).Should(BeEmpty())

		open := newHost("open", nil, false)
		Eventually(hostOf).WithArguments("web.e2").Should(Equal(open))
	})
})
