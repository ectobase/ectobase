// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// brokerReport is what the broker's capacity reporter computes for class of
// the cell as c reads it (internal/broker's
// CapacityReporter.Reconcile: the live hosts' records): allocatable and
// allocated; -1, -1 if the class is not reported.
func brokerReport(ctx context.Context, g Gomega, c client.Client, class string) (int64, int64) {
	cfg := &runtimev1alpha1.CellConfiguration{}
	g.Expect(c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
	hosts := &runtimev1alpha1.HostList{}
	g.Expect(c.List(ctx, hosts)).To(Succeed())
	leases := &coordinationv1.LeaseList{}
	g.Expect(c.List(ctx, leases, client.InNamespace(runtimev1alpha1.DefaultHostLeaseNamespace))).To(Succeed())
	recs := &runtimev1alpha1.HostAllocationList{}
	g.Expect(c.List(ctx, recs)).To(Succeed())
	records := map[string]*runtimev1alpha1.HostAllocation{}
	for i := range recs.Items {
		records[recs.Items[i].Name] = &recs.Items[i]
	}
	insts := &runtimev1alpha1.MachineInstanceList{}
	g.Expect(c.List(ctx, insts)).To(Succeed())
	classes := map[string]corev1.ResourceList{}
	for _, i := range insts.Items {
		classes[i.Spec.Class.Name] = i.Spec.Class.Resources
	}
	live := hostscheduler.LiveRecordedHosts(hosts.Items, leases.Items, records, nil,
		func(*coordinationv1.Lease) bool { return true }, time.Now(), cfg.Spec)
	roomy, _ := hostscheduler.FromRecords(live, records, "")
	for _, c := range hostscheduler.Capacity(roomy, insts.Items, classes) {
		if c.Name == class {
			return c.Allocatable, c.Allocated
		}
	}
	return -1, -1
}

// §7 #20: a record reaches its entry limit (runtime.MaxAllocationEntries,
// 512), on a cell of its own: one host with ample cpu and memory, the cell
// scheduler, and 512 instances of 1m cpu and 1Mi placed on it.
var _ = Describe("a record at its entry limit", Ordered, func() {
	const (
		host = "full-h"
		cell = "cell-a"
		ns   = "full"
	)
	var (
		cc    *testenv.Cell
		c     client.Client
		sched *testenv.Process
	)
	BeforeAll(func(ctx SpecContext) {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		cfg := cc.AdminConfig()
		cfg.QPS = -1
		var err error
		c, err = client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000"), corev1.ResourceMemory: resource.MustParse("1Ti")}}}
		Expect(c.Create(ctx, h)).To(Succeed())
		ready := metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionTrue).
			WithReason("Test").WithMessage("test").WithLastTransitionTime(metav1.Now())
		Expect(c.Status().Apply(ctx, runtimeac.Host(host).WithStatus(runtimeac.HostStatus().WithConditions(ready)),
			client.FieldOwner("test-computelet-ready"), client.ForceOwnership)).To(Succeed())
		rctx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)
		go func() {
			defer GinkgoRecover()
			for {
				holder, err := testenv.ReadHostLeaseHolder(rctx, c, host)
				if err == nil {
					err = c.Apply(rctx, coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
						WithHolderIdentity(holder).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now()))),
						client.FieldOwner("test-computelet"), client.ForceOwnership)
				}
				if rctx.Err() != nil {
					return // the call was cut off with the specs
				}
				Expect(err).NotTo(HaveOccurred(), "renewing the Lease of %s", host)
				select {
				case <-rctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}()
		Expect(testenv.ReadyHost(ctx, c, host)).To(Succeed())
		// The scheduler at the client rate its binary defaults to on the cell
		// branch (100/200; client-go's 5 would take minutes to fill).
		sc := cc.SchedulerConfig()
		sc.QPS, sc.Burst = 100, 200
		sched = testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{Config: sc})
		DeferCleanup(sched.Stop)
	})

	instance := func(i int) *runtimev1alpha1.MachineInstance {
		name := fmt.Sprintf("i%03d", i)
		return &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{runtimev1alpha1.LabelCell: cell,
				runtimev1alpha1.LabelMachineUID: "m-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "tiny", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1m"), corev1.ResourceMemory: resource.MustParse("1Mi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: cell, UID: "cell-uid"},
			},
		}
	}
	bound := func(ctx context.Context, g Gomega) int {
		list := &runtimev1alpha1.MachineInstanceList{}
		g.Expect(c.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{runtimev1alpha1.LabelHost: host})).To(Succeed())
		return len(list.Items)
	}
	record := func(ctx context.Context, g Gomega) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec
	}

	AfterEach(func(ctx SpecContext) {
		if !CurrentSpecReport().Failed() {
			return
		}
		rec := record(ctx, Default)
		GinkgoWriter.Printf("RECORD %d entries, %d bytes\n", len(rec.Spec.Entries), runtimeapi.AllocationBytes(rec))
	})

	It("refuses a 513th entry: the scheduler names the limit, a direct reservation is invalid, the broker reports no room, and a deletion makes room (§7 #20)", func(ctx SpecContext) {
		By(fmt.Sprintf("%d instances are placed on %s", runtimeapi.MaxAllocationEntries, host))
		for i := range runtimeapi.MaxAllocationEntries {
			Expect(c.Create(ctx, instance(i))).To(Succeed())
		}
		Eventually(func(g Gomega) {
			g.Expect(bound(ctx, g)).To(Equal(runtimeapi.MaxAllocationEntries))
			rec := record(ctx, g)
			g.Expect(rec.Spec.Entries).To(HaveLen(runtimeapi.MaxAllocationEntries))
			g.Expect(runtimev1alpha1.AllocationFull(rec)).To(BeTrue())
		}).WithTimeout(5 * time.Minute).WithPolling(time.Second).Should(Succeed())

		By("the 513th gets HostScheduled=False/NoFit naming the entry limit")
		last := instance(runtimeapi.MaxAllocationEntries)
		Expect(c.Create(ctx, last)).To(Succeed())
		Eventually(func(g Gomega) {
			cur := &runtimev1alpha1.MachineInstance{}
			g.Expect(c.Get(ctx, client.ObjectKeyFromObject(last), cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(cond.Message).To(ContainSubstring("entry limit"))
			g.Expect(cur.Spec.HostRef).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())

		By("a direct 513th reservation is invalid (422)")
		cur := &runtimev1alpha1.MachineInstance{}
		Expect(c.Get(ctx, client.ObjectKeyFromObject(last), cur)).To(Succeed())
		rec := record(ctx, Default)
		rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{
			InstanceUID: cur.UID, Epoch: cur.Spec.Epoch, Instance: runtimev1alpha1.AllocationInstance{Namespace: ns, Name: cur.Name},
			MachineUID: cur.Spec.MachineRef.UID, Resources: cur.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved,
			InstanceResourceVersion: cur.ResourceVersion, ReservedAt: new(metav1.Now())})
		err := c.Update(ctx, rec)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring(fmt.Sprint(runtimeapi.MaxAllocationEntries)))

		By("the broker reports no room for the class, and its 513 copies allocated")
		Eventually(func(g Gomega) {
			allocatable, allocated := brokerReport(ctx, g, c, "tiny")
			g.Expect(allocatable).To(BeZero())
			g.Expect(allocated).To(BeEquivalentTo(runtimeapi.MaxAllocationEntries+1), "the class's copies, bound or waiting")
		}).Should(Succeed())

		By("deleting one placed instance makes room once its host let go: the 513th is placed")
		first := instance(0)
		Expect(c.Delete(ctx, first)).To(Succeed())
		Expect(c.Get(ctx, client.ObjectKeyFromObject(first), first)).To(Succeed(), "it is held for its host")
		Expect(applyutil.DropFinalizer(ctx, c, c, first, runtimev1alpha1.FinalizerComputelet)).To(Succeed())
		Eventually(func(g Gomega) *runtimev1alpha1.HostReference {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(c.Get(ctx, client.ObjectKeyFromObject(last), got)).To(Succeed())
			return got.Spec.HostRef
		}).WithTimeout(time.Minute).ShouldNot(BeNil())
		Expect(record(ctx, Default).Spec.Entries).To(HaveLen(runtimeapi.MaxAllocationEntries))
	})
})
