// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The runtime inventory a computelet reports on its Host (cell allocation
// and fencing design §4.19; the minimal evidence path of B7.4b.16: no
// journal, no quiescence yet).
var _ = Describe("runtime inventory", func() {
	ctx := context.Background()

	host := func(name string) *runtimev1alpha1.Host {
		h := &runtimev1alpha1.Host{}
		Expect(pool.Get(ctx, client.ObjectKey{Name: name}, h)).To(Succeed())
		return h
	}

	It("reports the machines of its incarnation, of its Lease's session, echoing its record's nonce", func() {
		h := newFakeHost()
		h.start()
		hh := host(h.name)
		rec := &runtimev1alpha1.HostAllocation{
			ObjectMeta: metav1.ObjectMeta{Name: h.name},
			Spec: runtimev1alpha1.HostAllocationSpec{HostUID: hh.UID,
				Capacity: runtimev1alpha1.AllocationCapacity{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi"),
					HostResourceVersion: "1"},
				Quarantine: &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending, InventoryNonce: "nonce-" + h.name,
					Since: metav1.Now()}},
		}
		// Written as the cell admin would, past the record admission's
		// Host checks: the spec only needs a record to echo.
		Eventually(func() error {
			hh = host(h.name)
			rec.Spec.Capacity.HostResourceVersion = hh.ResourceVersion
			rec.Spec.Capacity.NICs, rec.Spec.Capacity.UnlimitedNICs = map[string]int64{}, nil
			for _, p := range hh.Status.NetworkPlugins {
				if p.Unlimited {
					rec.Spec.Capacity.UnlimitedNICs = append(rec.Spec.Capacity.UnlimitedNICs, p.Name)
				} else {
					rec.Spec.Capacity.NICs[p.Name] = p.Capacity
				}
			}
			rec.Spec.ForeignUsage = runtimev1alpha1.ForeignUsage{}
			if inv := hh.Status.Inventory; inv != nil {
				rec.Spec.ForeignUsage.InventorySession, rec.Spec.ForeignUsage.InventorySequence = inv.SessionUID, inv.Sequence
			}
			return pool.Create(ctx, rec.DeepCopy())
		}).Should(Succeed())

		inventory := func(g Gomega) (*runtimev1alpha1.Host, *runtimev1alpha1.HostInventory) {
			hh := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, hh)).To(Succeed())
			g.Expect(hh.Status.Inventory).NotTo(BeNil())
			return hh, hh.Status.Inventory
		}
		Eventually(func(g Gomega) {
			hh, inv := inventory(g)
			g.Expect(inv.HostUID).To(Equal(hh.UID))
			g.Expect(inv.AllocationNonce).To(Equal("nonce-" + h.name))
			g.Expect(inv.Machines).To(BeZero())
			lease := leaseOf(g, h.name)
			_, session, _ := hostlease.Parse(*lease.Spec.HolderIdentity)
			g.Expect(inv.SessionUID).To(Equal(session))
			g.Expect(meta.IsStatusConditionTrue(hh.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)).To(BeTrue())
			g.Expect(meta.IsStatusConditionFalse(hh.Status.Conditions, runtimev1alpha1.ConditionForeignMachines)).To(BeTrue())
		}).Should(Succeed())
		_, first := inventory(Default)

		By("a machine no entry of the incarnation explains is foreign, and preserved")
		_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref: &machinev1alpha1.MachineRef{Id: "stray", MachineId: "m-stray", Epoch: 1}, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Power: machinev1alpha1.Power_POWER_ON, Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}}})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			hh, inv := inventory(g)
			g.Expect(inv.Sequence).To(BeNumerically(">", first.Sequence))
			g.Expect(inv.Machines).To(Equal(int32(1)))
			g.Expect(inv.Explained).To(BeZero())
			g.Expect(inv.ForeignMachines).To(ConsistOf(HaveField("ID", "stray")))
			g.Expect(meta.IsStatusConditionTrue(hh.Status.Conditions, runtimev1alpha1.ConditionForeignMachines)).To(BeTrue())
		}).Should(Succeed())
		Consistently(h.machineCount).WithTimeout(2*time.Second).Should(Equal(1), "a foreign machine is never deleted")

	})

	// incomplete is h's InventoryComplete condition once it is False.
	incomplete := func(g Gomega, name string) *metav1.Condition {
		c := meta.FindStatusCondition(host(name).Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		return c
	}

	It("reports an incomplete inventory while the runtime cannot list its machines, and a complete one again after (B7.4b.16 Step 3)", func() {
		h := newFakeHost()
		h.calls.failWith(listMachines, status.Error(codes.Unavailable, "the runtime is down"))
		h.start()
		Eventually(func(g Gomega) { g.Expect(incomplete(g, h.name).Reason).To(Equal("RuntimeUnavailable")) }).Should(Succeed())
		h.calls.failWith(listMachines, nil)
		Eventually(func() bool {
			return meta.IsStatusConditionTrue(host(h.name).Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
		}).Should(BeTrue())
	})

	It("lists at most 64 foreign machines, reports the inventory incomplete beyond, and stops none (B7.4b.16 Step 3)", func() {
		h := newFakeHost()
		for i := range 65 {
			_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
				Ref:  &machinev1alpha1.MachineRef{Id: fmt.Sprintf("stray-%d", i), MachineId: fmt.Sprintf("m-stray-%d", i), Epoch: 1},
				Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
				Spec: &machinev1alpha1.MachineSpec{Power: machinev1alpha1.Power_POWER_ON, Resources: &machinev1alpha1.Resources{CpuMillis: 100, MemoryBytes: 1 << 20}}})
			Expect(err).NotTo(HaveOccurred())
		}
		h.start()
		Eventually(func(g Gomega) {
			g.Expect(incomplete(g, h.name).Reason).To(Equal("TooManyForeign"))
			inv := host(h.name).Status.Inventory
			g.Expect(inv).NotTo(BeNil())
			g.Expect(inv.Machines).To(Equal(int32(65)))
			g.Expect(inv.ForeignMachines).To(HaveLen(64))
		}).Should(Succeed())
		Consistently(h.machineCount).WithTimeout(2*time.Second).Should(Equal(65), "a foreign machine is never stopped or deleted")
		Expect(h.calls.count("/" + machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName + "/DeleteMachine")).To(BeZero())
		Expect(h.calls.count("/" + machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName + "/UpdatePower")).To(BeZero())
	})
})

// leaseOf is host's Lease.
func leaseOf(g Gomega, host string) *coordinationv1.Lease {
	lease := &coordinationv1.Lease{}
	g.Expect(pool.Get(context.Background(), client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, lease)).To(Succeed())
	return lease
}
