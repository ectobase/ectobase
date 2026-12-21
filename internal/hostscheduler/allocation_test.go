// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The allocation records the cell scheduler keeps per Host (B7.4b.10; cell
// allocation and fencing design §4.14, §4.15, §4.21).
var _ = Describe("allocation records", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("alloc-")}}
		deleteInstances(ns.Name)
		// A cell has no Namespace objects: a namespace is a name.
	})

	hostName := func(suffix string) string { return ns.Name + "-" + suffix }

	// newHost creates host suffix of cpu and mem, advertising evpn with 2
	// slots and sriov unlimited.
	newHost := func(suffix, cpu, mem string) *runtimev1alpha1.Host {
		h := &runtimev1alpha1.Host{
			ObjectMeta: metav1.ObjectMeta{Name: hostName(suffix), Labels: map[string]string{runtimev1alpha1.LabelPool: cellPool}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}},
		}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) }, ctx)
		status := runtimeac.HostStatus().WithNetworkPlugins(
			runtimeac.NetworkPlugin().WithName("evpn").WithDeviceKinds(runtimev1alpha1.DeviceKindTAP).WithCapacity(2),
			runtimeac.NetworkPlugin().WithName("sriov").WithDeviceKinds(runtimev1alpha1.DeviceKindTAP).WithUnlimited(true))
		Expect(pool.Status().Apply(ctx, runtimeac.Host(h.Name).WithStatus(status), client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
		return h
	}
	host := func(name string) *runtimev1alpha1.Host {
		h := &runtimev1alpha1.Host{}
		if err := pool.Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
			return nil
		}
		return h
	}
	record := func(name string) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := pool.Get(ctx, client.ObjectKey{Name: name}, rec); err != nil {
			return nil
		}
		return rec
	}
	quarantine := func(name string) runtimev1alpha1.QuarantineReason {
		if rec := record(name); rec != nil && rec.Spec.Quarantine != nil {
			return rec.Spec.Quarantine.Reason
		}
		return ""
	}
	recordOf := func(h *runtimev1alpha1.Host) func(Gomega) {
		return func(g Gomega) {
			rec := record(h.Name)
			g.Expect(rec).NotTo(BeNil())
			g.Expect(rec.Spec.HostUID).To(Equal(h.UID))
		}
	}

	// session is the computelet session of this spec's Leases.
	const session = "5d0c2a51-6a8e-4f0e-9a3b-0c1d2e3f4a5b"
	// renew writes h's Lease, held by session for h's incarnation.
	renew := func(h *runtimev1alpha1.Host) {
		lease := coordinationv1ac.Lease(h.Name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(hostlease.Holder(h.UID, session)).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}
	// report writes h's inventory, of session at seq, echoing the nonce of
	// h's record, complete and explaining every machine, with foreign
	// leftover attachments on plugin, as its computelet would, under its
	// identity: only it reports its inventory (B7.4b.16 Step 4).
	tryReport := func(h *runtimev1alpha1.Host, seq int64, foreign map[string]int) error {
		rec := record(h.Name)
		Expect(rec).NotTo(BeNil())
		nonce := ""
		if rec.Spec.Quarantine != nil {
			nonce = rec.Spec.Quarantine.InventoryNonce
		}
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
		h.Status.Inventory = &runtimev1alpha1.HostInventory{HostUID: h.UID, SessionUID: session, Sequence: seq, ObservedAt: metav1.Now(),
			AllocationNonce: nonce}
		for plugin, n := range foreign {
			for range n {
				h.Status.Inventory.ForeignAttachments = append(h.Status.Inventory.ForeignAttachments,
					runtimev1alpha1.ForeignAttachment{Kind: "Network", Plugin: plugin, Target: "leftover"})
			}
		}
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete, Status: metav1.ConditionTrue, Reason: "Complete"})
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionFalse, Reason: "None"})
		hc, err := client.New(cellEnv.HostConfig(h.Name), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		return hc.Status().Update(ctx, h)
	}
	report := func(h *runtimev1alpha1.Host, seq int64, foreign map[string]int) {
		GinkgoHelper()
		Expect(tryReport(h, seq, foreign)).To(Succeed())
	}
	// cleared waits for h's record to be cleared by an inventory.
	cleared := func(h *runtimev1alpha1.Host) {
		Eventually(recordOf(h)).Should(Succeed())
		renew(h)
		report(h, 1, nil)
		Eventually(quarantine).WithArguments(h.Name).Should(BeEmpty())
	}
	setQuarantineUntil := func(h *runtimev1alpha1.Host, until time.Time) {
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
		h.Status.QuarantineUntil = &metav1.Time{Time: until}
		Expect(pool.Status().Update(ctx, h)).To(Succeed())
	}

	// newInstance creates an unbound instance of 1 cpu and 1Gi.
	newInstance := func(name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
			},
		}
		Expect(pool.Create(ctx, inst)).To(Succeed())
		return inst
	}
	// reserve adds inst's Reserved entry to host's record, as the cell
	// admin (the scheduler's own reservations are B7.4b.11's).
	reserve := func(host string, inst *runtimev1alpha1.MachineInstance) {
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
		Eventually(func() error {
			rec := record(host)
			rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{
				InstanceUID: inst.UID, Epoch: inst.Spec.Epoch, Instance: runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
				MachineUID: inst.Spec.MachineRef.UID, Resources: inst.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved,
				InstanceResourceVersion: inst.ResourceVersion})
			return pool.Update(ctx, rec)
		}).Should(Succeed())
	}
	entries := func(name string) []runtimev1alpha1.AllocationState {
		rec := record(name)
		if rec == nil {
			return nil
		}
		var out []runtimev1alpha1.AllocationState
		for _, e := range rec.Spec.Entries {
			out = append(out, e.State)
		}
		return out
	}
	hostScheduled := func(inst *runtimev1alpha1.MachineInstance) string {
		got := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, client.ObjectKeyFromObject(inst), got); err != nil {
			return ""
		}
		if c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil {
			return string(c.Status) + "/" + c.Reason
		}
		return ""
	}

	It("creates a record for a new Host, quarantined until an inventory clears it, with the Host's capacity", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(func(g Gomega) {
			rec, h := record(h.Name), host(h.Name)
			g.Expect(rec).NotTo(BeNil())
			g.Expect(rec.Spec.HostUID).To(Equal(h.UID))
			g.Expect(rec.Spec.Capacity.CPU.String()).To(Equal("4"))
			g.Expect(rec.Spec.Capacity.Memory.String()).To(Equal("8Gi"))
			// An unlimited plugin is named unlimited (B7.4b review, I5).
			g.Expect(rec.Spec.Capacity.NICs).To(Equal(map[string]int64{"evpn": 2}))
			g.Expect(rec.Spec.Capacity.UnlimitedNICs).To(Equal([]string{"sriov"}))
			g.Expect(rec.Spec.Capacity.HostResourceVersion).To(Equal(h.ResourceVersion))
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			g.Expect(rec.Spec.Quarantine.Reason).To(Equal(runtimev1alpha1.QuarantineInventoryPending))
			g.Expect(rec.Spec.Quarantine.InventoryNonce).NotTo(BeEmpty())
			g.Expect(rec.Spec.RestorePending).To(BeFalse())
		}).Should(Succeed())
		// Nothing but an inventory of its incarnation clears it.
		Consistently(quarantine).WithArguments(h.Name).WithTimeout(time.Second).Should(Equal(runtimev1alpha1.QuarantineInventoryPending))

		// An inventory of a session the Lease does not name is refused.
		Expect(tryReport(h, 1, nil)).NotTo(Succeed(), "an inventory of no Lease's session")
		Consistently(quarantine).WithArguments(h.Name).WithTimeout(time.Second).Should(Equal(runtimev1alpha1.QuarantineInventoryPending))
		renew(h)
		report(h, 1, nil)
		Eventually(quarantine).WithArguments(h.Name).Should(BeEmpty())
	})

	// The continuous re-quarantine (design §4.17, §4.19; the user's decision
	// of 2026-12-20, B7.5 gate): later inventories of the incarnation
	// quarantine a cleared record again, each reason independent.
	Describe("re-quarantined by later inventories", func() {
		// reportWith writes h's inventory at seq as report does, echoing
		// nonce, then has mutate change it: foreign machines, unresolved
		// operations.
		// The computelet renews its Lease all along: a clear, or a reason's
		// removal, needs a renewal since the record was written (§4.28).
		reportWith := func(h *runtimev1alpha1.Host, seq int64, nonce string, mutate func(*runtimev1alpha1.Host)) {
			GinkgoHelper()
			renew(h)
			Expect(pool.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
			h.Status.Inventory = &runtimev1alpha1.HostInventory{HostUID: h.UID, SessionUID: session, Sequence: seq, ObservedAt: metav1.Now(),
				AllocationNonce: nonce, Machines: 1, Explained: 1}
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete, Status: metav1.ConditionTrue, Reason: "Complete"})
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionFalse, Reason: "None"})
			if mutate != nil {
				mutate(h)
			}
			hc, err := client.New(cellEnv.HostConfig(h.Name), client.Options{Scheme: testenv.CellScheme()})
			Expect(err).NotTo(HaveOccurred())
			Expect(hc.Status().Update(ctx, h)).To(Succeed())
		}
		foreignMachine := func(h *runtimev1alpha1.Host) {
			h.Status.Inventory.Machines = 2
			h.Status.Inventory.ForeignMachines = []runtimev1alpha1.ForeignMachine{{ID: "x", Name: "m-x", Reason: "NoCopy"}}
			meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionForeignMachines, Status: metav1.ConditionTrue, Reason: "Foreign"})
		}
		unresolvedOp := func(h *runtimev1alpha1.Host) {
			h.Status.Inventory.UnresolvedOperations = []runtimev1alpha1.UnresolvedOperation{{Entry: 7, Op: "AttachInterface", Target: "machine x, name eth1", Since: metav1.Now()}}
		}
		both := func(h *runtimev1alpha1.Host) { foreignMachine(h); unresolvedOp(h) }
		// state is the record's quarantine: its reasons and nonce.
		type state struct {
			Reasons []runtimev1alpha1.QuarantineReason
			Nonce   string
		}
		stateOf := func(name string) state {
			rec := record(name)
			if rec == nil || rec.Spec.Quarantine == nil {
				return state{}
			}
			return state{Reasons: rec.Spec.Quarantine.All(), Nonce: rec.Spec.Quarantine.InventoryNonce}
		}
		reasons := func(name string) []runtimev1alpha1.QuarantineReason { return stateOf(name).Reasons }
		const fm, uo = runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineUnresolvedOperations

		It("quarantines a cleared record when a later inventory finds a foreign machine, under a new nonce, and leaves its entries and guests alone", func() {
			h := newHost("a", "4", "8Gi")
			cleared(h)
			inst := newInstance("web")
			reserve(h.Name, inst)
			reportWith(h, 2, "", foreignMachine)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm}))
			got := stateOf(h.Name)
			Expect(got.Nonce).NotTo(BeEmpty())
			rec := record(h.Name)
			Expect(meta.IsStatusConditionFalse(rec.Status.Conditions, runtimev1alpha1.ConditionAllocationConsistent)).To(BeTrue())
			Expect(entries(h.Name)).To(Equal([]runtimev1alpha1.AllocationState{runtimev1alpha1.AllocationReserved}), "a quarantine releases nothing")
			By("a placement on the quarantined host is refused: it has no room")
			other := newInstance("db")
			Eventually(func() error {
				rec := record(h.Name)
				rec.Spec.Entries = append(rec.Spec.Entries, runtimev1alpha1.AllocationEntry{InstanceUID: other.UID, Epoch: 1,
					Instance: runtimev1alpha1.AllocationInstance{Namespace: other.Namespace, Name: other.Name}, MachineUID: other.Spec.MachineRef.UID,
					Resources: other.Spec.Class.Resources, State: runtimev1alpha1.AllocationReserved, InstanceResourceVersion: other.ResourceVersion})
				return pool.Update(ctx, rec)
			}).Should(MatchError(ContainSubstring("quarantined")))
			By("the inventory taken after it, without the machine, clears it")
			reportWith(h, 3, got.Nonce, nil)
			Eventually(reasons).WithArguments(h.Name).Should(BeEmpty())
		})

		It("keeps a foreign machine and an unresolved operation apart: resolving one clears neither the other nor the quarantine", func() {
			h := newHost("a", "4", "8Gi")
			cleared(h)
			reportWith(h, 2, "", both)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm, uo}))
			n := stateOf(h.Name).Nonce
			By("the operation resolved, the machine still foreign")
			reportWith(h, 3, n, foreignMachine)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm}))
			Consistently(stateOf).WithArguments(h.Name).WithTimeout(2*time.Second).Should(Equal(state{Reasons: []runtimev1alpha1.QuarantineReason{fm}, Nonce: n}),
				"a reason that leaves changes no nonce")
			By("the operation uncertain again: a reason entered, a new nonce")
			reportWith(h, 4, n, both)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm, uo}))
			n2 := stateOf(h.Name).Nonce
			Expect(n2).NotTo(Equal(n))
			By("the machine explained, the operation still uncertain")
			reportWith(h, 5, n2, unresolvedOp)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{uo}))
			Consistently(reasons).WithArguments(h.Name).WithTimeout(2 * time.Second).Should(Equal([]runtimev1alpha1.QuarantineReason{uo}))
			By("both resolved")
			reportWith(h, 6, n2, nil)
			Eventually(reasons).WithArguments(h.Name).Should(BeEmpty())
		})

		It("never clears a re-quarantine by an inventory taken before it", func() {
			h := newHost("a", "4", "8Gi")
			cleared(h)
			reportWith(h, 2, "", foreignMachine)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm}))
			n := stateOf(h.Name).Nonce
			By("a clean inventory that echoes no nonce, or an older one")
			// In sequence order: the cell refuses a lower sequence.
			for i, stale := range []string{"", "n-older"} {
				reportWith(h, int64(3+i), stale, nil)
				Consistently(reasons).WithArguments(h.Name).WithTimeout(time.Second).Should(Equal([]runtimev1alpha1.QuarantineReason{fm}))
			}
			By("a clean inventory echoing the re-quarantine's nonce")
			reportWith(h, 5, n, nil)
			Eventually(reasons).WithArguments(h.Name).Should(BeEmpty())
		})

		It("keeps its nonce while the same inventory repeats, so that the next one can clear it", func() {
			h := newHost("a", "4", "8Gi")
			cleared(h)
			reportWith(h, 2, "", both)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{fm, uo}))
			want := stateOf(h.Name)
			for seq := int64(3); seq <= 6; seq++ {
				reportWith(h, seq, want.Nonce, both)
				Consistently(stateOf).WithArguments(h.Name).WithTimeout(500 * time.Millisecond).Should(Equal(want))
			}
			reportWith(h, 7, want.Nonce, nil)
			Eventually(reasons).WithArguments(h.Name).Should(BeEmpty())
		})

		// journalLost reports the inventory incomplete for reason, as the
		// computelet does for a journal that is not verified.
		journalLost := func(reason string) func(*runtimev1alpha1.Host) {
			return func(h *runtimev1alpha1.Host) {
				h.Status.Inventory.Machines, h.Status.Inventory.Explained = 0, 0
				meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionInventoryComplete,
					Status: metav1.ConditionFalse, Reason: reason})
			}
		}
		const jm = runtimev1alpha1.QuarantineJournalMissing

		It("quarantines a cleared record JournalMissing while its journal is not verified, without nonce churn, and removes it only on a complete inventory taken after it", func() {
			for i, reason := range runtimev1alpha1.JournalReasons {
				By("the inventory reports " + reason)
				h := newHost(fmt.Sprintf("j%d", i), "4", "8Gi")
				cleared(h)
				reportWith(h, 2, "", journalLost(reason))
				Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{jm}))
				n := stateOf(h.Name).Nonce
				Expect(n).NotTo(BeEmpty())
				By("while it persists, echoed: no churn")
				reportWith(h, 3, n, journalLost(reason))
				Consistently(stateOf).WithArguments(h.Name).WithTimeout(time.Second).Should(Equal(state{Reasons: []runtimev1alpha1.QuarantineReason{jm}, Nonce: n}))
				By("a complete inventory echoing no nonce, or an older one, removes nothing")
				reportWith(h, 4, "n-older", nil)
				Consistently(reasons).WithArguments(h.Name).WithTimeout(time.Second).Should(Equal([]runtimev1alpha1.QuarantineReason{jm}))
				By("the journal verified again: a complete inventory echoing the nonce")
				reportWith(h, 5, n, nil)
				Eventually(reasons).WithArguments(h.Name).Should(BeEmpty())
			}
		})

		It("adds no JournalMissing for an inventory incomplete for another reason, and keeps it apart from an unresolved operation", func() {
			h := newHost("a", "4", "8Gi")
			cleared(h)
			reportWith(h, 2, "", journalLost("RuntimeUnavailable"))
			Consistently(reasons).WithArguments(h.Name).WithTimeout(time.Second).Should(BeEmpty())
			reportWith(h, 3, "", func(h *runtimev1alpha1.Host) { journalLost(runtimev1alpha1.ReasonJournalMissing)(h); unresolvedOp(h) })
			Eventually(reasons).WithArguments(h.Name).Should(ConsistOf(jm, uo))
			n := stateOf(h.Name).Nonce
			By("the journal verified, the operation still uncertain")
			reportWith(h, 4, n, unresolvedOp)
			Eventually(reasons).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.QuarantineReason{uo}))
		})
	})

	// Restore liveness (design §4.17, the restore procedure's step 5): the
	// scheduler keeps a restorePending record's quarantine standing, so the
	// admin's restore clear always finds the quarantine it needs.
	It("never clears the quarantine of a restorePending record, and the admin's restore clear lowers both", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(recordOf(h)).Should(Succeed())
		Eventually(func() error {
			rec := record(h.Name)
			rec.Spec.RestorePending = true
			return pool.Update(ctx, rec)
		}).Should(Succeed())
		renew(h)
		report(h, 1, nil)
		Consistently(func(g Gomega) {
			rec := record(h.Name)
			g.Expect(rec.Spec.RestorePending).To(BeTrue())
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil(), "the evidence holds, and the quarantine stands")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		By("the admin's restore clear")
		Eventually(func() error {
			renew(h)
			rec, h := record(h.Name), host(h.Name)
			rec.Spec.RestorePending, rec.Spec.Quarantine = false, nil
			rec.Spec.Capacity, rec.Spec.ForeignUsage = testenv.Capacity(h), testenv.ForeignUsage(h)
			return pool.Update(ctx, rec)
		}).Should(Succeed())
		Consistently(quarantine).WithArguments(h.Name).WithTimeout(time.Second).Should(BeEmpty())
	})

	It("follows the Host's capacity, and copies its inventory's foreign usage in the same write", func() {
		h := newHost("a", "4", "8Gi")
		cleared(h)
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(h), h)).To(Succeed())
		h.Spec.Resources[corev1.ResourceMemory] = resource.MustParse("4Gi")
		Expect(pool.Update(ctx, h)).To(Succeed())
		Eventually(func(g Gomega) {
			rec, h := record(h.Name), host(h.Name)
			g.Expect(rec.Spec.Capacity.Memory.String()).To(Equal("4Gi"))
			g.Expect(rec.Spec.Capacity.HostResourceVersion).To(Equal(h.ResourceVersion))
		}).Should(Succeed())

		report(h, 2, map[string]int{"evpn": 2, "gone": 1})
		Eventually(func(g Gomega) {
			rec, h := record(h.Name), host(h.Name)
			g.Expect(rec.Spec.ForeignUsage.NICs).To(Equal(map[string]int64{"evpn": 2, "gone": 1}))
			g.Expect(rec.Spec.ForeignUsage.InventorySession).To(Equal(session))
			g.Expect(rec.Spec.ForeignUsage.InventorySequence).To(Equal(int64(2)))
			g.Expect(rec.Spec.Capacity.HostResourceVersion).To(Equal(h.ResourceVersion))
			// A finite plugin's room is what the leftovers leave; an
			// unlimited one is not limited; a plugin the host lacks, with
			// leftovers on it, overcommits the record.
			g.Expect(rec.Status.Available.NICs).To(HaveKeyWithValue("evpn", int64(0)))
			g.Expect(rec.Status.Available.NICs).NotTo(HaveKey("sriov"))
			g.Expect(meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).To(BeTrue())
		}).Should(Succeed())
	})

	It("mirrors the Host's quarantine into the record, and never lowers it", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(recordOf(h)).Should(Succeed())
		until := time.Now().Add(time.Hour).Truncate(time.Second)
		setQuarantineUntil(h, until)
		lqu := func() time.Time {
			if rec := record(h.Name); rec != nil && rec.Spec.LostQuarantineUntil != nil {
				return rec.Spec.LostQuarantineUntil.Time
			}
			return time.Time{}
		}
		Eventually(lqu).Should(BeTemporally("==", until))
		setQuarantineUntil(h, until.Add(-30*time.Minute))
		Consistently(lqu).WithTimeout(time.Second).Should(BeTemporally("==", until))
	})

	It("keeps a cell admin's release of the mirrored quarantine, and quarantines the name again for a later loss", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(recordOf(h)).Should(Succeed())
		until := time.Now().Add(time.Hour).Truncate(time.Second)
		setQuarantineUntil(h, until)
		lqu := func() *metav1.Time { return record(h.Name).Spec.LostQuarantineUntil }
		Eventually(lqu).ShouldNot(BeNil())
		Expect(testenv.ReleaseLostQuarantine(ctx, pool, h.Name, "fenced by the operator")).To(Succeed())
		Expect(runtimev1alpha1.ReleasedUntil(record(h.Name))).To(HaveField("Time", BeTemporally("==", until)), "the server records the deadline released")
		// The Host still carries that deadline: the scheduler's resyncs
		// must not raise it back, on a Host event or else.
		Expect(pool.Patch(ctx, h, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"poke":"1"}}}`)))).To(Succeed())
		Consistently(lqu).WithTimeout(2 * time.Second).Should(BeNil())
		setQuarantineUntil(h, until.Add(time.Minute))
		Eventually(lqu).Should(HaveField("Time", BeTemporally("==", until.Add(time.Minute))), "a later deadline is a new loss")
	})

	It("retires the record of a deleted Host: voids its reservations, releases its bindings once released, deletes it, and starts the next incarnation's", func() {
		h := newHost("a", "4", "8Gi")
		cleared(h)
		reserved, held := newInstance("reserved"), newInstance("held")
		reserve(h.Name, reserved)
		reserve(h.Name, held)
		Expect(testenv.Bind(ctx, pool, held, h.Name)).To(Succeed())
		Eventually(func() error {
			rec := record(h.Name)
			for i := range rec.Spec.Entries {
				if rec.Spec.Entries[i].Instance.Name == "held" {
					rec.Spec.Entries[i].State = runtimev1alpha1.AllocationBound
				}
			}
			return pool.Update(ctx, rec)
		}).Should(Succeed())
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), held)).To(Succeed())

		Expect(pool.Delete(ctx, h)).To(Succeed())
		// The reservation is voided on its instance first, then removed;
		// the held binding stays until its copy is released.
		Eventually(hostScheduled).WithArguments(reserved).Should(Equal("False/" + runtimev1alpha1.ReasonReservationVoided))
		Eventually(entries).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.AllocationState{runtimev1alpha1.AllocationBound}))
		Consistently(entries).WithArguments(h.Name).WithTimeout(time.Second).Should(HaveLen(1))

		// The forced release (the controller manager's; here the admin's).
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(held), held)).To(Succeed())
		held.Finalizers = nil
		Expect(pool.Update(ctx, held)).To(Succeed())
		Eventually(record).WithArguments(h.Name).Should(BeNil())

		// The name's next incarnation gets a record of its own, quarantined.
		again := newHost("a", "2", "2Gi")
		Eventually(func(g Gomega) {
			rec := record(again.Name)
			g.Expect(rec).NotTo(BeNil())
			g.Expect(rec.Spec.HostUID).To(Equal(again.UID))
			g.Expect(rec.Spec.Quarantine.Reason).To(Equal(runtimev1alpha1.QuarantineInventoryPending))
			// An instance is still bound to the old incarnation: the
			// name's lost-host quarantine is the cell's from now.
			g.Expect(rec.Spec.LostQuarantineUntil).NotTo(BeNil())
		}).Should(Succeed())
	})

	It("keeps a retired record while its lost-host quarantine runs, and only then starts the next incarnation's", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(recordOf(h)).Should(Succeed())
		until := time.Now().Add(4 * time.Second)
		setQuarantineUntil(h, until)
		Eventually(func() *metav1.Time { return record(h.Name).Spec.LostQuarantineUntil }).ShouldNot(BeNil())
		Expect(pool.Delete(ctx, h)).To(Succeed())
		again := newHost("a", "2", "2Gi")
		Consistently(func() types.UID { return record(h.Name).Spec.HostUID }).WithTimeout(2 * time.Second).Should(Equal(h.UID))
		Eventually(func(g Gomega) {
			rec := record(h.Name)
			g.Expect(rec).NotTo(BeNil())
			g.Expect(rec.Spec.HostUID).To(Equal(again.UID))
		}).WithTimeout(15 * time.Second).Should(Succeed())
		Expect(time.Now()).To(BeTemporally(">=", until))
	})

	It("gives a retired record whose quarantine it cannot establish, and whose incarnation was active, a full quarantine", func() {
		h := newHost("a", "4", "8Gi")
		cleared(h)
		held := newInstance("held")
		reserve(h.Name, held)
		Expect(testenv.Bind(ctx, pool, held, h.Name)).To(Succeed())
		Expect(cellEnv.Hold(ctx, pool, testenv.Scheme(), held)).To(Succeed())
		Expect(pool.Delete(ctx, h)).To(Succeed())
		// The suite's scheduler saw the deletion; a scheduler that did not
		// (one started after it) cannot establish the old quarantine. It
		// runs here as the cell admin, outside any manager.
		Eventually(entries).WithArguments(h.Name).Should(Equal([]runtimev1alpha1.AllocationState{runtimev1alpha1.AllocationBound}))
		Expect(record(h.Name).Spec.LostQuarantineUntil).To(BeNil(), "the Host had no quarantine of its own")
		fresh := &hostscheduler.AllocationReconciler{Client: pool, APIReader: pool, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) { return suiteConfiguration(), nil }}
		start := time.Now()
		_, err := fresh.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: h.Name}})
		Expect(err).NotTo(HaveOccurred())
		lqu := record(h.Name).Spec.LostQuarantineUntil
		Expect(lqu).NotTo(BeNil())
		Expect(lqu.Time).To(BeTemporally("~", start.Add(lostHostQuarantine), 2*time.Second))

		// Released, the record goes once that quarantine is over.
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(held), held)).To(Succeed())
		held.Finalizers = nil
		Expect(pool.Update(ctx, held)).To(Succeed())
		Consistently(record).WithArguments(h.Name).WithTimeout(time.Until(lqu.Time) - time.Second).ShouldNot(BeNil())
		Eventually(record).WithArguments(h.Name).Should(BeNil())
	})

	It("never creates a record for a Host that is gone", func() {
		h := newHost("a", "4", "8Gi")
		Eventually(recordOf(h)).Should(Succeed())
		Expect(pool.Delete(ctx, h)).To(Succeed())
		Eventually(record).WithArguments(h.Name).Should(BeNil())
		Consistently(record).WithArguments(h.Name).WithTimeout(time.Second).Should(BeNil())
		Expect(apierrors.IsNotFound(pool.Get(ctx, client.ObjectKey{Name: h.Name}, &runtimev1alpha1.HostAllocation{}))).To(BeTrue())
	})

})
