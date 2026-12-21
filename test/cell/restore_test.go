// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/onsi/gomega/gexec"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The restore procedure's step 1 (cell allocation and fencing design §4.17,
// B7.4b.12 Step 5b, §7 #39 in its unit form), in a cell of its own: the
// restore marker and the barrier are cell-wide.
var _ = Describe("the restore barrier", Ordered, func() {
	var rc *testenv.Cell
	var radmin client.Client
	BeforeAll(func() {
		rc = testenv.StartCell()
		rc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		var err error
		radmin, err = client.New(rc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
	})

	newHost := func(ctx context.Context) string {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "r-" + uuidShort()},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		Expect(radmin.Create(ctx, h)).To(Succeed())
		return h.Name
	}
	// cleared gives a new Host a record cleared as a running cell has it.
	cleared := func(ctx context.Context) string {
		GinkgoHelper()
		// A cell whose last restore completed: its marker removed.
		Eventually(func() error {
			cfg := &runtimev1alpha1.CellConfiguration{}
			if err := radmin.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
				return err
			}
			if cfg.Spec.Restore == nil {
				return nil
			}
			cfg.Spec.Restore = nil
			return radmin.Update(ctx, cfg)
		}).WithContext(ctx).Should(Succeed())
		h := newHost(ctx)
		Expect(testenv.ReadyHost(ctx, radmin, h)).To(Succeed())
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		Expect(rec.Spec.Quarantine).To(BeNil())
		Expect(rec.Spec.RestorePending).To(BeFalse())
		return h
	}
	phase := func(ctx context.Context) runtimev1alpha1.CellRestorePhase {
		cfg := &runtimev1alpha1.CellConfiguration{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
		if cfg.Spec.Restore == nil {
			return ""
		}
		return cfg.Spec.Restore.Phase
	}
	// barred is the names of the records behind the barrier: restorePending
	// and quarantined.
	barred := func(ctx context.Context) map[string]bool {
		recs := &runtimev1alpha1.HostAllocationList{}
		Expect(radmin.List(ctx, recs)).To(Succeed())
		out := map[string]bool{}
		for _, r := range recs.Items {
			if r.Spec.RestorePending && r.Spec.Quarantine != nil {
				out[r.Name] = true
			}
		}
		return out
	}
	establish := func(ctx context.Context, after func(hostscheduler.RestoreStep) error) error {
		return hostscheduler.EstablishRestore(ctx, radmin, hostscheduler.RestoreOptions{Reason: "restored from the 03:00 snapshot", After: after})
	}

	It("sets restorePending and a quarantine on every record, creates the missing ones, then is Established", func(ctx SpecContext) {
		a, b := cleared(ctx), newHost(ctx)
		Expect(establish(ctx, nil)).To(Succeed())
		Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablished))
		Expect(barred(ctx)).To(HaveKey(a), "a cleared record")
		Expect(barred(ctx)).To(HaveKey(b), "a Host without a record")
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: a}, rec)).To(Succeed())
		Expect(rec.Spec.Quarantine.Reason).To(Equal(runtimev1alpha1.QuarantineInventoryPending))
	})

	It("converges when interrupted after any step and run again, and never lowers a barrier", func(ctx SpecContext) {
		for _, step := range []hostscheduler.RestoreStep{hostscheduler.RestoreMarked, hostscheduler.RestoreBarrier,
			hostscheduler.RestoreRecordCreated, hostscheduler.RestoreCovered} {
			By(fmt.Sprintf("interrupting after %q", step))
			a, b := cleared(ctx), newHost(ctx)
			before := barred(ctx)
			interrupted := errors.New("interrupted")
			err := establish(ctx, func(s hostscheduler.RestoreStep) error {
				if s == step {
					return interrupted
				}
				return nil
			})
			Expect(err).To(MatchError(interrupted))
			Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablishing), "never Established after an interrupted run")
			for name := range before {
				Expect(barred(ctx)).To(HaveKey(name), "a barrier set before is never lowered")
			}
			Expect(establish(ctx, nil)).To(Succeed())
			Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablished))
			Expect(barred(ctx)).To(And(HaveKey(a), HaveKey(b)))
		}
	})

	It("refuses a record created without restorePending while the cell restores, and never lets the scheduler change it", func(ctx SpecContext) {
		Expect(phase(ctx)).NotTo(BeEmpty(), "the marker of the specs before")
		scheduler, err := client.New(rc.Fenced(ctx, rc.SchedulerConfig(), policy.GroupCellScheduler), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		h := newHost(ctx)
		host := &runtimev1alpha1.Host{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		rec := &runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: h}, Spec: runtimev1alpha1.HostAllocationSpec{
			HostUID: host.UID, Capacity: testenv.Capacity(host), ForeignUsage: testenv.ForeignUsage(host),
			Quarantine: &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending, Message: "new",
				Since: metav1.Now(), InventoryNonce: "n-" + uuidShort()}}}
		err = scheduler.Create(ctx, rec.DeepCopy())
		Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "created without the barrier: %v", err)
		rec.Spec.RestorePending = true
		Expect(scheduler.Create(ctx, rec)).To(Succeed(), "created behind the barrier")

		By("the scheduler adding a quarantine reason keeps the barrier; lowering it is refused")
		Expect(scheduler.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		// Reasons are independent: InventoryPending stays until its own
		// evidence removes it.
		rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineMissingReservation,
			Reasons: []runtimev1alpha1.QuarantineReason{runtimev1alpha1.QuarantineMissingReservation, runtimev1alpha1.QuarantineInventoryPending},
			Message: "found", Since: metav1.Now(), InventoryNonce: "n-" + uuidShort()}
		lowered := rec.DeepCopy()
		lowered.Spec.RestorePending = false
		err = scheduler.Update(ctx, lowered)
		Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "the scheduler lowering restorePending: %v", err)
		Expect(scheduler.Update(ctx, rec)).To(Succeed(), "a reason change that leaves the barrier")
		Expect(scheduler.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		Expect(rec.Spec.RestorePending).To(BeTrue())

		By("the scheduler's clear of the quarantine is refused while restorePending: only the admin's restore clear ends it")
		clear := rec.DeepCopy()
		clear.Spec.Quarantine = nil
		err = scheduler.Update(ctx, clear)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the scheduler clearing a restorePending record's quarantine: %v", err)
		Expect(err.Error()).To(ContainSubstring("restore clear"))
	})
})

// §7 #29 (and #39's end-to-end parts): the cell's etcd is restored to a
// snapshot taken before instance z ran on host H, and the restore
// procedure runs: step 1 by hack/cell-restore-quarantine.sh with only the
// cell-apiserver up, step 2 the processes again, steps 3 to 5 as the
// operator does them. In a cell of its own.
var _ = Describe("an etcd restore", Ordered, func() {
	const host = "rs-h"
	var (
		cc *testenv.Cell
		c  client.Client
		rt *fake.MachineRuntime
	)
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background()) // no broker: the cell holds execution authority
		var err error
		c, err = client.New(cc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		rt = fake.NewMachineRuntime()
	})
	dir := ""
	runScheduler := func() *testenv.Process {
		sc := cc.SchedulerConfig()
		sc.QPS, sc.Burst = 100, 200
		s := testenv.RunCellScheduler(cc, testenv.CellScheme(), testenv.CellProcessOptions{Config: sc})
		DeferCleanup(s.Stop)
		return s
	}
	runComputelet := func() *testenv.Computelet {
		ip := net.ParseIP("10.253.0.1")
		p := testenv.RunComputelet(computelet.Options{
			HostName:  host,
			Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")},
			Config:    cc.HostConfig(host, ip), StorageAddresses: []string{ip.String()},
			MachineRuntime: fake.Serve(GinkgoT(), rt.Register), JournalDir: dir,
			ResyncInterval: time.Second, LeaseDuration: 8 * time.Second,
		}, nil)
		DeferCleanup(p.Stop)
		return p
	}
	newInstance := func(ctx context.Context, name string, power runtimev1alpha1.Power) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "rs", Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelCell: "cell-a", runtimev1alpha1.LabelMachineUID: "m-" + name, runtimev1alpha1.LabelCentralUID: "c-" + name}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: power,
				Class: runtimev1alpha1.InstanceClass{Name: "one", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
			},
		}
		Expect(c.Create(ctx, inst)).To(Succeed())
		return inst
	}
	get := func(ctx context.Context, g Gomega, inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
		cur := &runtimev1alpha1.MachineInstance{}
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(inst), cur)).To(Succeed())
		return cur
	}
	record := func(ctx context.Context, g Gomega) *runtimev1alpha1.HostAllocation {
		rec := &runtimev1alpha1.HostAllocation{}
		g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, rec)).To(Succeed())
		return rec
	}

	It("admits no placement or gated activation from a restored record that claims consistency, until repair and the admin's restore clear (§7 #29, #39)", func(ctx SpecContext) {
		dir = testenv.NewJournalDir()
		sched, comp := runScheduler(), runComputelet()
		By("y is placed on H and stays stopped; H's record is Consistent")
		y := newInstance(ctx, "y29", runtimev1alpha1.PowerOff)
		Eventually(func(g Gomega) {
			g.Expect(get(ctx, g, y).Spec.HostRef).NotTo(BeNil())
			g.Expect(comp.Called("CreateMachine c-y29")).To(BeTrue())
			g.Expect(record(ctx, g).Spec.Quarantine).To(BeNil())
		}).WithTimeout(time.Minute).Should(Succeed())
		snap := cc.SnapshotEtcd(ctx)

		By("after the snapshot, z is placed on H and runs")
		z := newInstance(ctx, "z29", runtimev1alpha1.PowerOn)
		Eventually(func(g Gomega) {
			g.Expect(get(ctx, g, z).Spec.HostRef).NotTo(BeNil())
			resp, err := rt.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: "c-z29"})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resp.GetMachine().GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
		}).WithTimeout(time.Minute).Should(Succeed())
		comp.Stop()
		sched.Stop()

		By("the etcd is restored: H's record claims Consistent, without z")
		cc.RestoreEtcd(ctx, snap)
		Expect(record(ctx, Default).Spec.Quarantine).To(BeNil())
		Expect(c.Get(ctx, client.ObjectKeyFromObject(z), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))

		By("step 1: hack/cell-restore-quarantine.sh, with only the cell-apiserver up")
		binary, err := gexec.Build("github.com/ectobase/ectobase/cmd/ectobase-cell-scheduler")
		Expect(err).NotTo(HaveOccurred())
		script := exec.Command("bash", filepath.Join("..", "..", "hack", "cell-restore-quarantine.sh"), "restored from the snapshot")
		script.Env = append(script.Environ(), "KUBECONFIG="+testenv.WriteKubeconfig(cc.AdminConfig()), "CELL_SCHEDULER="+binary)
		session, err := gexec.Start(script, GinkgoWriter, GinkgoWriter)
		Expect(err).NotTo(HaveOccurred())
		Eventually(session).WithTimeout(time.Minute).Should(gexec.Exit(0))
		cfg := &runtimev1alpha1.CellConfiguration{}
		Expect(c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
		Expect(cfg.Spec.Restore).NotTo(BeNil())
		Expect(cfg.Spec.Restore.Phase).To(Equal(runtimev1alpha1.CellRestoreEstablished))
		rec := record(ctx, Default)
		Expect(rec.Spec.RestorePending).To(BeTrue())
		Expect(rec.Spec.Quarantine).NotTo(BeNil())

		By("step 2: the processes run again; w waits, and y is asked to run: nothing is placed or activated on H")
		runScheduler()
		comp = runComputelet()
		w := newInstance(ctx, "w29", runtimev1alpha1.PowerOn)
		Eventually(func(g Gomega) {
			cur := get(ctx, g, y)
			cur.Spec.Power = runtimev1alpha1.PowerOn
			g.Expect(c.Update(ctx, cur)).To(Succeed())
		}).Should(Succeed())
		By("step 3: H's inventory finds z's machine, which etcd lost: ForeignMachines")
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory).NotTo(BeNil())
			g.Expect(h.Status.Inventory.ForeignMachines).To(ContainElement(HaveField("ID", "c-z29")))
			rec := record(ctx, g)
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			g.Expect(rec.Spec.Quarantine.All()).To(ContainElement(runtimev1alpha1.QuarantineForeignMachines))
			g.Expect(rec.Spec.RestorePending).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
		quiet := func() {
			GinkgoHelper()
			Consistently(func(g Gomega) {
				g.Expect(get(ctx, g, w).Spec.HostRef).To(BeNil(), "no placement on H")
				g.Expect(comp.Calls()).NotTo(ContainElement("UpdatePower c-y29"), "no gated activation of y")
				g.Expect(comp.Calls()).NotTo(ContainElement(HaveSuffix(" c-z29")), "z's machine is preserved")
			}).WithTimeout(3 * time.Second).Should(Succeed())
		}
		quiet()

		By("step 4: the operator removes z's machine; ForeignMachines leaves, and the quarantine and the barrier stand (#39)")
		_, err = rt.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: &machinev1alpha1.MachineRef{Id: "c-z29", MachineId: "m-z29", Epoch: 1}})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			g.Expect(h.Status.Inventory.ForeignMachines).To(BeEmpty())
			rec := record(ctx, g)
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil())
			g.Expect(h.Status.Inventory.AllocationNonce).To(Equal(rec.Spec.Quarantine.InventoryNonce), "the evidence holds")
		}).WithTimeout(time.Minute).Should(Succeed())
		// The scheduler runs, and keeps a restorePending record's quarantine
		// standing: only the admin's restore clear ends it.
		Consistently(func(g Gomega) {
			rec := record(ctx, g)
			g.Expect(rec.Spec.Quarantine).NotTo(BeNil(), "the scheduler never clears a restorePending record's quarantine")
			g.Expect(rec.Spec.RestorePending).To(BeTrue(), "only the admin's restore clear lowers it")
		}).WithTimeout(5 * time.Second).Should(Succeed())
		quiet()

		By("step 5, with the scheduler running: the admin lowers the barrier and clears the quarantine in one write")
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: host}, h)).To(Succeed())
			rec := record(ctx, g)
			rec.Spec.RestorePending, rec.Spec.Quarantine = false, nil
			rec.Spec.Capacity, rec.Spec.ForeignUsage = testenv.Capacity(h), testenv.ForeignUsage(h)
			g.Expect(c.Update(ctx, rec)).To(Succeed())
		}).WithTimeout(time.Minute).Should(Succeed())
		Eventually(func(g Gomega) {
			cfg := &runtimev1alpha1.CellConfiguration{}
			g.Expect(c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
			cfg.Spec.Restore = nil
			g.Expect(c.Update(ctx, cfg)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(get(ctx, g, w).Spec.HostRef).NotTo(BeNil())
			g.Expect(comp.Called("UpdatePower c-y29")).To(BeTrue())
		}).WithTimeout(time.Minute).Should(Succeed())
	})
})
