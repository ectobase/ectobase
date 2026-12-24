// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// noHook is the fake's default migration hook: every migration succeeds.
var noHook func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome

// A live migration rolled back after its hand-off (migration spec §3.8): the
// target is kept until the source reports its outcome, a Succeeded transfer
// rolls the attempt forward, a lost target is released without its cell, and
// a recovery of the source ends a rollback that waits for it.
var _ = Describe("migration rollback after the hand-off", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	goldenHosts := func() []*fakeHost { return hosts }
	live := map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"}

	// waitReason waits until m's Migration condition has reason and a
	// message containing message.
	waitReason := func(m *computev1alpha1.Machine, reason, message string) {
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(reason))
			g.Expect(c.Message).To(ContainSubstring(message))
		}).WithTimeout(migrationTimeout).Should(Succeed())
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "rollback-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("ends a migration whose cancel raced its transfer's success Running at the target epoch, with one running copy", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "race", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		violation := migrationHolds(vol, m, goldenHosts)

		By("cancelling the migration as its transfer succeeds, as the reviewer did")
		cancelled := m.DeepCopy()
		// targetUID carries the target instance's UID from before the
		// cancel: the target the rollback keeps is the one promoted, never
		// re-created.
		targetUID := make(chan types.UID, 1)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome {
			go func() {
				defer GinkgoRecover()
				e2 := &runtimev1alpha1.MachineInstance{}
				Expect(central.Get(ctx, key("race.e2"), e2)).To(Succeed())
				targetUID <- e2.UID
				annotateMigrate(cancelled, 0, nil)
			}()
			return fake.MigrationSucceeds
		})
		DeferCleanup(source.rt.SetMigrationHook, noHook)

		annotateMigrate(m, 1, live)
		m = waitMigrated(m, 2)
		expectNothingFenced(m, vol, 2)
		Expect(m.Status.Host).To(Equal(target.name))
		Eventually(func(g Gomega) {
			running, err := runningCopies(m, hosts)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(running).To(HaveLen(1))
			g.Expect(running[0]).To(HavePrefix(target.name+"/"), "the target runs the Machine")
		}).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).Should(Succeed(), "the source is released")
		Consistently(func(g Gomega) {
			running, err := runningCopies(m, hosts)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(running).To(HaveLen(1))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		var uid types.UID
		Expect(targetUID).To(Receive(&uid))
		Eventually(func(g Gomega) {
			e2 := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("race.e2"), e2)).To(Succeed())
			g.Expect(e2.UID).To(Equal(uid), "the target is kept, never re-created")
			g.Expect(meta.IsStatusConditionTrue(e2.Status.Conditions, runtimev1alpha1.ConditionPromoted)).To(BeTrue(), "the target is promoted")
		}).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("rolls back a live migration whose target's host is lost, releasing the target without it, and runs on at its epoch", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "lost", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		first := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("lost.e1.data"), first)).To(Succeed())
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, noHook)
		violation := migrationHolds(vol, m, goldenHosts)

		annotateMigrate(m, 1, live)
		waitReason(m, computev1alpha1.ReasonMigrating, "")

		By("stopping the target host's computelet: the host goes Lost")
		target.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				target.returnToService()
			}
		})
		// The rollback can end within one poll: the source cancels at once,
		// and the grants go without the target's cell. Its RolledBack stands
		// for the retry delay, after which the annotation would start an
		// attempt anew.
		lostCause := "the target's host " + target.name + " is lost"
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Reason).To(BeElementOf(computev1alpha1.ReasonRollingBack, computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring(lostCause))
		}).WithTimeout(migrationTimeout).WithPolling(50 * time.Millisecond).Should(Succeed())
		annotateMigrate(m, 0, nil)

		By("the source cancelling its transfer, then the target's grants released without its cell")
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(1)))
		for _, obj := range []client.Object{&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}} {
			name := "lost.e2"
			switch obj.(type) {
			case *runtimev1alpha1.NetworkAttachment:
				name += ".eth0"
			case *runtimev1alpha1.VolumeAttachment:
				name += ".data"
			}
			Expect(central.Get(ctx, key(name), obj)).To(Satisfy(apierrors.IsNotFound), name)
		}
		Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(first.UID)}), "the target's holder is unpublished")
		Expect(central.Get(ctx, key("lost.e2"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound), "the target epoch is not fenced")
		Expect(central.Get(ctx, key("lost.e1"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound))
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(source.name))

		By("the target host returning, whose computelet cleans up the target")
		target.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, target, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("ends a rollback waiting for a lost source's outcome, and recovers the Machine past the burned epoch", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "rec", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, noHook)
		var (
			mu   sync.Mutex
			gone bool
		)
		// liveHosts leaves the source out once its computelet is stopped: its
		// zombie keeps running, fenced, until the computelet returns.
		liveHosts := func() []*fakeHost {
			mu.Lock()
			defer mu.Unlock()
			if gone {
				return []*fakeHost{target}
			}
			return hosts
		}
		violation := migrationHoldsAmid(vol, m, goldenHosts, liveHosts)

		annotateMigrate(m, 1, live)
		waitReason(m, computev1alpha1.ReasonMigrating, "")
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("rec.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.Migration).NotTo(BeNil())
			g.Expect(inst.Status.Migration.Phase).To(Equal(runtimev1alpha1.InstanceMigrationRunning))
		}).Should(Succeed(), "central sees the source's transfer running")

		By("stopping the source host's computelet, then cancelling: the rollback waits for an outcome the source cannot report")
		mu.Lock()
		gone = true
		mu.Unlock()
		source.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				source.returnToService()
			}
		})
		annotateMigrate(m, 0, nil)
		waitReason(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the source's host going Lost: its recovery ends the rollback, then fences epoch 1 and advances past the burned epoch 2")
		waitReason(m, computev1alpha1.ReasonRolledBack, "cancelled")
		m = waitRunning(m, 3)
		Expect(m.Status.Host).To(Equal(target.name))
		expectFenced(ns.Name, "rec.e1", runtimev1alpha1.FenceReasonHostLost, source.storageAddresses, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		Expect(m.Status.Migration.LastAttemptEpoch).To(Equal(int64(2)))
		Eventually(central.Get).WithArguments(ctx, key("rec.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))

		By("the source host returning, whose computelet cleans up its zombie")
		source.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 3, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("fences the target's holders with the source epoch when the operator's recover ends a rollback waiting for the source", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "burn", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		fencedRoute := fencedRouteMonitor(m, 1, 1, 2)
		DeferCleanup(func() { _ = fencedRoute() })
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, noHook)
		var (
			mu   sync.Mutex
			gone bool
		)
		liveHosts := func() []*fakeHost {
			mu.Lock()
			defer mu.Unlock()
			if gone {
				return []*fakeHost{target}
			}
			return hosts
		}
		violation := migrationHoldsAmid(vol, m, goldenHosts, liveHosts)

		annotateMigrate(m, 1, live)
		waitReason(m, computev1alpha1.ReasonMigrating, "")
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("burn.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.Migration).NotTo(BeNil())
			g.Expect(inst.Status.Migration.Phase).To(Equal(runtimev1alpha1.InstanceMigrationRunning))
		}).Should(Succeed(), "central sees the source's transfer running")
		targetGrant := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("burn.e2.data"), targetGrant)).To(Succeed())

		By("stopping the source host's computelet, then cancelling: the rollback waits for an outcome the source cannot report")
		mu.Lock()
		gone = true
		mu.Unlock()
		source.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				source.returnToService()
			}
		})
		annotateMigrate(m, 0, nil)
		waitReason(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the operator's recover: the Fence of epoch 1 covers the kept target too")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			if got.Annotations == nil {
				got.Annotations = map[string]string{}
			}
			got.Annotations[computev1alpha1.AnnotationRecover] = "1"
			g.Expect(central.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(central.Get(ctx, key("burn.e1"), f)).To(Succeed())
			// The source host may turn Lost before the annotation lands; either
			// recovery fences the kept target.
			g.Expect(f.Spec.Reason).To(BeElementOf(runtimev1alpha1.FenceReasonManual, runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.Network).NotTo(BeNil())
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(2)), "the target's interfaces are fenced up to its epoch")
			g.Expect(f.Spec.Volumes).To(ConsistOf(runtimev1alpha1.FenceVolume{
				VolumeUID: vol.UID, UpToEpoch: targetGrant.Spec.Epoch, Pool: storage.Pool,
			}), "the volume is fenced up to the target's volume epoch")
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Eventually(storage.Backend.Usable).WithArguments(string(targetGrant.UID)).Should(BeFalse(), "the target's holder is cut off")

		m = waitRunning(m, 3)
		Expect(m.Status.Migration.LastAttemptEpoch).To(Equal(int64(2)), "the advance went past both epochs")
		expectRoute(m, 3)
		Expect(fencedRoute()).To(Succeed(), "neither the source's nor the burned target's route stays preferred")

		By("the source host returning, whose computelet cleans up its zombie")
		source.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 3, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})
})
