// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Durable cancellation of migration attempts, end to end ([af] §4.22.1, §7
// specs 42 to 44): central rolls an attempt back only on positive evidence,
// the source's computelet answers a withdrawn attempt from CancelMigration,
// and the host keeps the attempt's tombstone, so a Migrate of it that
// arrives late never transfers the Machine after the rollback.
var _ = Describe("migration attempts and durable cancellation", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "cancellation-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// sourceMigration is the migration the source host reports for m's
	// machine at epoch, nil if none.
	sourceMigration := func(g Gomega, h *fakeHost, m *computev1alpha1.Machine, epoch int64) *machinev1alpha1.Machine {
		resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
		g.Expect(err).NotTo(HaveOccurred())
		for _, machine := range resp.GetMachines() {
			if machine.GetRef().GetMachineId() == string(m.UID) && machine.GetRef().GetEpoch() == epoch {
				return machine
			}
		}
		g.Expect(false).To(BeTrue(), "host %s has no machine of %s at epoch %d", h.name, m.Name, epoch)
		return nil
	}
	// handedOff waits for m's attempt to be handed off, and returns it.
	handedOff := func(m *computev1alpha1.Machine) *computev1alpha1.MachineMigrationStatus {
		var st *computev1alpha1.MachineMigrationStatus
		Eventually(func(g Gomega) {
			_, st = migrationCondition(g, m)
			g.Expect(st).NotTo(BeNil())
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseMigrating))
			g.Expect(st.HandedOff).NotTo(BeEmpty())
			g.Expect(st.AttemptID).NotTo(BeEmpty())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		return st.DeepCopy()
	}
	// rolledBack waits for m's attempt to end RolledBack, cancelled, with
	// nothing left of its target epoch.
	rolledBack := func(m *computev1alpha1.Machine, target *fakeHost) {
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring("cancelled"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			instances := &runtimev1alpha1.MachineInstanceList{}
			g.Expect(central.List(ctx, instances, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(instances.Items).To(HaveLen(1))
			g.Expect(machineOn(g, target, m)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
	}

	It("never transfers a rolled-back attempt whose Migrate arrives late, across a provider restart, while a later attempt runs (MCMigrationRB, specs 43 and 44)", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "late", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		violation := migrationHolds(vol, m, goldenHosts)

		By("attempt A handed off, its Migrate delayed on the way to the host: the computelet's call times out")
		release := source.rt.HoldMigrate()
		DeferCleanup(release)
		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		a := handedOff(m)
		Eventually(source.rt.HeldMigrates).Should(BeNumerically(">=", 1))

		By("cancelling attempt A: the rollback withdraws it, and the source answers from CancelMigration, which tombstones it")
		annotateMigrate(m, 0, nil)
		rolledBack(m, target)
		Eventually(func(g Gomega) {
			g.Expect(sourceMigration(g, source, m, 1).GetMigration()).To(BeNil(), "attempt A never started")
		}).Should(Succeed())

		By("the provider restarting, then the delayed Migrate of A arriving: refused, the source runs on")
		source.rt.Restart()
		release()
		Eventually(source.rt.HeldMigrates).Should(BeZero())
		srcRef := sourceMigration(Default, source, m, 1).GetRef()
		_, err := source.machines.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: srcRef, TargetEndpoint: a.HandedOff, AttemptId: a.AttemptID})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonCancelled), "a delayed Migrate of A: %v", err)
		Consistently(func(g Gomega) {
			machine := sourceMigration(g, source, m, 1)
			g.Expect(machine.GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
			g.Expect(machine.GetMigration()).To(BeNil())
		}).WithTimeout(3 * retryDelay / 2).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(source.name))

		By("attempt B, a fresh id, starts; a delayed Migrate of A is refused and leaves B running")
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, (func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome)(nil))
		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		b := handedOff(m)
		Expect(b.AttemptID).NotTo(Equal(a.AttemptID))
		Eventually(func(g Gomega) {
			mig := sourceMigration(g, source, m, 1).GetMigration()
			g.Expect(mig.GetAttemptId()).To(Equal(b.AttemptID))
			g.Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		_, err = source.machines.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: srcRef, TargetEndpoint: a.HandedOff, AttemptId: a.AttemptID})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonCancelled), "a delayed Migrate of A while B runs: %v", err)
		mig := sourceMigration(Default, source, m, 1).GetMigration()
		Expect(mig.GetAttemptId()).To(Equal(b.AttemptID))
		Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING))

		By("cancelling B, which the source stops and answers durably")
		annotateMigrate(m, 0, nil)
		rolledBack(m, target)
		m = waitRunning(m, 1)
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("answers a withdrawn running attempt whose CancelMigration answer was lost: the repeat returns the established outcome (spec 42)", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "lost", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		violation := migrationHolds(vol, m, goldenHosts)
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, (func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome)(nil))

		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		st := handedOff(m)
		Eventually(func(g Gomega) {
			mig := sourceMigration(g, source, m, 1).GetMigration()
			g.Expect(mig.GetAttemptId()).To(Equal(st.AttemptID))
			g.Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING))
		}).WithTimeout(migrationTimeout).Should(Succeed())

		By("losing the answer of the first CancelMigration")
		source.rt.DropAnswers("CancelMigration", 1)
		annotateMigrate(m, 0, nil)
		rolledBack(m, target)
		Expect(source.rt.AnswersToDrop("CancelMigration")).To(BeZero(), "the first CancelMigration's answer was lost")
		mig := sourceMigration(Default, source, m, 1).GetMigration()
		Expect(mig.GetAttemptId()).To(Equal(st.AttemptID))
		Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED), fmt.Sprintf("%v", mig))
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(source.name))

		releaseMachine(m, 1, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})
})
