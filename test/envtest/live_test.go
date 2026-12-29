// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// migrationTimeout bounds a move, on a busy machine.
const migrationTimeout = 120 * time.Second

// The live migrations inside a cell, off a drained host, with the real computelets and
// providers on both sides. That one moves the guest without stopping it, that a failed one
// is tried again, and that a lost host on either side ends it, is shown by test/cell and
// the scenarios cell-live and source-lost. Here are the calls that come late or are lost
// on the way to a host, and what ends in the middle.
var _ = Describe("a live migration inside the cell", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "live-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// running is the Machine name at its first run, and its volume, source and target.
	running := func(name string) (m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, source, target *fakeHost) {
		GinkgoHelper()
		vol = teststorage.NewVolume(ctx, central, ns.Name, "data")
		m = waitRunning(machineWith(ns.Name, name, "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		source = hostNamed(hosts, m.Status.Host)
		return m, vol, source, otherHost(source)
	}
	drain := func(h *fakeHost) {
		GinkgoHelper()
		setDrain(h, true)
		DeferCleanup(undrain, h)
	}
	neverFinishes := func(source *fakeHost) {
		source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
		DeferCleanup(source.rt.SetMigrationHook, (func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome)(nil))
	}
	// handedOff waits until the cell told the source to send the guest of m, and returns
	// the attempt on record.
	handedOff := func(m *computev1alpha1.Machine) *runtimev1alpha1.ExecutionMigrationStatus {
		GinkgoHelper()
		var a *runtimev1alpha1.ExecutionMigrationStatus
		Eventually(func(g Gomega) {
			a = recordOf(g, m).Migration
			g.Expect(a).NotTo(BeNil())
			g.Expect(a.RollingBack).To(BeEmpty())
			g.Expect(a.HandedOff).NotTo(BeEmpty())
			g.Expect(a.AttemptID).NotTo(BeEmpty())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		return a
	}
	// rolledBack waits until the attempt of m to run n is over in vain: nothing is left of
	// it, its epoch counts as used, and run 1 goes on.
	rolledBack := func(m *computev1alpha1.Machine, target *fakeHost, n int64) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(1)))
			g.Expect(e.Migration).To(BeNil())
			g.Expect(e.LastEpoch).To(Equal(runEpoch(n)))
			g.Expect(golden.Get(ctx, runKey(m, n), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
			g.Expect(machineOn(g, target, m)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
	}
	// sends waits until source says that it sends run 1 of m by the attempt.
	sends := func(source *fakeHost, m *computev1alpha1.Machine, attempt string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			mig := machineAt(g, source, m, 1).GetMigration()
			g.Expect(mig.GetAttemptId()).To(Equal(attempt))
			g.Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING))
		}).WithTimeout(migrationTimeout).Should(Succeed())
	}

	// The host keeps the tombstone of a withdrawn attempt ([af] §4.22.1, §7 specs 42 to 44).
	It("never transfers a rolled-back attempt whose Migrate arrives late, across a provider restart, while a later attempt runs (MCMigrationRB, specs 43 and 44)", func() {
		m, vol, source, target := running("late")
		violation := watchHolds(vol, m, goldenHosts, goldenHosts)

		By("attempt A handed off, its Migrate delayed on the way to the host: the computelet's call times out")
		release := source.rt.HoldMigrate()
		DeferCleanup(release)
		drain(source)
		a := handedOff(m)
		Eventually(source.rt.HeldMigrates).Should(BeNumerically(">=", 1))

		By("taking the drain back: the rollback withdraws attempt A, and the source answers from CancelMigration, which tombstones it")
		setDrain(source, false)
		rolledBack(m, target, 2)
		Eventually(func(g Gomega) {
			g.Expect(machineAt(g, source, m, 1).GetMigration()).To(BeNil(), "attempt A never started")
		}).Should(Succeed())

		By("the provider restarting, then the delayed Migrate of A arriving: refused, the source runs on")
		source.rt.Restart()
		release()
		Eventually(source.rt.HeldMigrates).Should(BeZero())
		srcRef := machineAt(Default, source, m, 1).GetRef()
		_, err := source.machines.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: srcRef, TargetEndpoint: a.HandedOff, AttemptId: a.AttemptID})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonCancelled), "a delayed Migrate of A: %v", err)
		Consistently(func(g Gomega) {
			machine := machineAt(g, source, m, 1)
			g.Expect(machine.GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
			g.Expect(machine.GetMigration()).To(BeNil())
		}).WithTimeout(5 * time.Second).Should(Succeed())
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(source.name))

		By("attempt B, a fresh id at a fresh epoch, starts; a delayed Migrate of A is refused and leaves B running")
		neverFinishes(source)
		setDrain(source, true)
		b := handedOff(m)
		Expect(b.AttemptID).NotTo(Equal(a.AttemptID))
		sends(source, m, b.AttemptID)
		_, err = source.machines.Migrate(ctx, &machinev1alpha1.MigrateRequest{Ref: srcRef, TargetEndpoint: a.HandedOff, AttemptId: a.AttemptID})
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonCancelled), "a delayed Migrate of A while B runs: %v", err)
		mig := machineAt(Default, source, m, 1).GetMigration()
		Expect(mig.GetAttemptId()).To(Equal(b.AttemptID))
		Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING))

		By("withdrawing B, which the source stops and answers durably")
		setDrain(source, false)
		rolledBack(m, target, 3)
		waitRunning(m, 1)
		expectNothingFenced(m, vol, 3)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("answers a withdrawn running attempt whose CancelMigration answer was lost: the repeat returns the established outcome (spec 42)", func() {
		m, vol, source, target := running("lost")
		violation := watchHolds(vol, m, goldenHosts, goldenHosts)
		neverFinishes(source)
		drain(source)
		a := handedOff(m)
		sends(source, m, a.AttemptID)

		By("losing the answer of the first CancelMigration")
		source.rt.DropAnswers("CancelMigration", 1)
		setDrain(source, false)
		rolledBack(m, target, 2)
		Expect(source.rt.AnswersToDrop("CancelMigration")).To(BeZero(), "the first CancelMigration's answer was lost")
		mig := machineAt(Default, source, m, 1).GetMigration()
		Expect(mig.GetAttemptId()).To(Equal(a.AttemptID))
		Expect(mig.GetPhase()).To(Equal(machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED), fmt.Sprintf("%v", mig))
		Expect(waitRunning(m, 1).Status.Host).To(Equal(source.name))
		Expect(violation()).NotTo(HaveOccurred())
	})

	// A target whose VMM dies after the transfer is never recorded promoted: its computelet
	// asks for its recovery (RecoveryRequested=True/Terminated, ExecutionStateLost), and the
	// cell recovers the Machine as one that terminated: its host lets go of the lost epoch,
	// and nothing is fenced.
	It("never promotes a target whose execution state is lost: the Machine is recovered past the lost epoch, which is released", func() {
		m, vol, source, target := running("gone")
		By("the target's VMM dying after the transfer, before its Promote")
		target.rt.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return fake.PromoteLostBefore })
		DeferCleanup(target.rt.SetPromoteHook, (func(*machinev1alpha1.MachineRef) fake.PromoteFault)(nil))
		seen := watchLostTarget(runKey(m, 2))
		drain(source)

		By("the cell recovering the Machine at its next epoch, the lost one released")
		m = waitRunning(m, 3)
		expectRunReleased(m, 2)
		expectNothingFenced(m, vol, 3)
		requested, promoted := seen()
		Expect(promoted).To(BeFalse(), "the lost target was never promoted")
		Expect(requested).To(BeTrue(), "its computelet asked for its recovery: True/Terminated, %s", computelet.ExecutionStateLostMessage)
	})

	// B7.4b.13 Step 3d ([af] §4.22.2, before the commit): the target's VMM dies after its
	// paused receive, while the cell has not seen the source's outcome. The target reports
	// MigrationTargetReady=False/ExecutionStateLost and is never promoted; the cell rolls
	// back but keeps the target, as the source's transfer may have won. The source's outcome
	// decides: here it Succeeded, so the lost epoch becomes the current one, which its
	// computelet asks to recover.
	It("never promotes a target that is lost between its receive and the cell's commit: the source's outcome decides", func() {
		m, vol, source, target := running("early")
		seen := watchLostTarget(runKey(m, 2))

		By("holding the source's Migrate in flight, then stopping its computelet: the cell hears nothing of the transfer")
		release := source.rt.HoldMigrate()
		DeferCleanup(release)
		drain(source)
		Eventually(source.rt.HeldMigrates).WithTimeout(migrationTimeout).Should(BeNumerically(">=", 1))
		source.stop()
		start := sync.OnceFunc(source.start)
		DeferCleanup(start)

		By("the transfer completing: the target holds the guest received and paused")
		release()
		var id string
		Eventually(func(g Gomega) {
			machine := machineAt(g, target, m, 2)
			g.Expect(machine.GetReceive().GetState()).To(Equal(machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED))
			id = machine.GetRef().GetId()
		}).Should(Succeed())

		By("the target's VMM dying before the cell's commit")
		Expect(target.rt.SetTerminated(id, true)).To(BeTrue())
		Eventually(func(g Gomega) {
			c := meta.FindStatusCondition(runOf(g, m, 2).Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonExecutionStateLost))
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(1)), "nothing committed the target")
			g.Expect(e.Migration).NotTo(BeNil())
			g.Expect(e.Migration.RollingBack).To(ContainSubstring("refuses the attempt (ExecutionStateLost)"))
		}).Should(Succeed())

		By("the source back: by its outcome, Succeeded, the lost epoch becomes the current one, and is recovered")
		start()
		m = waitRunning(m, 3)
		expectRunReleased(m, 2)
		expectNothingFenced(m, vol, 3)
		requested, promoted := seen()
		Expect(promoted).To(BeFalse(), "the lost target was never promoted")
		Expect(requested).To(BeTrue(), "after the commit its computelet asked for its recovery: True/Terminated, %s", computelet.ExecutionStateLostMessage)
	})

	// The migration is committed, and its source does not let go of the volume: after the
	// handover's deadline the storage library fences it. Nobody vouches for the source's
	// last writes then, so the target may keep the guest's memory only if the source's
	// runtime told the guest of no write that the backend did not have (durable_writes).
	DescribeTable("fences a source that never lets go of the volume, whose client stays excluded, and",
		func(durable bool, n int64) {
			m, vol, source, target := running("hang")
			violation := watchHolds(vol, m, goldenHosts, goldenHosts)
			first := volumeGrant(Default, m, 1)

			By("the source's device not answering any more")
			source.volumePlugin.SetUnanswered(first.BackendAttachmentID(), true)
			DeferCleanup(source.volumePlugin.SetUnanswered, first.BackendAttachmentID(), false)
			source.rt.SetDurableWrites(durable)
			DeferCleanup(source.rt.SetDurableWrites, false)
			ended := watchHandover(runKey(m, 2))
			drain(source)

			m = waitRunning(m, n)
			Expect(storage.Backend.FencedUpTo(string(vol.UID))).To(Equal(first.Spec.Epoch), "the source, and nothing after it")
			Expect(storage.Backend.Exclusions(string(vol.UID))).To(HaveLen(1), "a request of the source is unanswered still")
			handover, promoted := ended()
			Expect(handover).To(Equal(&runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}), "fenced, and nobody vouched for its writes")
			Expect(promoted).To(Equal(durable), "the guest goes on with its memory only if every write was durable")

			warned := func(g Gomega) []string {
				events := &corev1.EventList{}
				g.Expect(central.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
				var said []string
				for _, e := range events.Items {
					if e.Reason == lifecycle.ReasonLastWritesMissing && e.InvolvedObject.Name == m.Name {
						said = append(said, e.Message)
					}
				}
				return said
			}
			if durable {
				Expect(m.Status.Host).To(Equal(target.name))
				Expect(warned(Default)).To(BeEmpty())
			} else {
				Eventually(warned).Should(ConsistOf(ContainSubstring("may be missing in: ")), "the operator learns that the memory was dropped")
				pastInCell.expectEndedBefore(m, runEpoch(2), runEpoch(3))
				// The source says nothing. If the cell comes to what it still has before the
				// provider does, it cuts that off, for this reason and no other.
				f := &runtimev1alpha1.Fence{}
				if err := fenceAt(golden, runKey(m, 2), f); !apierrors.IsNotFound(err) {
					Expect(err).NotTo(HaveOccurred())
					Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonReleaseUnsure))
				}
			}
			Expect(violation()).NotTo(HaveOccurred())
		},
		Entry("keeps the guest's memory if the source's runtime made every write durable", true, int64(2)),
		Entry("starts the Machine from its volumes at the next epoch if not", false, int64(3)),
	)

	// The cell takes an attempt back, and waits for the source, which says nothing. The
	// operator does not: the Fence of the whole range cuts off source and target alike.
	It("cuts off the source and the target when the operator recovers a Machine whose attempt is being taken back and whose source is silent", func() {
		m, vol, source, target := running("burn")
		var gone atomic.Bool
		violation := watchHolds(vol, m, goldenHosts, func() []*fakeHost {
			if gone.Load() {
				return []*fakeHost{target}
			}
			return hosts
		})
		neverFinishes(source)
		drain(source)
		sends(source, m, handedOff(m).AttemptID)
		sent, received := volumeGrant(Default, m, 1).BackendAttachmentID(), volumeGrant(Default, m, 2).BackendAttachmentID()

		By("the source's computelet stopping, and the drain being taken back")
		gone.Store(true)
		back := away(source)
		setDrain(source, false)
		Eventually(func(g Gomega) {
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(1)))
			g.Expect(e.Migration).NotTo(BeNil())
			g.Expect(e.Migration.RollingBack).NotTo(BeEmpty())
		}).Should(Succeed())
		setDrain(source, true) // the attempt stays taken back, and nothing is placed there

		By("the operator's recover")
		annotate(m, computev1alpha1.AnnotationRecover, "1")
		m = waitRecovered(m)
		Expect(m.Status.Host).To(Equal(target.name))
		expectRoute(m, recoveredEpoch)

		By("one Fence in central, up to the end of the range, that both are behind")
		f, end := &runtimev1alpha1.Fence{}, recoveredEpoch-1
		Eventually(func() error { return fenceOnce(central, assignmentKey(m), f) }).Should(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
		Expect(lifecycle.Complete(f)).To(BeTrue())
		Expect(f.Spec.Network).NotTo(BeNil())
		Expect(f.Spec.Network.Plugins).To(HaveLen(1))
		Expect(f.Spec.Network.Plugins[0].Interfaces).To(Equal([]runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: end}}))
		Expect(f.Spec.Volumes).To(ConsistOf(runtimev1alpha1.FenceVolume{VolumeUID: vol.UID, UpToEpoch: end, Pool: storage.Pool}))
		Expect(storage.Backend.Usable(sent)).To(BeFalse(), "the source is cut off")
		Expect(storage.Backend.Usable(received)).To(BeFalse(), "the target is cut off")
		Expect(usableHolders(vol, hosts)).To(Equal([]string{target.name + "/" + string(m.UID)}), "the new run alone has the volume")

		By("the source back: its computelet ends what is left there")
		back()
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).WithTimeout(recoveryTimeout).Should(Succeed())
		waitRecovered(m)
		Expect(violation()).NotTo(HaveOccurred())
	})

	// A live migration has the say about the guest, so the Machine's deletion waits for
	// nothing: the guest ends where it is. Nothing is left behind all the same.
	DescribeTable("ends with everything it has when the Machine is deleted",
		func(hold func(source, target *fakeHost), n int64) {
			m, vol, source, target := running("moving")
			held, wrote := watchHolds(vol, m, goldenHosts, goldenHosts), watchInvariant(oneWriter(vol))
			hold(source, target)
			drain(source)
			handedOff := false
			Eventually(func(g Gomega) {
				e := recordOf(g, m)
				handedOff = handedOff || e.Migration != nil && e.Migration.HandedOff != ""
				g.Expect(e.Epoch).To(Equal(runEpoch(n)))
				g.Expect(machineOn(g, target, m)).To(BeTrue())
				if n == 1 {
					g.Expect(handedOff).To(BeTrue())
					return
				}
				copies, err := runningCopies(m, []*fakeHost{target})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(copies).To(HaveLen(1), "the guest runs on the target")
			}).WithTimeout(migrationTimeout).Should(Succeed())

			Expect(central.Delete(ctx, m)).To(Succeed())
			expectGone(m)
			Expect(held()).NotTo(HaveOccurred())
			Expect(wrote()).NotTo(HaveOccurred())
			expectNothingFenced(m, vol, 2)
		},
		Entry("before the switchover", func(source, _ *fakeHost) { neverFinishes(source) }, int64(1)),
		Entry("after the switchover, before the target answered that it was promoted", func(_, target *fakeHost) {
			target.rt.DropAnswers("Promote", 1000)
			DeferCleanup(func() { target.rt.DropAnswers("Promote", -target.rt.AnswersToDrop("Promote")) })
		}, int64(2)),
	)
})

// A deleted Machine ends as an offline move does, without a next epoch: its guest stops,
// its epoch is released, its host lets go of what it had, and the Machine goes. Nothing is
// fenced, and nobody but central and the cell deletes anything.
var _ = Describe("the deletion of a Machine", func() {
	ctx := context.Background()

	It("waits for the guest to stop, and shows which cell it waits for", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "deletion-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "stopped", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		h := hostNamed(hosts, m.Status.Host)
		stop := h.rt.HoldCall("UpdatePower", string(runOf(Default, m, 1).UID))
		DeferCleanup(stop)

		Expect(central.Delete(ctx, m)).To(Succeed())
		stopping := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonReleasing))
			g.Expect(c.Message).To(ContainSubstring("waiting for cell " + goldenName))
			x := runOf(g, m, 1)
			g.Expect(x.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
			g.Expect(x.DeletionTimestamp).To(BeNil(), "nothing is taken from a guest that is to stop")
			g.Expect(machineOn(g, h, m)).To(BeTrue())
		}
		Eventually(stopping).Should(Succeed())
		Consistently(stopping).WithTimeout(3 * time.Second).Should(Succeed())

		stop()
		expectGone(m)
		expectNothingFenced(m, vol, 1)
	})
})

// expectGone waits until nothing is left of m in central, in the cells and on the golden
// hosts, which have no other Machine with a volume.
func expectGone(m *computev1alpha1.Machine) {
	GinkgoHelper()
	Eventually(central.Get).WithArguments(context.Background(), client.ObjectKeyFromObject(m), &computev1alpha1.Machine{}).
		WithTimeout(migrationTimeout).Should(Satisfy(apierrors.IsNotFound))
	releaseMachine(m, hosts)
	Eventually(func(g Gomega) {
		for _, h := range hosts {
			g.Expect(h.volumePlugin.AttachmentIDs()).To(BeEmpty(), h.name)
		}
	}).Should(Succeed())
}

// oneWriter fails while more than one host has a client that can write to vol.
func oneWriter(vol *storagev1alpha1.Volume) func() error {
	return func() error {
		var can []string
		for _, h := range hosts {
			for _, id := range h.volumePlugin.AttachmentIDs() {
				if h.stagings.volume(id) == string(vol.UID) && storage.Backend.CanWrite(h.volumePlugin.Client(id)) {
					can = append(can, h.name)
				}
			}
		}
		if len(can) > 1 {
			return fmt.Errorf("hosts %v can write to Volume %s at once", can, vol.Name)
		}
		return nil
	}
}

// poll calls look every 20ms until the spec ends.
func poll(look func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		for ctx.Err() == nil {
			look()
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})
}

// watchLive returns a func that reports whether the golden cell ever had a live
// migration of m on record.
func watchLive(m *computev1alpha1.Machine) func() bool {
	var mu sync.Mutex
	var live bool
	key := assignmentKey(m)
	poll(func() {
		a := &runtimev1alpha1.MachineInstance{}
		if err := golden.Get(context.Background(), key, a); err == nil && a.Status.Execution != nil && a.Status.Execution.Migration != nil {
			mu.Lock()
			live = true
			mu.Unlock()
		}
	})
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		return live
	}
}

// watchLostTarget returns what it saw of the golden cell's execution key: a
// RecoveryRequested=True/Terminated condition whose message begins with
// ExecutionStateLostMessage, and a Promoted=True one.
func watchLostTarget(key client.ObjectKey) func() (requested, promoted bool) {
	var mu sync.Mutex
	var asked, active bool
	poll(func() {
		x := &runtimev1alpha1.MachineInstance{}
		if err := golden.Get(context.Background(), key, x); err != nil {
			return
		}
		c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
		mu.Lock()
		defer mu.Unlock()
		asked = asked || c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonTerminated &&
			strings.HasPrefix(c.Message, computelet.ExecutionStateLostMessage)
		active = active || computelet.Promoted(x)
	})
	return func() (bool, bool) {
		mu.Lock()
		defer mu.Unlock()
		return asked, active
	}
}

// watchHandover returns how the handover of the grant data of the golden cell's execution
// key ended, and whether the execution was ever Promoted.
func watchHandover(key client.ObjectKey) func() (*runtimev1alpha1.VolumeHandover, bool) {
	var mu sync.Mutex
	var handover *runtimev1alpha1.VolumeHandover
	var promoted bool
	poll(func() {
		x, va := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
		xErr := golden.Get(context.Background(), key, x)
		vaErr := golden.Get(context.Background(), client.ObjectKey{Namespace: key.Namespace, Name: key.Name + ".data"}, va)
		mu.Lock()
		defer mu.Unlock()
		if vaErr == nil && va.Status.Handover != nil {
			handover = va.Status.Handover
		}
		promoted = promoted || xErr == nil && computelet.Promoted(x)
	})
	return func() (*runtimev1alpha1.VolumeHandover, bool) {
		mu.Lock()
		defer mu.Unlock()
		return handover, promoted
	}
}

// cellView is what the monitor of a volume's holders reads of a Machine in the golden cell
// around a poll of the hosts.
type cellView struct {
	// epoch is that of the current run.
	epoch int64
	// runs: that run reports Running, and is neither to stop nor over. One that was
	// released or cut off holds nothing usable by design.
	runs bool
	// arrives: a live migration's target has a grant of the volume data that its provider
	// did not promote. Until then the backend has both the source and the target.
	arrives bool
}

func viewInCell(m *computev1alpha1.Machine) (cellView, error) {
	ctx, a := context.Background(), &runtimev1alpha1.MachineInstance{}
	if err := golden.Get(ctx, assignmentKey(m), a); err != nil {
		return cellView{}, err
	}
	e := a.Status.Execution
	if e == nil {
		return cellView{}, errors.New("there was no run yet")
	}
	xs, vas := &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.VolumeAttachmentList{}
	if err := errors.Join(golden.List(ctx, xs, client.InNamespace(m.Namespace)), golden.List(ctx, vas, client.InNamespace(m.Namespace))); err != nil {
		return cellView{}, err
	}
	v := cellView{epoch: e.Epoch}
	for i := range xs.Items {
		x := &xs.Items[i]
		if x.Spec.MachineRef.Name != m.Name || x.Spec.AssignmentRef == nil {
			continue
		}
		if x.Spec.Epoch == e.Epoch {
			v.runs = a.DeletionTimestamp.IsZero() && a.Spec.Power != runtimev1alpha1.PowerOff && x.DeletionTimestamp.IsZero() && x.Spec.Power != runtimev1alpha1.PowerOff &&
				e.Release == nil && e.FenceReason == "" && x.Status.State == runtimev1alpha1.InstanceStateRunning &&
				(a.Status.Delegation == nil || a.Status.Delegation.Phase == runtimev1alpha1.DelegationPhaseActive)
		}
		received := x.Spec.Role == runtimev1alpha1.RoleMigrationTarget || x.Spec.Migration != nil && x.Spec.Migration.ReceiveAttemptID != ""
		v.arrives = v.arrives || received && slices.ContainsFunc(vas.Items, func(va runtimev1alpha1.VolumeAttachment) bool {
			return va.Name == x.Name+".data" && va.Status.PromotedEpoch < va.Spec.Epoch
		})
	}
	return v, nil
}

// holdViolation checks the usable holders ("<host>/<machine id>", see usableHolders) of a
// Volume that only the Machine uid uses, polled between the views before and after:
// two only as the source and the target of a live migration, until the target is promoted,
// by either view; never more; and at least one while a run goes on, by both.
func holdViolation(uid string, holders []string, before, after cellView) error {
	switch len(holders) {
	case 0:
		if before.runs && after.runs && before.epoch == after.epoch {
			return fmt.Errorf("no machine holds the Volume while epoch %d runs", before.epoch)
		}
	case 1:
	case 2:
		h0, m0, _ := strings.Cut(holders[0], "/")
		h1, m1, _ := strings.Cut(holders[1], "/")
		if m0 != uid || m1 != uid || h0 == h1 {
			return fmt.Errorf("machines %v hold the Volume at once, and are not the source and the target of Machine %s", holders, uid)
		}
		if !before.arrives && !after.arrives {
			return fmt.Errorf("machines %v hold the Volume at once, and no target is on its way (%+v, then %+v)", holders, before, after)
		}
	default:
		return fmt.Errorf("machines %v hold the Volume at once", holders)
	}
	return nil
}

// runningCopies returns "<host>/<machine id>" for every machine of m, across
// hs, that its host reports RUNNING.
func runningCopies(m *computev1alpha1.Machine, hs []*fakeHost) ([]string, error) {
	var running []string
	for _, h := range hs {
		resp, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
		if err != nil {
			return nil, err
		}
		for _, machine := range resp.GetMachines() {
			if machine.GetRef().GetMachineId() == string(m.UID) && machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
				running = append(running, h.name+"/"+machine.GetRef().GetId())
			}
		}
	}
	slices.Sort(running)
	return running, nil
}

// watchHolds checks until the spec ends the usable holders of vol's disk on the hosts hs
// returns against m, a Machine of the golden cell (see holdViolation), and that at most one
// copy of m runs on those live returns: the fake host runs a live target only once it is
// promoted, after its source's migration succeeded and stopped it, so not even the
// switchover runs two. A lost host's zombie keeps running, fenced, until its computelet
// returns, and nothing can stop it meanwhile: live leaves that host out. The func it
// returns reports the first violation, if any.
func watchHolds(vol *storagev1alpha1.Volume, m *computev1alpha1.Machine, hs, live func() []*fakeHost) func() error {
	vol, m = vol.DeepCopy(), m.DeepCopy() // the specs read into the objects they pass
	return watchInvariant(func() error {
		// A failed read proves nothing either way.
		if before, err := viewInCell(m); err == nil {
			if holders, err := usableHolders(vol, hs()); err == nil {
				if after, err := viewInCell(m); err == nil {
					if violation := holdViolation(string(m.UID), holders, before, after); violation != nil {
						return violation
					}
				}
			}
		}
		if copies, err := runningCopies(m, live()); err == nil && len(copies) > 1 {
			return fmt.Errorf("copies %v of Machine %s run at once", copies, m.Name)
		}
		return nil
	})
}

// TestHoldViolation pins the rule of the monitor (holdViolation) on views made up for it:
// it needs no apiserver.
func TestHoldViolation(t *testing.T) {
	const uid = "m-uid"
	runs, off, arriving := cellView{epoch: 2, runs: true}, cellView{epoch: 2}, cellView{epoch: 2, runs: true, arrives: true}
	next := cellView{epoch: 3, runs: true}
	pair := []string{"host-1/" + uid, "host-2/" + uid}
	for _, tc := range []struct {
		name          string
		holders       []string
		before, after cellView
		violates      bool
	}{
		{"one holder", pair[:1], runs, runs, false},
		{"none while running", nil, runs, runs, true},
		{"none once stopped", nil, runs, off, false},
		{"none between two runs", nil, runs, next, false},
		{"source and target on its way", pair, arriving, arriving, false},
		{"source and target as it sets out", pair, runs, arriving, false},
		{"source and target as it was promoted", pair, arriving, next, false},
		{"two with no target on its way", pair, runs, runs, true},
		{"two after the promote", pair, next, next, true},
		{"two machines", []string{"host-1/" + uid, "host-2/other"}, arriving, arriving, true},
		{"one host", []string{"host-1/" + uid, "host-1/" + uid}, arriving, arriving, true},
		{"three", append(slices.Clone(pair), "host-3/"+uid), arriving, arriving, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := holdViolation(uid, tc.holders, tc.before, tc.after); (err != nil) != tc.violates {
				t.Errorf("holdViolation(%v) = %v, want a violation: %t", tc.holders, err, tc.violates)
			}
		})
	}
}
