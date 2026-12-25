// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A rollback after the hand-off keeps the target until the source reports
// its outcome for the endpoint it was handed (migration spec §3.8): the
// transfer may have succeeded, and the source then never runs again.
// answerWait is how long a spec watches a rollback wait for the source's
// answer: twice the outcome timeout the controller once had, after which it
// deleted the target on silence.
const answerWait = 8 * time.Second

var _ = Describe("lifecycle controller: a rollback after the hand-off", func() {
	// handedOff starts a live attempt of m from epoch 1 and hands the target's
	// endpoint to the source, so the attempt is Migrating.
	handedOff := func(m *computev1alpha1.Machine, extra map[string]string) {
		source("web.e1")
		annotateMigrate(m, "1", extra)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		st := expectMigration(m, computev1alpha1.ReasonMigrating, "")
		Expect(st.HandedOff).To(Equal("fake://web.e2"), "the endpoint handed off is recorded")
		Expect(st.AttemptID).NotTo(BeEmpty(), "the attempt id is recorded with it")
		Eventually(func(g Gomega) {
			src := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
			g.Expect(src.Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://web.e2", AttemptID: st.AttemptID}),
				"the source is handed the endpoint with the attempt id")
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed(),
			"the target gets its grants once it has a host")
	}
	// targetKept checks that the target and its grants exist, none of them
	// being deleted.
	targetKept := func(g Gomega) {
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "web.e2"}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "web.e2.eth0"}},
		} {
			g.Expect(k8sClient.Get(ctx, key(obj.GetName()), obj)).To(Succeed())
			g.Expect(obj.GetDeletionTimestamp()).To(BeNil(), "%s is being deleted", obj.GetName())
		}
	}
	// rolledForward waits until m switched over to epoch 2, whose target is
	// Active, and then, once it runs, Succeeded.
	rolledForward := func(m *computev1alpha1.Machine) {
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			target := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
		}).Should(Succeed())
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(Equal("live: the Machine runs at epoch 2"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
	}

	It("rolls a cancelled attempt forward when the source then reports its transfer Succeeded", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))

		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")
		src := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
			g.Expect(src.Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://web.e2", AttemptID: attemptOf(g, m), Withdrawn: true}),
				"the endpoint is withdrawn, and still named for the source to answer for")
		}).Should(Succeed())
		Consistently(targetKept).WithTimeout(answerWait).Should(Succeed(), "a transfer still Running keeps the target")

		By("the source's transfer winning the race with its cancel")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		rolledForward(m)
	})

	It("rolls an attempt that timed out forward when the source then reports its transfer Succeeded", func() {
		m := newMachine("small")
		handedOff(m, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Eventually(func(g Gomega) {
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
			g.Expect(c.Message).To(ContainSubstring("did not finish within 12s"))
		}).WithTimeout(migrationTimeout + 10*time.Second).Should(Succeed())
		targetKept(Default)

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		rolledForward(m)
	})

	It("rolls an attempt whose target's host is lost forward when the source reports Succeeded, then recovers the new epoch", func() {
		m := newMachine("small")
		handedOff(m, nil)
		reflectOnto("web.e2", reflection{host: host(2), addresses: []string{address(2)}, migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web.e2"},
			conditions: []*metav1ac.ConditionApplyConfiguration{
				condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}})
		expectMigration(m, computev1alpha1.ReasonRollingBack, "the target's host "+host(2)+" is lost")
		_, st := migrationOf(Default, m)
		Expect(st.TargetLost).To(BeTrue())
		targetKept(Default)

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(ContainSubstring("switched over to epoch 2, which is being recovered (HostLost)"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e2")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.HostAddresses).To(Equal([]string{address(2)}), "the target's lost host is fenced at its address")
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})

	It("names the recover annotation while it waits on a source its computelet holds Superseded", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the source's computelet holding it Superseded, so it answers no more")
		superseded := condition("web.e1", runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonSuperseded).WithStatus(metav1.ConditionFalse)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning), func(r *reflection) {
			r.conditions = append(r.conditions, superseded)
		})
		expectMigration(m, computev1alpha1.ReasonRollingBack, computev1alpha1.AnnotationRecover+"=1")
		targetKept(Default)
	})

	It("deletes the target once the source reports its migration Cancelled", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		first := expectMigration(m, computev1alpha1.ReasonRollingBack, "").AttemptID
		Consistently(targetKept).WithTimeout(2 * time.Second).Should(Succeed())
		Eventually(func(g Gomega) {
			src := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
			g.Expect(src.Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://web.e2", AttemptID: first, Withdrawn: true}),
				"the withdrawal names the attempt")
		}).Should(Succeed())

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(st.HandedOff).To(BeEmpty())
		Expect(st.AttemptID).To(BeEmpty(), "an ended attempt keeps no id")
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
		Expect(epochOf(Default, m)).To(Equal(int64(1)))

		By("the next attempt mints a fresh id: a rolled-back attempt's id is never reused")
		annotateMigrate(m, "1", nil)
		targetOf(m, 3)
		prepared("web.e3", "fake://web.e3", runtimev1alpha1.InstanceStatePending)
		next := expectMigration(m, computev1alpha1.ReasonMigrating, "")
		Expect(next.AttemptID).NotTo(BeEmpty())
		Expect(next.AttemptID).NotTo(Equal(first))
		Expect(next.HandedOff).To(Equal("fake://web.e3"))
	})

	// refuses reflects the target name's MigrationTargetReady=False/reason,
	// as its computelet reports it and the broker reflects it, with the
	// endpoint it reports ("" before it was prepared).
	refuses := func(name, endpoint, reason string) {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		r := reflection{host: host(2), state: runtimev1alpha1.InstanceStatePending, conditions: []*metav1ac.ConditionApplyConfiguration{
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionMigrationTargetReady).WithStatus(metav1.ConditionFalse).WithReason(reason).
				WithMessage(reason).WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()),
		}}
		if endpoint != "" {
			r.migration = &runtimev1alpha1.InstanceMigrationStatus{Endpoint: endpoint}
		}
		reflectOnto(name, r)
	}

	It("never hands off a target that refuses its attempt while Preparing, and rolls back releasing it (B7.4b.13 Step 3b, row 1)", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		refuses("web.e2", "", runtimev1alpha1.ReasonAllocationQuarantined)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "refuses the attempt (AllocationQuarantined)")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		src := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
		Expect(src.Spec.Migration).To(BeNil(), "the source was never handed the target")
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("rolls back an attempt whose target refuses it after the hand-off on the source's durable Cancelled, keeping the target until then (row 2)", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		refuses("web.e2", "fake://web.e2", runtimev1alpha1.ReasonExecutionStateLost)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "refuses the attempt (ExecutionStateLost)")
		Consistently(targetKept).WithTimeout(2*time.Second).Should(Succeed(), "the source's transfer may have won")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		expectMigration(m, computev1alpha1.ReasonRolledBack, "")
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("rolls an attempt forward when the source reports Succeeded although its target refuses it (row 4)", func() {
		m := newMachine("small")
		handedOff(m, nil)
		refuses("web.e2", "fake://web.e2", runtimev1alpha1.ReasonExecutionStateLost)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
	})

	It("keeps the target while the source gives no answer, however long, and rolls forward on a late Succeeded", func() {
		m := newMachine("small")
		handedOff(m, nil)
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("no broker reflecting anything of the source: silence is no answer")
		Consistently(func(g Gomega) {
			targetKept(g)
			c, st := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
			g.Expect(c.Message).To(ContainSubstring("waiting for the source to report its migration to fake://web.e2"))
			g.Expect(st.HandedOff).To(Equal("fake://web.e2"))
		}).WithTimeout(answerWait).Should(Succeed())

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		rolledForward(m)
	})

	It("deletes the target only on positive evidence: a durable Cancelled of the attempt, never a non-durable one or another attempt's", func() {
		// [af] §4.22.1, MCMigrationRB: a Cancelled the host does not hold
		// durably (the old "not started" answer) leaves a Migrate whose
		// answer was lost free to transfer the guest after the rollback.
		m := newMachine("small")
		handedOff(m, nil)
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")
		Consistently(targetKept).WithTimeout(2 * time.Second).Should(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		attempt := got.Status.Migration.AttemptID
		Expect(attempt).NotTo(BeEmpty())

		for _, report := range []*runtimev1alpha1.InstanceMigrationStatus{
			{TargetEndpoint: "fake://web.e2", AttemptID: attempt, Phase: runtimev1alpha1.InstanceMigrationCancelled, Message: "not durable"},
			{TargetEndpoint: "fake://web.e2", AttemptID: "another-attempt", Phase: runtimev1alpha1.InstanceMigrationCancelled, Durable: true},
			{TargetEndpoint: "fake://web.e2", AttemptID: attempt, Phase: runtimev1alpha1.InstanceMigrationFailed, TransferStarted: true, Durable: true},
			{TargetEndpoint: "fake://web.e2", AttemptID: attempt, Phase: runtimev1alpha1.InstanceMigrationCancelRequested},
		} {
			reflectOnto("web.e1", reflection{host: host(1), state: runtimev1alpha1.InstanceStateRunning, live: true, group: "g1", migration: report})
			Consistently(func(g Gomega) {
				targetKept(g)
				c, st := migrationOf(g, m)
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
				g.Expect(st.HandedOff).To(Equal("fake://web.e2"))
			}).WithTimeout(2*time.Second).Should(Succeed(), "after the report %+v", report)
		}

		reflectOnto("web.e1", reflection{host: host(1), state: runtimev1alpha1.InstanceStateRunning, live: true, group: "g1",
			migration: &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: "fake://web.e2", AttemptID: attempt,
				Phase: runtimev1alpha1.InstanceMigrationCancelled, Message: "cancelled by CancelMigration before it started", Durable: true}})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
		src := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
		Expect(src.Spec.Migration).To(BeNil(), "the hand-off is cleared once answered")
	})

	It("ends a rollback waiting for the source's answer once the source's cell is Lost, and recovers the Machine", func() {
		cc := testenv.CreateCell(ctx, k8sClient, "cell-"+ns.Name, nil)
		testenv.RegisterCell(ctx, k8sClient, cc, "identity-"+ns.Name)
		stop := testenv.StartCellHeartbeat(ctx, k8sClient, cc.Name, "identity-"+ns.Name, 2)
		m := newMachine("small")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		place := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID)))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the source's cell going Lost: it renews nothing any more, and the source can never answer")
		stop()
		var loss string
		Eventually(func(g Gomega) {
			got := &computev1alpha1.ComputeCell{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cc), got)).To(Succeed())
			loss = computev1alpha1.LossID(got)
			g.Expect(loss).NotTo(BeEmpty())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2*time.Second).Should(Succeed(), "nothing recovers across the cell's loss before the operator confirms its exclusion")

		By("the operator confirming the exclusion of the loss")
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonCellLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)), "recovery skips the epoch the attempt burned")
		}).Should(Succeed())
	})

	It("ends a rollback waiting for the source's outcome once the source epoch needs recovery, and recovers past the burned epoch", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the source's host lost while its transfer still runs, as last reflected")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning), func(r *reflection) {
			r.conditions = []*metav1ac.ConditionApplyConfiguration{
				condition("web.e1", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}
		})
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(2)), "the Fence was made while the target was kept, and covers it")
			g.Expect(epochOf(g, m)).To(Equal(int64(3)), "recovery skips the epoch the attempt burned")
		}).Should(Succeed())
	})

	It("fences the kept target with the source epoch when the operator's recover ends a rollback waiting for the source", func() {
		m := newMachine("small")
		handedOff(m, nil)
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.Network).NotTo(BeNil())
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(2)), "the kept target's grants are fenced with the source's")
			g.Expect(epochOf(g, m)).To(Equal(int64(3)), "the advance goes past both epochs")
		}).Should(Succeed())
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), grant).Should(Satisfy(apierrors.IsNotFound),
			"the Fence stands in for the target cell's release of the burned target's grant")
	})

	It("never rolls a rollback forward once its source epoch's Fence covers the target", func() {
		m := newMachine("careful")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		attempt := expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source").AttemptID
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))

		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Network).NotTo(BeNil())
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(2)))
		}).Should(Succeed())
		source("web.e1", migratingAs("fake://web.e2", attempt, runtimev1alpha1.InstanceMigrationSucceeded))
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(1)), "a fenced target never becomes the Machine's epoch")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("keeps waiting for the source's answer, the target kept, when the source's recovery waits for the operator", func() {
		m := newMachine("manual")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		By("the source's host lost, under a Manual policy")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning), func(r *reflection) {
			r.conditions = []*metav1ac.ConditionApplyConfiguration{
				condition("web.e1", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}
		})
		Eventually(func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
			g.Expect(c.Message).To(ContainSubstring("waits for the source"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			targetKept(g)
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack), "the provider may still roll it forward")
			noFence(g, "web.e1")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the operator's recover: the source epoch and the kept target are fenced, and the Machine moves past both")
		annotate(m, "1")
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(f.Spec.Network.UpToEpoch).To(Equal(int64(2)))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
	})

	It("rolls a rollback the operator was asked about forward when the source then reports Succeeded", func() {
		m := newMachine("manual")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")
		lost := func(r *reflection) {
			r.conditions = []*metav1ac.ConditionApplyConfiguration{
				condition("web.e1", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}
		}
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning), lost)
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator)) }).Should(Succeed())

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded), lost)
		rolledForward(m)
		noFence(Default, "web.e1")
	})

	It("rolls a waiting rollback forward rather than recovering when the source reports Succeeded", func() {
		m := newMachine("small")
		handedOff(m, nil)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationRunning))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded), func(r *reflection) {
			r.conditions = []*metav1ac.ConditionApplyConfiguration{
				condition("web.e1", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}
		})
		rolledForward(m)
		noFence(Default, "web.e1")
	})

	It("releases the grants of a lost target without its cell once the source reports no success", func() {
		m := newMachine("small")
		handedOff(m, nil)
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		reflectOnto("web.e2", reflection{host: host(2), migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web.e2"},
			conditions: []*metav1ac.ConditionApplyConfiguration{
				condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}})
		expectMigration(m, computev1alpha1.ReasonRollingBack, "the target's host "+host(2)+" is lost")
		targetKept(Default)

		// A deleted Host's instance says the same. There the hold on the grant's copy goes
		// only after this grant (broker.releaseLostCopies).
		By("the source reporting its migration Cancelled: the target never ran the Machine")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "the target's host "+host(2)+" is lost")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Satisfy(apierrors.IsNotFound),
			"the broker's hold on the lost target's grant is dropped in its place")
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
		noFence(Default, "web.e2")
		noFence(Default, "web.e1")
	})

	It("keeps the grant of a lost target that its provider promoted, and the attempt waits", func() {
		m := newMachine("small")
		handedOff(m, nil)
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(grant.Name, grant.Namespace).WithUID(grant.UID).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPromotedEpoch(2)), client.FieldOwner("test-promoted"), client.ForceOwnership)).To(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: "fake://web.e2"},
			conditions: []*metav1ac.ConditionApplyConfiguration{
				condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
			}})
		expectMigration(m, computev1alpha1.ReasonRollingBack, "the target's host "+host(2)+" is lost")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
			g.Expect(grant.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
			g.Expect(controllerutil.ContainsFinalizer(grant, runtimev1alpha1.FinalizerBroker)).To(BeTrue())
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		controllerutil.RemoveFinalizer(grant, runtimev1alpha1.FinalizerBroker)
		Expect(k8sClient.Update(ctx, grant)).To(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the target's host "+host(2)+" is lost")
	})

	It("keeps the broker's hold on a target's grants while its cell lives", func() {
		m := newMachine("small")
		handedOff(m, nil)
		grant := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
		holdAsBroker(grant)
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationFailed))
		expectMigration(m, computev1alpha1.ReasonRollingBack, "Migrate failed")
		Consistently(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
			g.Expect(controllerutil.ContainsFinalizer(grant, runtimev1alpha1.FinalizerBroker)).To(BeTrue())
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRollingBack), "the rollback waits for the cell's release")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("the broker releasing it, as the cell let it go")
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), grant)).To(Succeed())
		controllerutil.RemoveFinalizer(grant, runtimev1alpha1.FinalizerBroker)
		Expect(k8sClient.Update(ctx, grant)).To(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "Migrate failed")
	})
})
