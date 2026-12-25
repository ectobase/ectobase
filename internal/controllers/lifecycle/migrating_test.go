// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// reflection is the broker's whole reflection onto a central instance: every
// field it owns, as CentralStatusWith writes them.
type reflection struct {
	host       string
	state      runtimev1alpha1.InstanceState
	live       bool
	group      string
	addresses  []string
	migration  *runtimev1alpha1.InstanceMigrationStatus
	conditions []*metav1ac.ConditionApplyConfiguration
}

// reflectOnto applies r onto the central instance name as the broker.
func reflectOnto(name string, r reflection) {
	status := runtimeac.MachineInstanceStatus().WithHost(r.host).WithState(r.state).WithConditions(r.conditions...)
	if r.state == runtimev1alpha1.InstanceStateStopped && len(r.conditions) == 0 {
		if len(r.addresses) > 0 {
			placeAtHome(name) // which is a generation of its own
		}
		status.WithConditions(readyNow(name))
	}
	if r.host != "" {
		status.WithHostRef(runtimeac.HostReference().WithName(r.host).WithUID(types.UID("uid-" + r.host)).WithGeneration("x"))
	}
	if r.live {
		status.WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration)
	}
	if r.group != "" {
		status.WithHostMigrationGroup(r.group)
	}
	if len(r.addresses) > 0 {
		status.WithHostAddresses(r.addresses...)
	}
	if mig := r.migration; mig != nil {
		report := runtimeac.InstanceMigrationStatus()
		if mig.Endpoint != "" {
			report.WithEndpoint(mig.Endpoint)
		}
		if mig.TargetEndpoint != "" {
			report.WithTargetEndpoint(mig.TargetEndpoint)
		}
		if mig.Phase != "" {
			report.WithPhase(mig.Phase)
		}
		if mig.Message != "" {
			report.WithMessage(mig.Message)
		}
		if mig.AttemptID != "" {
			report.WithAttemptID(mig.AttemptID)
		}
		if mig.TransferStarted {
			report.WithTransferStarted(true)
		}
		if mig.Durable {
			report.WithDurable(true)
		}
		status.WithMigration(report)
	}
	asBroker(name, status)
}

// source is name as a live migration's source: running on host(1), a
// live-migration host of the group g1 at the address hostAddress.
func source(name string, mutate ...func(*reflection)) {
	r := reflection{host: host(1), state: runtimev1alpha1.InstanceStateRunning, live: true, group: "g1", addresses: []string{hostAddress}}
	for _, f := range mutate {
		f(&r)
	}
	if mig := r.migration; mig != nil && mig.TargetEndpoint != "" && mig.AttemptID == "" {
		// As its computelet reports it: of the attempt its Machine hands
		// off, and a terminal phase durably (the host persists it).
		m := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, key(name[:strings.LastIndex(name, ".")]), m)).To(Succeed())
		Expect(m.Status.Migration).NotTo(BeNil())
		mig.AttemptID = m.Status.Migration.AttemptID
		Expect(mig.AttemptID).NotTo(BeEmpty(), "the attempt %s reports for", name)
		switch mig.Phase {
		case runtimev1alpha1.InstanceMigrationSucceeded, runtimev1alpha1.InstanceMigrationFailed, runtimev1alpha1.InstanceMigrationCancelled:
			mig.Durable = true
		}
	}
	reflectOnto(name, r)
}

// prepared reports the target name prepared with endpoint, in state.
func prepared(name, endpoint string, state runtimev1alpha1.InstanceState) {
	reflectOnto(name, reflection{host: host(2), state: state, migration: &runtimev1alpha1.InstanceMigrationStatus{Endpoint: endpoint}})
}

// migrating reports the source's migration to endpoint in phase, of the
// attempt its Machine hands off (see source).
func migrating(endpoint string, phase runtimev1alpha1.InstanceMigrationPhase) func(*reflection) {
	return migratingAs(endpoint, "", phase)
}

// migratingAs reports the source's migration to endpoint in phase, of
// attempt.
func migratingAs(endpoint, attempt string, phase runtimev1alpha1.InstanceMigrationPhase) func(*reflection) {
	return func(r *reflection) {
		r.migration = &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, AttemptID: attempt, Phase: phase, Message: "reported by the source"}
	}
}

// condition is a condition of name's central instance, current for it.
func condition(name, t, reason string) *metav1ac.ConditionApplyConfiguration {
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
	return metav1ac.Condition().WithType(t).WithStatus(metav1.ConditionTrue).WithReason(reason).WithMessage(reason).
		WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())
}

// annotateMigrate asks m to migrate away from epoch value, with the given
// further annotations (mode, hints); an empty value removes every migrate
// annotation.
func annotateMigrate(m *computev1alpha1.Machine, value string, extra map[string]string) {
	Eventually(func(g Gomega) {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		if got.Annotations == nil {
			got.Annotations = map[string]string{}
		}
		for _, k := range []string{computev1alpha1.AnnotationMigrate, computev1alpha1.AnnotationMigrateMode,
			computev1alpha1.AnnotationMigrateCell, computev1alpha1.AnnotationMigrateHost} {
			delete(got.Annotations, k)
		}
		if value != "" {
			got.Annotations[computev1alpha1.AnnotationMigrate] = value
			for k, v := range extra {
				got.Annotations[k] = v
			}
		}
		g.Expect(k8sClient.Update(ctx, got)).To(Succeed())
	}).Should(Succeed())
}

// migrationOf returns m's Migration condition (nil if none) and status.migration.
func migrationOf(g Gomega, m *computev1alpha1.Machine) (*metav1.Condition, *computev1alpha1.MachineMigrationStatus) {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionMigration), got.Status.Migration
}

// expectMigration waits until m's Migration condition has reason and a
// message containing message.
func expectMigration(m *computev1alpha1.Machine, reason, message string) *computev1alpha1.MachineMigrationStatus {
	var st *computev1alpha1.MachineMigrationStatus
	Eventually(func(g Gomega) {
		var c *metav1.Condition
		c, st = migrationOf(g, m)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Reason).To(Equal(reason))
		g.Expect(c.Message).To(ContainSubstring(message))
	}).Should(Succeed())
	return st
}

// place gives the instance name a place on host(2), as its cell does once it is
// asked for one.
func place(name string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		g.Expect(inst.Spec.Reservation).NotTo(BeNil())
	}).Should(Succeed())
	reflectOnto(name, reflection{host: host(2), state: runtimev1alpha1.InstanceStatePending})
}

// noRoom has cell say that no host of it takes m's target at epoch.
func noRoom(m *computev1alpha1.Machine, epoch int64, cell string) {
	GinkgoHelper()
	name, inst := m.Name+".e"+strconv.FormatInt(epoch, 10), &runtimev1alpha1.MachineInstance{}
	Eventually(k8sClient.Get).WithArguments(ctx, key(name), inst).Should(Succeed())
	placed := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).
		WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cell).WithUID(types.UID("uid-" + cell))))
	Expect(k8sClient.Apply(ctx, placed, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	reflectOnto(name, reflection{conditions: []*metav1ac.ConditionApplyConfiguration{
		condition(name, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonNoFit).WithStatus(metav1.ConditionFalse).WithMessage("no host has room")}})
}

// targetOf waits until m's live target at epoch exists, and returns it.
func targetOf(m *computev1alpha1.Machine, epoch int64) *runtimev1alpha1.MachineInstance {
	target := &runtimev1alpha1.MachineInstance{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, key(m.Name+".e"+strconv.FormatInt(epoch, 10)), target)).To(Succeed())
		g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleMigrationTarget))
	}).Should(Succeed())
	return target
}

var _ = Describe("lifecycle controller: live migration", func() {
	// The reason here is one that only holds a placement up: for want of room the attempt
	// would be given up in the middle of this.
	It("says why no host takes the target while it prepares, writes that once, and drops it once the target has a host", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		held := func(message string) reflection {
			return reflection{conditions: []*metav1ac.ConditionApplyConfiguration{condition("web.e2", runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonAuthorityUnavailable).
				WithStatus(metav1.ConditionFalse).WithMessage(message)}}
		}
		const word = "; no place for the target yet: AuthorityUnavailable: "
		reflectOnto("web.e2", held("first"))
		expectMigration(m, computev1alpha1.ReasonPreparing, word+"first")

		By("passes that find nothing new")
		shown := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), shown)).To(Succeed())
		for i := range 5 {
			target := targetOf(m, 2)
			target.Annotations = map[string]string{"test/pass": strconv.Itoa(i)}
			Expect(k8sClient.Update(ctx, target)).To(Succeed())
			time.Sleep(100 * time.Millisecond)
		}
		now := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), now)).To(Succeed())
		Expect(now.ResourceVersion).To(Equal(shown.ResourceVersion), "nothing was written")

		reflectOnto("web.e2", held("second"))
		expectMigration(m, computev1alpha1.ReasonPreparing, word+"second")

		By("the target getting its host")
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStatePending})
		Eventually(func(g Gomega) {
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonPreparing))
			g.Expect(c.Message).To(Equal("preparing epoch 2 on a target host"))
		}).Should(Succeed())
		annotateMigrate(m, "", nil)
	})

	It("migrates live: expands the target, hands its endpoint to the source, switches over at the commit point, and succeeds once the target runs", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)

		st := expectMigration(m, computev1alpha1.ReasonPreparing, "preparing epoch 2")
		Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhasePreparing))
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeLive))
		Expect(st.Trigger).To(Equal(computev1alpha1.MigrationTriggerManual))
		Expect(st.TargetEpoch).To(Equal(int64(2)))
		Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		Expect(st.SourceHost).To(Equal(host(1)))
		Expect(targetOf(m, 2).Spec.MigrationGroup).To(Equal("g1"))

		By("reporting the target prepared, as its computelet does through the broker")
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		st = expectMigration(m, computev1alpha1.ReasonMigrating, "migrating live to epoch 2")
		Expect(st.AttemptID).NotTo(BeEmpty())
		src := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) { // the source gets the endpoint after the Machine says Migrating
			g.Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
			g.Expect(src.Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: "fake://web.e2", AttemptID: st.AttemptID}))
		}).Should(Succeed())
		Expect(src.ManagedFields).To(ContainElement(HaveField("Manager", lifecycle.MigrationFieldManager)))

		By("reporting the source's migration Succeeded")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			_, st := migrationOf(g, m)
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseSwitchingOver))
			target := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), target)).To(Succeed())
			g.Expect(target.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
		}).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})).To(Succeed(), "the source stays until the Machine runs at the target")

		By("reporting the target running")
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStateRunning)
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(HavePrefix("live"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			g.Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)).To(BeNil(), "a migration reports nothing as recovery")
		}).WithTimeout(time.Second).Should(Succeed(), "no Fence on success: after Promote the backends answer STALE_EPOCH to e(N)")
	})

	It("switches over a transfer that Succeeded to the endpoint handed off, though the target's endpoint went from its report", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")

		By("the target's report losing its endpoint after the hand-off")
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStatePending})
		Consistently(func(g Gomega) {
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonMigrating), "a missing endpoint after Preparing is no prepare timeout")
		}).WithTimeout(prepareTimeout + 2*time.Second).Should(Succeed())

		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the finished transfer switches over")
			_, st := migrationOf(g, m)
			g.Expect(st.TargetTimedOut).To(BeFalse())
		}).Should(Succeed())
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Succeed(), "the only running copy is kept")
	})

	It("rolls back when the annotation is removed: takes the endpoint back from the source and deletes the target", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")

		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRollingBack, "waiting for the source")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		Expect(st.LastAttemptEpoch).To(Equal(int64(2)))
		Expect(st.LiveAttempts).To(BeZero())
		src := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), src)).To(Succeed())
		Expect(src.Spec.Migration == nil || src.Spec.Migration.TargetEndpoint == "").To(BeTrue(), "the source's computelet cancels a migration in flight")
		Expect(k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Get(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
		Expect(epochOf(Default, m)).To(Equal(int64(1)))
	})

	It("rolls back when Migrate fails, counts the live attempt, and retries after the retry delay at a new epoch", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationFailed))

		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "Migrate failed: reported by the source")
		Expect(st.LiveAttempts).To(Equal(int32(1)))
		Expect(st.SourceEpoch).To(Equal(int64(1)))

		By("retrying, past the burned epoch 2, once the retry delay passed")
		st = expectMigration(m, computev1alpha1.ReasonPreparing, "preparing epoch 3")
		Expect(st.TargetEpoch).To(Equal(int64(3)))
		Expect(st.LastAttemptEpoch).To(Equal(int64(3)))
		Expect(st.LiveAttempts).To(Equal(int32(1)), "the counters of the epoch carry over")
		targetOf(m, 3)
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled")
	})

	It("rolls back when no target is prepared in time, and the next Auto attempt goes offline", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)

		st := expectMigration(m, computev1alpha1.ReasonRolledBack, "no compatible target became Ready within 6s")
		Expect(st.TargetTimedOut).To(BeTrue())
		st = expectMigration(m, computev1alpha1.ReasonPreparing, "preparing epoch 3 on a target host (offline, an earlier live attempt from this epoch failed)")
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.OfflineReason).To(Equal("an earlier live attempt from this epoch failed"))
		annotateMigrate(m, "", nil)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "cancelled: nothing asks for the migration any more (offline, an earlier live attempt from this epoch failed)")
	})

	It("rolls back when the target's host is lost", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		reflectOnto("web.e2", reflection{host: host(2), conditions: []*metav1ac.ConditionApplyConfiguration{
			condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostLost),
		}})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the target's host "+host(2)+" is lost")
		annotateMigrate(m, "", nil)
	})

	It("rolls back when the migration runs past its timeout, counting the live attempt", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")

		expectMigration(m, computev1alpha1.ReasonRollingBack, "did not finish within 12s")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationCancelled))
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonRolledBack))
			g.Expect(c.Message).To(ContainSubstring("did not finish within 12s"))
			g.Expect(st.LiveAttempts).To(Equal(int32(1)))
		}).WithTimeout(migrationTimeout + 10*time.Second).Should(Succeed())
		annotateMigrate(m, "", nil)
	})

	It("rolls back first when the source's host is lost, then recovers the Machine past the burned epoch", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")

		requestRecovery("web.e1")
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the source epoch is being recovered (HostLost)")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)), "recovery skips the epoch the attempt burned")
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("moved to epoch 3"))
		}).Should(Succeed())
	})

	It("ends a migration whose switchover advanced once the new epoch needs recovery, and lets recovery take it", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())

		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed()) // to be held
		requestRecovery("web.e2")
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded))
			g.Expect(c.Message).To(ContainSubstring("which is being recovered (HostLost)"))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			g.Expect(fenceOf(g, "web.e2").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
		}).Should(Succeed())
	})

	It("has not succeeded if the guest starts again from its volumes, and says what may be missing", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())

		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateTerminated,
			conditions: []*metav1ac.ConditionApplyConfiguration{condition("web.e2", runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonMemoryDropped)}})
		says := lifecycle.NotLiveMessage(host(1), host(2))
		Expect(expectMigration(m, computev1alpha1.ReasonRolledBack, says).Phase).NotTo(Equal(computev1alpha1.MigrationPhaseSwitchingOver))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).Should(Succeed())
		c, _ := migrationOf(Default, m)
		Expect(c.Message).To(Equal(says), "it stays to be read")
		noFence(Default, "web.e2")
	})

	It("waits for a target that a backend does not promote, neither goes back nor to a third host, and ends that when the operator asks", func() {
		m := newMachine("small")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		targetOf(m, 2)
		prepared("web.e2", "fake://web.e2", runtimev1alpha1.InstanceStatePending)
		expectMigration(m, computev1alpha1.ReasonMigrating, "")
		source("web.e1", migrating("fake://web.e2", runtimev1alpha1.InstanceMigrationSucceeded))
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())

		By("not reporting the target running: its Promote is refused")
		Consistently(func(g Gomega) {
			_, st := migrationOf(g, m)
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseSwitchingOver))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
			noFence(g, "web.e1")
			noFence(g, "web.e2")
			g.Expect(k8sClient.Get(ctx, key("web.e3"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("asking for the recovery of the epoch that the Machine has now")
		annotate(m, "2")
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e2").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)))
			_, st := migrationOf(g, m)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).Should(Succeed())
	})
	It("starts nothing by itself for a guest that a failed migration left standing still, and moves it offline if the operator asks", func() {
		m := newMachineNamed("still", "small")
		source("still.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStatePaused })
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonBlocked, lifecycle.PausedMessage)
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Consistently(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(2 * time.Second).Should(Succeed())
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Offline"})
		Eventually(func(g Gomega) {
			_, st := migrationOf(g, m)
			g.Expect(st).NotTo(BeNil())
			g.Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		}).Should(Succeed())

		By("there being no place: the guest stands still anyway, and its own room may be the one it gets")
		noRoom(m, 2, "cell-a")
		expectMigration(m, computev1alpha1.ReasonStopping, "epoch 1")
		stops("still.e1")
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).Should(Succeed())
		gone("still.e2", &runtimev1alpha1.MachineInstance{})
	})

	It("reports Blocked: a class that never migrates, Live asked of a grant that cannot go live, Live asked of a stopped Machine; and clears it once nothing asks", func() {
		pinned := newMachineNamed("pin", "pinned")
		source("pin.e1")
		annotateMigrate(pinned, "1", nil)
		expectMigration(pinned, computev1alpha1.ReasonBlocked, "the class does not allow Offline")

		network.DenyLiveMigration(key("deny.e1.eth0"))
		denied := newMachineNamed("deny", "small")
		source("deny.e1")
		annotateMigrate(denied, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		expectMigration(denied, computev1alpha1.ReasonBlocked, "network attachment deny.e1.eth0 cannot be held from two hosts")

		off := newMachineNamed("off", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("off.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(off, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		expectMigration(off, computev1alpha1.ReasonBlocked, lifecycle.StoppedMessage)

		Consistently(func(g Gomega) {
			for _, name := range []string{"pin.e2", "deny.e2", "off.e2"} {
				g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key(name), &runtimev1alpha1.MachineInstance{}))).To(BeTrue(), name)
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotateMigrate(pinned, "", nil)
		Eventually(func(g Gomega) {
			c, _ := migrationOf(g, pinned)
			g.Expect(c).To(BeNil())
		}).Should(Succeed())
	})

	It("starts no migration while the epoch is being recovered", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		m := newMachine("small")
		source("web.e1")
		requestRecovery("web.e1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())

		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonBlocked, "epoch 1 is being recovered")
		Consistently(func(g Gomega) {
			_, st := migrationOf(g, m)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("migrates the Machines of a cell's draining hosts one at a time, queueing the others", func() {
		a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
		draining := func(name string) func(*reflection) {
			return func(r *reflection) {
				r.conditions = []*metav1ac.ConditionApplyConfiguration{condition(name, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)}
			}
		}
		source("a.e1", draining("a.e1"))
		source("b.e1", draining("b.e1"), func(r *reflection) { r.host, r.addresses = host(3), []string{address(3)} })

		var first, second *computev1alpha1.Machine
		Eventually(func(g Gomega) {
			ca, sa := migrationOf(g, a)
			cb, _ := migrationOf(g, b)
			g.Expect(ca).NotTo(BeNil())
			g.Expect(cb).NotTo(BeNil())
			first, second = a, b
			if !computev1alpha1.MigrationActive(sa) {
				first, second = b, a
			}
			c1, s1 := migrationOf(g, first)
			c2, _ := migrationOf(g, second)
			g.Expect(c1.Reason).To(Equal(computev1alpha1.ReasonPreparing))
			g.Expect(s1.Trigger).To(Equal(computev1alpha1.MigrationTriggerDrain))
			g.Expect(c2.Reason).To(Equal(computev1alpha1.ReasonQueued))
			g.Expect(c2.Message).To(ContainSubstring("1 Machines of cell " + home.Name + " leave a draining host already, at most 1 at once"))
		}).Should(Succeed())

		By("ending the first: its host stops asking for it")
		source(first.Name + ".e1")
		expectMigration(first, computev1alpha1.ReasonRolledBack, "cancelled")
		expectMigration(second, computev1alpha1.ReasonPreparing, "preparing epoch 2")
	})

	It("gives up a target that nothing takes soon, says why, avoids its cell, and lets the next Machine of the drain have its turn", func() {
		a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
		for _, m := range []*computev1alpha1.Machine{a, b} {
			source(m.Name+".e1", func(r *reflection) {
				r.conditions = []*metav1ac.ConditionApplyConfiguration{condition(m.Name+".e1", runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)}
			})
		}
		preparing := func(g Gomega) *computev1alpha1.Machine {
			for _, m := range []*computev1alpha1.Machine{a, b} {
				if _, st := migrationOf(g, m); st != nil && st.Phase == computev1alpha1.MigrationPhasePreparing {
					return m
				}
			}
			return nil
		}
		var first *computev1alpha1.Machine
		Eventually(func(g Gomega) { first = preparing(g); g.Expect(first).NotTo(BeNil()) }).Should(Succeed())
		second := a
		if first == a {
			second = b
		}

		By("its cell's scheduler saying that no host has room")
		noRoom(first, 2, "cell-a")
		st := expectMigration(first, computev1alpha1.ReasonRolledBack, "no place for the target: no host has room")
		Expect(st.EndTime.Sub(st.Unplaced.Since.Time)).To(BeNumerically("<", prepareTimeout))
		Expect(st.Unplaced.AvoidCells).To(Equal([]string{"cell-a"}))
		Expect(st.TargetTimedOut).To(BeFalse(), "an Auto attempt tries Live again before it goes offline")
		Expect(epochOf(Default, first)).To(Equal(int64(1)))
		Expect(k8sClient.Get(ctx, key(first.Name+".e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))

		By("the other Machine getting the slot")
		expectMigration(second, computev1alpha1.ReasonPreparing, "preparing epoch 2")
		Expect(targetOf(second, 2).Spec.AvoidCells).To(BeEmpty())
		source(second.Name + ".e1")
		expectMigration(second, computev1alpha1.ReasonRolledBack, "cancelled")

		By("the first trying another cell")
		Expect(targetOf(first, 3).Spec.AvoidCells).To(Equal([]string{"cell-a"}))
		noRoom(first, 3, "cell-b")
		Eventually(func(g Gomega) {
			_, st := migrationOf(g, first)
			g.Expect(st.LastAttemptEpoch).To(Equal(int64(3)))
			g.Expect(st.Unplaced.AvoidCells).To(Equal([]string{"cell-a", "cell-b"}))
		}).Should(Succeed())

		By("forgetting it once its host no longer drains")
		source(first.Name + ".e1")
		Eventually(func(g Gomega) {
			_, st := migrationOf(g, first)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
			g.Expect(st.Unplaced).To(BeNil())
		}).Should(Succeed())
	})

	It("lets the Machines of two cells leave draining hosts at the same time, though the hosts have one name", func() {
		a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
		for name, cell := range map[string]string{"a.e1": "cell-a", "b.e1": "cell-b"} {
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
			place := runtimeac.MachineInstance(name, ns.Name).WithUID(inst.UID).
				WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cell).WithUID(types.UID("uid-" + cell))))
			Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		}
		for _, name := range []string{"a.e1", "b.e1"} {
			source(name, func(r *reflection) {
				r.conditions = []*metav1ac.ConditionApplyConfiguration{condition(name, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonDrain)}
			})
		}
		for _, m := range []*computev1alpha1.Machine{a, b} {
			st := expectMigration(m, computev1alpha1.ReasonPreparing, "preparing epoch 2")
			Expect(st.SourceHost).To(Equal(host(1)))
			Expect(st.Trigger).To(Equal(computev1alpha1.MigrationTriggerDrain))
		}
		source("a.e1")
		source("b.e1")
		expectMigration(a, computev1alpha1.ReasonRolledBack, "cancelled")
		expectMigration(b, computev1alpha1.ReasonRolledBack, "cancelled")
	})
})

// attemptOf is the attempt id of m's attempt in progress.
func attemptOf(g Gomega, m *computev1alpha1.Machine) string {
	got := &computev1alpha1.Machine{}
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
	g.Expect(got.Status.Migration).NotTo(BeNil())
	return got.Status.Migration.AttemptID
}
