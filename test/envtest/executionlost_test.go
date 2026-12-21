// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A target whose VMM dies after the transfer is never recorded promoted:
// its computelet asks for its recovery (RecoveryRequested=True/Terminated,
// ExecutionStateLost), and central recovers the Machine as one that
// terminated, fencing the lost epoch.
var _ = Describe("a target whose execution state is lost before its promotion", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "executionlost-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("is never promoted: the Machine is recovered past the lost epoch, which is fenced", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "lost", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)

		By("the target's VMM dying after the transfer, before its Promote")
		target.rt.SetPromoteHook(func(*machinev1alpha1.MachineRef) fake.PromoteFault { return fake.PromoteLostBefore })
		DeferCleanup(target.rt.SetPromoteHook, (func(*machinev1alpha1.MachineRef) fake.PromoteFault)(nil))
		seen := watchLostTarget(client.ObjectKey{Namespace: ns.Name, Name: "lost.e2"})
		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})

		By("central recovering the Machine at its next epoch, the lost one fenced")
		m = waitRunning(m, 3)
		expectFenced(ns.Name, "lost.e2", runtimev1alpha1.FenceReasonTerminated, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		requested, promoted := seen()
		Expect(promoted).To(BeFalse(), "the lost target was never promoted")
		Expect(requested).To(BeTrue(), "its computelet asked for its recovery: True/Terminated, %s", computelet.ExecutionStateLostMessage)

		releaseMachine(m, 3, golden, hosts)
		deleteVolume(vol)
	})

	// B7.4b.13 Step 3d ([af] §4.22.2, before the commit): the target's VMM
	// dies after its paused receive, while central has not seen the
	// source's outcome. The target reports MigrationTargetReady=False/
	// ExecutionStateLost and is never promoted; central rolls back but keeps
	// the target, as the source's transfer may have won. The source's
	// outcome decides: here it Succeeded, so the attempt rolls forward to the
	// lost epoch, which its computelet asks to recover, and central fences it
	// and recovers the Machine past it.
	It("is never promoted when lost between its receive and central's commit: the source's outcome decides", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "early", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		target := otherHost(source)
		seen := watchLostTarget(client.ObjectKey{Namespace: ns.Name, Name: "early.e2"})

		By("holding the source's Migrate in flight, then stopping its computelet: central hears nothing of the transfer")
		release := source.rt.HoldMigrate()
		DeferCleanup(release)
		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Eventually(source.rt.HeldMigrates).WithTimeout(migrationTimeout).Should(BeNumerically(">=", 1))
		source.stop()
		restarted := false
		DeferCleanup(func() {
			if !restarted {
				source.start()
			}
		})

		By("the transfer completing: the target holds the guest received and paused")
		release()
		received := func(g Gomega) *machinev1alpha1.Machine {
			resp, err := target.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			g.Expect(err).NotTo(HaveOccurred())
			for _, mm := range resp.GetMachines() {
				if mm.GetRef().GetMachineId() == string(m.UID) && mm.GetRef().GetEpoch() == 2 {
					return mm
				}
			}
			g.Expect(false).To(BeTrue(), "no machine of epoch 2 on the target")
			return nil
		}
		var id string
		Eventually(func(g Gomega) {
			mm := received(g)
			g.Expect(mm.GetReceive().GetState()).To(Equal(machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED))
			id = mm.GetRef().GetId()
		}).Should(Succeed())

		By("the target's VMM dying before central's commit")
		Expect(target.rt.SetTerminated(id, true)).To(BeTrue())
		Eventually(func(g Gomega) {
			e2 := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "early.e2"}, e2)).To(Succeed())
			c := meta.FindStatusCondition(e2.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonExecutionStateLost))
			mc, _ := migrationCondition(g, m)
			g.Expect(mc.Reason).To(Equal(computev1alpha1.ReasonRollingBack))
			g.Expect(mc.Message).To(ContainSubstring("refuses the attempt (ExecutionStateLost)"))
		}).Should(Succeed())
		got := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(1)), "nothing committed the target")

		By("the source back: its outcome, Succeeded, rolls the attempt forward onto the lost epoch, which is recovered")
		source.start()
		restarted = true
		m = waitRunning(m, 3)
		expectFenced(ns.Name, "early.e2", runtimev1alpha1.FenceReasonTerminated, nil, "evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
		requested, promoted := seen()
		Expect(promoted).To(BeFalse(), "the lost target was never promoted")
		Expect(requested).To(BeTrue(), "after the commit its computelet asked for its recovery: True/Terminated, %s", computelet.ExecutionStateLostMessage)

		releaseMachine(m, 3, golden, hosts)
		deleteVolume(vol)
	})
})

// watchLostTarget polls the central instance key until the spec ends, and
// returns what it saw: a RecoveryRequested=True/Terminated condition whose
// message begins with ExecutionStateLostMessage, and a Promoted=True one.
func watchLostTarget(key client.ObjectKey) func() (requested, promoted bool) {
	var (
		mu                   sync.Mutex
		requested, promotedS bool
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			inst := &runtimev1alpha1.MachineInstance{}
			if err := central.Get(ctx, key, inst); err == nil {
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
				mu.Lock()
				if c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonTerminated &&
					strings.HasPrefix(c.Message, computelet.ExecutionStateLostMessage) {
					requested = true
				}
				if meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted) {
					promotedS = true
				}
				mu.Unlock()
			}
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
	return func() (bool, bool) {
		mu.Lock()
		defer mu.Unlock()
		return requested, promotedS
	}
}
