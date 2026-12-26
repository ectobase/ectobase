// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"fmt"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// More of a planned move is in delegation_test.go.
var _ = Describe("a planned offline move", func() {
	// An instance above the range holds the next place, and the next range starts
	// above that.
	const held, next = 1 + w + 1, 1 + w + 2
	var placeName, nextName = fmt.Sprintf("web.e%d", held), fmt.Sprintf("web.e%d", next)

	// moving is web, which runs on host(1) as mutate leaves it, and is asked to move. No
	// provider here has two hosts hold a grant, so it moves offline.
	moving := func(mutate ...func(*reflection)) *computev1alpha1.Machine {
		GinkgoHelper()
		m := newMachine()
		source("web.e1", mutate...)
		annotateMigrate(m, "1", nil)
		return m
	}
	// released is moving once its guest stopped for the place on host(2). letGrantGo is
	// what its cell still has to do.
	released := func() *computev1alpha1.Machine {
		GinkgoHelper()
		m := moving()
		holdGrant("web.e1.eth0")
		place(placeName)
		stops("web.e1")
		Expect(inPhase(1, runtimev1alpha1.DelegationPhaseRevoking).Status.Delegation.RevokeReason).To(BeEmpty())
		return m
	}
	runsOn := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		noFence(Default, "web.e1")
		Expect(epochOf(Default, m)).To(Equal(next))
		asBroker(nextName, onHost(next+1, 3))
		expectMigration(m, computev1alpha1.ReasonSucceeded, "offline")
		gone(placeName, &runtimev1alpha1.MachineInstance{})
	}
	poweredOn := func(g Gomega) { g.Expect(assignment(g, 1).Spec.Power).NotTo(Equal(runtimev1alpha1.PowerOff)) }
	poweredOnAgain := func() {
		GinkgoHelper()
		Eventually(poweredOn).Should(Succeed())
		gone(placeName, &runtimev1alpha1.MachineInstance{})
		active(1)
	}
	// unasked: nothing asks for a place, and no attempt runs.
	unasked := func(g Gomega, m *computev1alpha1.Machine) {
		_, st := migrationOf(g, m)
		g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		insts := &runtimev1alpha1.MachineInstanceList{}
		g.Expect(k8sClient.List(ctx, insts, client.InNamespace(ns.Name))).To(Succeed())
		for _, i := range insts.Items {
			g.Expect(i.Spec.Reservation).To(BeNil(), i.Name)
		}
	}

	It("is rolled back at once when its cell hint names no cell", func() {
		m := newMachine()
		source("web.e1")
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateCell: "nowhere"})
		expectMigration(m, computev1alpha1.ReasonRolledBack, "the target cell nowhere does not exist")
		poweredOn(Default)
	})

	It("runs forward once released, though nothing asks for it any more", func() {
		m := released()
		annotateMigrate(m, "", nil)
		letGrantGo("web.e1.eth0")
		active(next)
		runsOn(m)
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)).To(BeNil(), "a move is no recovery")
	})

	It("rolls back when the host of its place is lost before the release", func() {
		m := moving()
		place(placeName)
		toldToStop("web.e1")
		placeLost(placeName, 2)
		expectMigration(m, computev1alpha1.ReasonRolledBack, "host "+host(2)+" is lost")
		annotateMigrate(m, "", nil)
		poweredOnAgain()
	})

	It("goes on when the host of its place is lost after the release, and is placed anew", func() {
		m := released()
		placeLost(placeName, 2)
		letGrantGo("web.e1.eth0")
		active(next)
		runsOn(m)
	})

	It("lets go of the place too when the Machine is deleted after the release", func() {
		m := released()
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		gone(placeName, &runtimev1alpha1.MachineInstance{}) // at once: the cell may still take long
		letGrantGo("web.e1.eth0")
		gone("web.e1", &runtimev1alpha1.MachineInstance{})
		gone("web", &computev1alpha1.Machine{})
	})

	It("says why it has no place while it waits for one, and writes that once", func() {
		m := moving()
		waits := func(message string) {
			GinkgoHelper()
			Eventually(k8sClient.Get).WithArguments(ctx, key(placeName), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
			// One for want of room would end the attempt.
			reflectOnto(placeName, reflection{conditions: []*metav1ac.ConditionApplyConfiguration{condition(placeName, runtimev1alpha1.ConditionHostScheduled, "Later").
				WithStatus(metav1.ConditionFalse).WithMessage(message)}})
			expectMigration(m, computev1alpha1.ReasonPreparing, "; no place for the target yet: Later: "+message)
		}
		waits("first")

		By("passes that find nothing new")
		shown := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), shown)).To(Succeed())
		for i := range 5 {
			Eventually(func(g Gomega) {
				p := &runtimev1alpha1.MachineInstance{}
				g.Expect(k8sClient.Get(ctx, key(placeName), p)).To(Succeed())
				p.Annotations = map[string]string{"test/pass": strconv.Itoa(i)}
				g.Expect(k8sClient.Update(ctx, p)).To(Succeed())
			}).Should(Succeed())
			time.Sleep(100 * time.Millisecond)
		}
		now := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), now)).To(Succeed())
		Expect(now.ResourceVersion).To(Equal(shown.ResourceVersion), "nothing was written")
		waits("second")

		By("the place being there")
		place(placeName)
		Eventually(func(g Gomega) {
			c, st := migrationOf(g, m)
			g.Expect(st.Phase).To(Equal(computev1alpha1.MigrationPhaseStopping))
			g.Expect(c.Message).NotTo(ContainSubstring("no place"))
		}).Should(Succeed())
	})

	It("moves a guest that stands still only if the operator asks for Offline, and then without a place, also when the answer comes late", func() {
		m := moving(func(r *reflection) { r.state = runtimev1alpha1.InstanceStatePaused })
		expectMigration(m, computev1alpha1.ReasonBlocked, lifecycle.PausedMessage)
		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeLive)})
		Consistently(func(g Gomega) {
			c, _ := migrationOf(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked))
			unasked(g, m)
			poweredOn(g)
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotateMigrate(m, "1", map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeOffline)})
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		time.Sleep(noFitTimeout + 200*time.Millisecond)
		noRoom(m, held, "cell-a") // its own room may be the one it gets
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		stops("web.e1")
		active(next)
		runsOn(m)
	})

	It("moves a stopped Machine under Auto, which stays off, without a live attempt", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("web.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(m, "1", nil)
		place(placeName)
		a := active(next)
		noFence(Default, "web.e1")
		Expect(a.Spec.Power).To(Equal(runtimev1alpha1.PowerOff), "the next range keeps the Machine's power")
		reflectOnto(nextName, reflection{host: host(2), state: runtimev1alpha1.InstanceStateStopped})
		st := expectMigration(m, computev1alpha1.ReasonSucceeded, "offline ("+lifecycle.StoppedMessage+")")
		Expect(st.LiveAttempts).To(BeZero())
	})

	It("moves a Machine whose VM terminated under Auto at once, without a live attempt", func() {
		m := moving(func(r *reflection) { r.state = runtimev1alpha1.InstanceStateTerminated })
		place(placeName)
		active(next)
		noFence(Default, "web.e1")
		_, st := migrationOf(Default, m)
		Expect(st.Mode).To(Equal(computev1alpha1.MigrationModeOffline))
		Expect(st.LiveAttempts).To(BeZero())
	})

	It("has succeeded, and leaves the rest to recovery, if the next range has to be recovered before the Machine runs", func() {
		m := released()
		letGrantGo("web.e1.eth0")
		active(next)
		annotate(m, strconv.FormatInt(next, 10))
		active(next + w + 1)
		st := expectMigration(m, computev1alpha1.ReasonSucceeded, "which is being recovered (Manual)")
		Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		Expect(fenceOf(Default, nextName).Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
	})

	It("does not start while the Machine is being recovered", func() {
		hold(testenv.StepFence("dnet"))
		m := newMachine()
		source("web.e1")
		annotate(m, "1")
		Eventually(func(g Gomega) { fenceOf(g, "web.e1") }).Should(Succeed())
		annotateMigrate(m, "1", nil)
		Consistently(func(g Gomega) { unasked(g, m) }).WithTimeout(time.Second).Should(Succeed())

		release()
		const recovered = 1 + w + 1
		active(recovered)
		annotateMigrate(m, strconv.FormatInt(recovered, 10), nil)
		expectMigration(m, computev1alpha1.ReasonBlocked, fmt.Sprintf("epoch %d is being recovered", recovered))
		unasked(Default, m)

		By("the recovered Machine running")
		source(fmt.Sprintf("web.e%d", recovered))
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
	})

	It("is Blocked for a class that never migrates, and if Live is asked of a grant that cannot go live or of a stopped Machine; that is cleared once nothing asks", func() {
		live := map[string]string{computev1alpha1.AnnotationMigrateMode: string(computev1alpha1.MigrationModeLive)}
		pinned := newMachineNamed("pin", "pinned")
		source("pin.e1")
		annotateMigrate(pinned, "1", nil)
		expectMigration(pinned, computev1alpha1.ReasonBlocked, "the class does not allow Offline")

		denied := newMachineNamed("deny", "small")
		source("deny.e1")
		annotateMigrate(denied, "1", live)
		expectMigration(denied, computev1alpha1.ReasonBlocked, "network attachment deny.e1.eth0 cannot be held from two hosts")

		off := newMachineNamed("off", "small", func(m *computev1alpha1.Machine) { m.Spec.Power = computev1alpha1.PowerOff })
		source("off.e1", func(r *reflection) { r.state = runtimev1alpha1.InstanceStateStopped })
		annotateMigrate(off, "1", live)
		expectMigration(off, computev1alpha1.ReasonBlocked, lifecycle.StoppedMessage)

		Consistently(func(g Gomega) {
			for _, m := range []*computev1alpha1.Machine{pinned, denied, off} {
				unasked(g, m)
			}
		}).WithTimeout(2 * time.Second).Should(Succeed())

		annotateMigrate(pinned, "", nil)
		Eventually(func(g Gomega) {
			c, _ := migrationOf(g, pinned)
			g.Expect(c).To(BeNil())
		}).Should(Succeed())
	})

	Describe("that its cell asks for, as it has no place for the Machine", func() {
		// asks has the cell of name say so, or take it back.
		asks := func(name string, asks bool) {
			GinkgoHelper()
			source(name, func(r *reflection) {
				if asks {
					r.conditions = []*metav1ac.ConditionApplyConfiguration{condition(name, runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ReasonNoPlaceInCell)}
				}
			})
		}
		// order waits until one of a and b prepares its move and the other one waits.
		order := func(a, b *computev1alpha1.Machine) (first, second *computev1alpha1.Machine) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				first, second = a, b
				if _, st := migrationOf(g, a); !computev1alpha1.MigrationActive(st) {
					first, second = b, a
				}
				c1, st := migrationOf(g, first)
				c2, _ := migrationOf(g, second)
				g.Expect(c1).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonPreparing)))
				g.Expect(st.Trigger).To(Equal(computev1alpha1.MigrationTriggerDrain))
				g.Expect(c2).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonQueued)))
				g.Expect(c2.Message).To(ContainSubstring("1 Machines of cell " + home.Name + " leave a draining host already, at most 1 at once"))
			}).Should(Succeed())
			return first, second
		}
		placeOf := func(m *computev1alpha1.Machine, epoch int64) *runtimev1alpha1.MachineInstance {
			GinkgoHelper()
			p := &runtimev1alpha1.MachineInstance{}
			Eventually(k8sClient.Get).WithArguments(ctx, key(fmt.Sprintf("%s.e%d", m.Name, epoch)), p).Should(Succeed())
			return p
		}

		It("is made for one Machine of a cell at a time, and the others wait", func() {
			a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
			asks("a.e1", true)
			asks("b.e1", true)
			first, second := order(a, b)
			asks(first.Name+".e1", false)
			expectMigration(first, computev1alpha1.ReasonRolledBack, "cancelled")
			expectMigration(second, computev1alpha1.ReasonPreparing, fmt.Sprintf("preparing epoch %d", held))
		})

		It("is given up soon if nothing takes the Machine, avoids that cell the next time, and lets the next Machine have its turn", func() {
			a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
			asks("a.e1", true)
			asks("b.e1", true)
			first, second := order(a, b)

			By("the scheduler of the other cell saying that no host has room")
			noRoom(first, held, "cell-a")
			st := expectMigration(first, computev1alpha1.ReasonRolledBack, "no place for the target: no host has room")
			Expect(st.EndTime.Sub(st.Unplaced.Since.Time)).To(BeNumerically("<", prepareTimeout))
			Expect(st.Unplaced.AvoidCells).To(Equal([]string{"cell-a"}))
			Expect(st.TargetTimedOut).To(BeFalse(), "an Auto attempt tries Live again before it goes offline")
			Expect(epochOf(Default, first)).To(Equal(int64(1)))
			gone(fmt.Sprintf("%s.e%d", first.Name, held), &runtimev1alpha1.MachineInstance{})

			By("the other Machine getting the slot")
			expectMigration(second, computev1alpha1.ReasonPreparing, "")
			Expect(placeOf(second, held).Spec.AvoidCells).To(BeEmpty())
			asks(second.Name+".e1", false)
			expectMigration(second, computev1alpha1.ReasonRolledBack, "cancelled")

			By("the first trying another cell")
			Expect(placeOf(first, held+1).Spec.AvoidCells).To(Equal([]string{"cell-a"}))
			noRoom(first, held+1, "cell-b")
			Eventually(func(g Gomega) {
				_, st := migrationOf(g, first)
				g.Expect(st.LastAttemptEpoch).To(Equal(held + 1))
				g.Expect(st.Unplaced.AvoidCells).To(Equal([]string{"cell-a", "cell-b"}))
			}).Should(Succeed())

			By("forgetting it once its cell has a place after all")
			asks(first.Name+".e1", false)
			Eventually(func(g Gomega) {
				_, st := migrationOf(g, first)
				g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
				g.Expect(st.Unplaced).To(BeNil())
			}).Should(Succeed())
		})

		It("is made for the Machines of two cells at the same time, though their hosts have one name", func() {
			a, b := newMachineNamed("a", "small"), newMachineNamed("b", "small")
			for _, m := range []*computev1alpha1.Machine{a, b} {
				placeOn(m.Name+".e1", testenv.CreateCell(ctx, k8sClient, m.Name+"-"+ns.Name, nil))
				asks(m.Name+".e1", true)
			}
			for _, m := range []*computev1alpha1.Machine{a, b} {
				st := expectMigration(m, computev1alpha1.ReasonPreparing, "")
				Expect(st.SourceHost).To(Equal(host(1)))
				Expect(st.Trigger).To(Equal(computev1alpha1.MigrationTriggerDrain))
			}
		})
	})

})
