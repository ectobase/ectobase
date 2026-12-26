// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestRescheduleOf: a new value is recorded with the epoch that has a host, and as a
// go-ahead only if the Machine showed that its recovery is held back, and central still
// sees it.
func TestRescheduleOf(t *testing.T) {
	const cell = "cell-a"
	cond := func(kind, reason string, status metav1.ConditionStatus) []metav1.Condition {
		return []metav1.Condition{{Type: kind, Status: status, Reason: reason}}
	}
	connected := &computev1alpha1.ComputeCell{Status: computev1alpha1.ComputeCellStatus{Conditions: cond(computev1alpha1.ConditionConnected, "x", metav1.ConditionTrue)}}
	away := &computev1alpha1.ComputeCell{Status: computev1alpha1.ComputeCellStatus{Conditions: cond(computev1alpha1.ConditionConnected, "x", metav1.ConditionFalse)}}
	inst := func(change ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		i := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleAssignment, Epoch: 3, CellRef: &runtimev1alpha1.CellObjectReference{Name: cell}},
			Status: runtimev1alpha1.MachineInstanceStatus{Host: "host-a",
				Execution: &runtimev1alpha1.InstanceExecution{Epoch: 7, HostRef: &runtimev1alpha1.HostReference{Name: "host-a"}}}}
		for _, f := range change {
			f(i)
		}
		return i
	}
	held := func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Conditions = cond(runtimev1alpha1.ConditionLocalRecovery, runtimev1alpha1.ReasonHostsLost, metav1.ConditionFalse)
	}
	unplaced := func(i *runtimev1alpha1.MachineInstance) { i.Status.Execution.HostRef = nil }
	nothing := func(i *runtimev1alpha1.MachineInstance) { i.Status.Execution = nil }
	noRoom := func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Conditions = cond(runtimev1alpha1.ConditionLocalRecovery, runtimev1alpha1.ReasonNoPlaceInCell, metav1.ConditionFalse)
	}
	shown := cond(computev1alpha1.ConditionRecovery, computev1alpha1.ReasonHostsLost, metav1.ConditionFalse)
	for name, tt := range map[string]struct {
		value, seen string
		shows       []metav1.Condition
		inst        *runtimev1alpha1.MachineInstance
		cell        *computev1alpha1.ComputeCell
		want        *computev1alpha1.MachineReschedule
	}{
		"no annotation":                        {inst: inst(), cell: connected},
		"a value that was seen":                {value: "a", seen: "a", inst: inst(), cell: connected},
		"a value while it runs":                {value: "a", inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"another value":                        {value: "b", seen: "a", inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "b", Epoch: 7}},
		"no instance":                          {value: "a", want: &computev1alpha1.MachineReschedule{Value: "a"}},
		"no host yet":                          {value: "a", inst: inst(unplaced), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a"}},
		"nothing said yet":                     {value: "a", inst: inst(nothing), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a"}},
		"held back, as the Machine shows":      {value: "a", shows: shown, inst: inst(held), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7, WhileHeld: true}},
		"held back, which nobody was told yet": {value: "a", inst: inst(held), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"on a drained host, without room":      {value: "a", shows: shown, inst: inst(noRoom), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"no longer held back":                  {value: "a", shows: shown, inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"its cell is away":                     {value: "a", shows: shown, inst: inst(held), cell: away, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"its cell is gone":                     {value: "a", shows: shown, inst: inst(held), want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			m := &computev1alpha1.Machine{Status: computev1alpha1.MachineStatus{Epoch: 3, Conditions: tt.shows}}
			if tt.value != "" {
				m.Annotations = map[string]string{computev1alpha1.AnnotationReschedule: tt.value}
			}
			if tt.seen != "" {
				m.Status.Reschedule = &computev1alpha1.MachineReschedule{Value: tt.seen, Epoch: 7}
			}
			got := lifecycle.RescheduleOf(m, tt.inst, tt.cell)
			g.Expect(got).To(Equal(tt.want))
			if got == nil {
				return
			}
			m.Status.Reschedule = got
			g.Expect(lifecycle.RescheduleAsked(m, tt.inst)).To(Equal(got.Epoch != 0), "it asks from then on, unless nothing runs")
			g.Expect(lifecycle.GoAhead(m, tt.inst)).To(Equal(got.WhileHeld))
			g.Expect(lifecycle.RescheduleOf(m, tt.inst, tt.cell)).To(BeNil(), "it is recorded once")
			if got.WhileHeld {
				back := tt.inst.DeepCopy()
				back.Status.Conditions = nil
				over := lifecycle.RescheduleOf(m, back, tt.cell)
				g.Expect(over).To(Equal(&computev1alpha1.MachineReschedule{Value: got.Value, Epoch: got.Epoch}), "the go-ahead is over with what it was for")
				later := m.DeepCopy()
				later.Status.Reschedule = over
				g.Expect(lifecycle.RescheduleOf(later, back, tt.cell)).To(BeNil())
				g.Expect(lifecycle.GoAhead(later, tt.inst)).To(BeFalse(), "it is none for the next loss")
			}
			if tt.inst != nil {
				next := tt.inst.DeepCopy()
				if next.Status.Execution != nil {
					next.Status.Execution.Epoch++
				}
				g.Expect(lifecycle.RescheduleAsked(m, next)).To(BeFalse(), "it is used up, whatever moved the epoch")
			}
			delete(m.Annotations, computev1alpha1.AnnotationReschedule)
			g.Expect(lifecycle.RescheduleAsked(m, tt.inst)).To(BeFalse(), "it was taken back")
		})
	}
}

// reschedule sets the reschedule annotation of m.
func reschedule(m *computev1alpha1.Machine, value string) {
	GinkgoHelper()
	Eventually(func() error {
		got := &computev1alpha1.Machine{}
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got); err != nil {
			return err
		}
		metav1.SetMetaDataAnnotation(&got.ObjectMeta, computev1alpha1.AnnotationReschedule, value)
		return k8sClient.Update(ctx, got)
	}).Should(Succeed())
}

var _ = Describe("the reschedule annotation", func() {
	const held, next = 1 + w + 1, 1 + w + 2
	recorded := func(g Gomega, m *computev1alpha1.Machine) *computev1alpha1.MachineReschedule {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		return got.Status.Reschedule
	}
	// runs has web's first run of the range of epoch on host(1), which its cell lists as
	// alive: central moves none whose host its cell does not list.
	runs := func(epoch int64) {
		GinkgoHelper()
		lists(atHome(), 1, false)
		asBroker(fmt.Sprintf("web.e%d", epoch), onHost(epoch+1, 1))
	}
	// moved plays the cells while web moves offline from the range of epoch, whose run on
	// host(1) is the first one, to the next range, whose first run is on host(1) again.
	moved := func(m *computev1alpha1.Machine, epoch int64) {
		GinkgoHelper()
		from := fmt.Sprintf("web.e%d", epoch)
		place(fmt.Sprintf("web.e%d", epoch+w+1))
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		toldToStop(from)
		asBroker(from, onHost(epoch+1, 1, readyNow(from)).WithState(runtimev1alpha1.InstanceStateStopped))
		to := epoch + w + 2
		active(to)
		noFence(Default, from)
		Expect(epochOf(Default, m)).To(Equal(to))
		asBroker(fmt.Sprintf("web.e%d", to), onHost(to+1, 1))
		expectMigration(m, computev1alpha1.ReasonSucceeded, "")
	}
	staysAt := func(m *computev1alpha1.Machine, epoch int64) {
		GinkgoHelper()
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(epoch))
			_, st := migrationOf(g, m)
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse(), "no other attempt")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	}
	isHeld := func(g Gomega, m *computev1alpha1.Machine) {
		g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
	}

	It("moves a Machine that runs as planned, once for each value, and fences nothing", func() {
		m := newMachine()
		runs(1)
		reschedule(m, "a")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 2}))
		moved(m, 1)

		reschedule(m, "a")
		staysAt(m, next)

		reschedule(m, "b")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "b", Epoch: next + 1}))
		moved(m, next)
	})

	It("asks for nothing with a value that the Machine was created with", func() {
		m := newMachineNamed("web", "small", func(m *computev1alpha1.Machine) {
			m.Annotations = map[string]string{computev1alpha1.AnnotationReschedule: "a"}
		})
		Expect(recorded(Default, m)).To(Equal(&computev1alpha1.MachineReschedule{Value: "a"}))
		asBroker("web.e1", onHost(2, 1))
		staysAt(m, 1)
	})

	It("is used up by the move that goes on already", func() {
		m := newMachine()
		asBroker("web.e1", onHost(2, 1))
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		reschedule(m, "a")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 2}))
		moved(m, 1)
		staysAt(m, next)
	})

	It("does not become the order to cut the VM off once too many hosts are lost, but a new value does", func() {
		m := newMachine()
		runs(1)
		reschedule(m, "a")
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		lists(home, 1, true)
		asBroker("web.e1", onHost(2, 1, heldBack()))
		waits := func(g Gomega) {
			isHeld(g, m)
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring(`its value "a" does not, as it was set before that`))
			g.Expect(recorded(g, m).WhileHeld).To(BeFalse())
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(waits).Should(Succeed())
		reschedule(m, "a")
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		reschedule(m, "b")
		active(next) // the epoch before was the attempt's
		f := fenceOf(Default, "web.e1")
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
		Expect(f.Spec.HostExclusionRequired).To(BeTrue())
	})

	It("cuts off only the Machine that has it, and the others of that host wait on", func() {
		m, other := newMachine(), newMachineNamed("db", "small")
		lists(atHome(), 1, true)
		asBroker("web.e1", onHost(2, 1, heldBack()))
		asBroker("db.e1", onHost(2, 1, heldBack()))
		Eventually(isHeld).WithArguments(m).Should(Succeed())
		Eventually(isHeld).WithArguments(other).Should(Succeed())
		reschedule(m, "a")
		active(held)
		Consistently(func(g Gomega) {
			isHeld(g, other)
			noFence(g, "db.e1")
			g.Expect(epochOf(g, other)).To(Equal(int64(1)))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("is no go-ahead while the cell does not answer: its host may be back, and be lost again later", func() {
		m := newMachine()
		cc := testenv.CreateCell(ctx, k8sClient, "away-"+ns.Name, nil, hostRange())
		placeOn("web.e1", cc)
		lost := func() {
			GinkgoHelper()
			lists(cc, 1, true)
			asBroker("web.e1", onHost(2, 1, heldBack()))
			Eventually(isHeld).WithArguments(m).Should(Succeed())
		}
		waits := func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(recorded(g, m)).To(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 2}))
		}
		lost()
		reschedule(m, "a")
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(time.Second).Should(Succeed())

		By("the host being back")
		lists(cc, 1, false)
		asBroker("web.e1", onHost(2, 1))
		Eventually(func(g Gomega) { g.Expect(recoveryOf(g, m).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
		expectMigration(m, computev1alpha1.ReasonPreparing, "") // it still asks for a new place

		By("the host being lost again, with too many others")
		lost()
		Consistently(waits).WithTimeout(2*time.Second).Should(Succeed(), "that takes a new value")
	})
})
