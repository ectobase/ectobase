// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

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
		i := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 3, CellRef: &runtimev1alpha1.CellObjectReference{Name: cell}},
			Status: runtimev1alpha1.MachineInstanceStatus{Host: "host-a"}}
		for _, f := range change {
			f(i)
		}
		return i
	}
	held := func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Conditions = cond(runtimev1alpha1.ConditionRecoveryRequested, runtimev1alpha1.ReasonHostsLost, metav1.ConditionFalse)
	}
	unplaced := func(i *runtimev1alpha1.MachineInstance) { i.Status.Host = "" }
	assigned := func(i *runtimev1alpha1.MachineInstance) {
		i.Spec.Role = runtimev1alpha1.RoleAssignment
		i.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 7, HostRef: &runtimev1alpha1.HostReference{Name: "host-a"}}
	}
	heldThere := func(i *runtimev1alpha1.MachineInstance) {
		i.Status.Conditions = cond(runtimev1alpha1.ConditionLocalRecovery, runtimev1alpha1.ReasonHostsLost, metav1.ConditionFalse)
	}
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
		"a value while it runs":                {value: "a", inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3}},
		"another value":                        {value: "b", seen: "a", inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "b", Epoch: 3}},
		"no instance":                          {value: "a", want: &computev1alpha1.MachineReschedule{Value: "a"}},
		"no host yet":                          {value: "a", inst: inst(unplaced), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a"}},
		"an assignment's execution":            {value: "a", inst: inst(assigned), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"held back, as the Machine shows":      {value: "a", shows: shown, inst: inst(held), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3, WhileHeld: true}},
		"held back by the cell that recovers":  {value: "a", shows: shown, inst: inst(assigned, heldThere), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7, WhileHeld: true}},
		"held back, which nobody was told yet": {value: "a", inst: inst(held), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3}},
		"on a drained host, without room":      {value: "a", shows: shown, inst: inst(assigned, noRoom), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 7}},
		"no longer held back":                  {value: "a", shows: shown, inst: inst(), cell: connected, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3}},
		"its cell is away":                     {value: "a", shows: shown, inst: inst(held), cell: away, want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3}},
		"its cell is gone":                     {value: "a", shows: shown, inst: inst(held), want: &computev1alpha1.MachineReschedule{Value: "a", Epoch: 3}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			m := &computev1alpha1.Machine{Status: computev1alpha1.MachineStatus{Epoch: 3, Conditions: tt.shows}}
			if tt.value != "" {
				m.Annotations = map[string]string{computev1alpha1.AnnotationReschedule: tt.value}
			}
			if tt.seen != "" {
				m.Status.Reschedule = &computev1alpha1.MachineReschedule{Value: tt.seen, Epoch: 3}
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
				next.Spec.Epoch++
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
	recorded := func(g Gomega, m *computev1alpha1.Machine) *computev1alpha1.MachineReschedule {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		return got.Status.Reschedule
	}
	ordered := func(g Gomega, name string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		return inst.Labels[runtimev1alpha1.LabelEndHostGeneration]
	}
	// moved plays the cells while m moves offline from epoch, which runs on host(1), to
	// the next one.
	moved := func(m *computev1alpha1.Machine, from, to string, epoch int64) {
		GinkgoHelper()
		place(to)
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		stops(from)
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(epoch)) }).Should(Succeed())
		noFence(Default, from)
		reflectOnto(to, reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning, live: true, group: "g1", addresses: []string{hostAddress}})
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

	It("moves a Machine that runs as planned, once for each value, and fences nothing", func() {
		m := newMachine("offline")
		source("web.e1")
		reschedule(m, "a")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 1}))
		moved(m, "web.e1", "web.e2", 2)

		reschedule(m, "a")
		staysAt(m, 2)

		reschedule(m, "b")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "b", Epoch: 2}))
		moved(m, "web.e2", "web.e3", 3)
	})

	It("asks for nothing with a value that the Machine was created with", func() {
		m := newMachineNamed("web", "offline", func(m *computev1alpha1.Machine) {
			m.Annotations = map[string]string{computev1alpha1.AnnotationReschedule: "a"}
		})
		Expect(recorded(Default, m)).To(Equal(&computev1alpha1.MachineReschedule{Value: "a"}))
		source("web.e1")
		staysAt(m, 1)
	})

	It("is used up by the move that goes on already", func() {
		m := newMachine("offline")
		source("web.e1")
		annotateMigrate(m, "1", nil)
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		reschedule(m, "a")
		Eventually(recorded).WithArguments(m).Should(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 1}))
		moved(m, "web.e1", "web.e2", 2)
		staysAt(m, 2)
	})

	It("does not become the order to cut off the host once too many hosts are lost, but a new value does", func() {
		hostwatchHeld.Store(true)
		m := newMachine("offline")
		source("web.e1")
		reschedule(m, "a")
		expectMigration(m, computev1alpha1.ReasonPreparing, "")
		heldBack("web.e1")
		waits := func(g Gomega) {
			c := recoveryOf(g, m)
			g.Expect(c).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
			g.Expect(c.Message).To(ContainSubstring(`its value "a" does not, as it was set before that`))
			g.Expect(recorded(g, m).WhileHeld).To(BeFalse())
			g.Expect(ordered(g, "web.e1")).To(BeEmpty())
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}
		Eventually(waits).Should(Succeed())
		reschedule(m, "a")
		Consistently(waits).WithTimeout(2 * time.Second).Should(Succeed())

		reschedule(m, "b")
		Eventually(func(g Gomega) {
			g.Expect(ordered(g, "web.e1")).To(Equal("x"), "the end of the host's generation is the go-ahead")
			g.Expect(recoveryOf(g, m).Message).To(ContainSubstring("to end generation x of its lost host " + host(1)))
		}).Should(Succeed())
		Expect(recorded(Default, m)).To(Equal(&computev1alpha1.MachineReschedule{Value: "b", Epoch: 1, WhileHeld: true}))
		Consistently(func(g Gomega) {
			noFence(g, "web.e1")
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
		}).WithTimeout(time.Second).Should(Succeed(), "the cell ends the generation first, and asks then")

		hostwatchHeld.Store(false)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.EndedHostGeneration).To(Equal("x"))
		}).Should(Succeed())
		requestRecoveryOn("web.e1", host(1), hostAddress)
		Eventually(func(g Gomega) {
			f := fenceOf(g, "web.e1")
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.LostHosts).To(HaveLen(1))
			g.Expect(epochOf(g, m)).To(Equal(int64(3)), "epoch 2 was the attempt's")
		}).Should(Succeed())
	})

	It("takes the go-ahead back when the host returns first", func() {
		hostwatchHeld.Store(true)
		m := newMachine("offline")
		source("web.e1")
		heldBack("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
		}).Should(Succeed())
		reschedule(m, "a")
		Eventually(func(g Gomega) { g.Expect(ordered(g, "web.e1")).To(Equal("x")) }).Should(Succeed())
		source("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(ordered(g, "web.e1")).To(BeEmpty())
			g.Expect(recoveryOf(g, m)).To(Or(BeNil(), HaveValue(HaveField("Status", metav1.ConditionTrue))))
		}).Should(Succeed())
		noFence(Default, "web.e1")
		expectMigration(m, computev1alpha1.ReasonPreparing, "") // it still asks for a new place
		Expect(recorded(Default, m)).To(Equal(&computev1alpha1.MachineReschedule{Value: "a", Epoch: 1}))

		By("the host being lost again, with too many others")
		heldBack("web.e1")
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m)).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonHostsLost)))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(ordered(g, "web.e1")).To(BeEmpty())
			g.Expect(recorded(g, m).WhileHeld).To(BeFalse())
		}).WithTimeout(2*time.Second).Should(Succeed(), "that takes a new value")
	})
})
