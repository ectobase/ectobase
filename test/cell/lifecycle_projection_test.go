// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// What central changes on an assignment while its Machine runs (M5
// contracts, 2.3 and 2.5).
var _ = Describe("the execution of a delegated Machine follows its assignment", Ordered, ContinueOnFailure, func() {
	var cc *testenv.Cell
	BeforeAll(func() {
		cc = testenv.StartCell()
		cc.GrantAuthority(context.Background())
	})

	disk := func(epoch int64, name string) string { return fmt.Sprintf("web.e%d.%s", epoch, name) }
	uses := func(l *lab, m *labMachine, epoch int64, names ...string) {
		GinkgoHelper()
		var want []string
		for _, n := range names {
			want = append(want, disk(epoch, n))
		}
		Expect(l.vm(m, epoch).has).To(ConsistOf(want))
	}

	It("is powered off and on, at the same epoch", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		m := l.deliver(ctx)
		h := l.starts(ctx, m, 6)
		m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOff })
		l.settle(ctx)
		Expect(l.vm(m, 6).off).To(BeTrue())
		m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOn })
		l.settle(ctx)
		Expect(l.runs(m, 6)).To(Equal(h))
	})

	It("gets an added volume once that is Ready, and keeps it at the next epoch", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		l.starts(ctx, m, 6)
		data := m.plug(ctx, "data", "v2", "c-data", 20)
		l.settle(ctx)
		uses(l, m, 6, "disk", "eth0")
		Expect(m.volumesOf(ctx)).To(ConsistOf(types.UID("v1")))

		m.accept(ctx, data)
		l.settle(ctx)
		uses(l, m, 6, "disk", "eth0", "data")
		Expect(m.volumesOf(ctx)).To(ConsistOf(types.UID("v1"), types.UID("v2")))
		Expect(m.volumes.Usable("c-data.21")).To(BeTrue())

		l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
		l.starts(ctx, m, 7)
		l.settle(ctx)
		uses(l, m, 7, "disk", "eth0", "data")
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.9", "c-data.22"))
	})

	It("recovers without an added volume that is not Ready", func(ctx SpecContext) {
		l := newLab(ctx, cc, 2)
		m := l.deliver(ctx)
		l.starts(ctx, m, 6)
		data := m.plug(ctx, "data", "v2", "c-data", 20)
		l.asks(ctx, m, runtimev1alpha1.ReasonTerminated)
		l.starts(ctx, m, 7)
		uses(l, m, 7, "disk", "eth0")
		m.accept(ctx, data)
		l.settle(ctx)
		uses(l, m, 7, "disk", "eth0", "data")
	})

	// withdrawn: the volume v2 went from the record, the cell and the backend,
	// and never from the record while the backend had it.
	withdrawn := func(ctx context.Context, l *lab, m *labMachine, id string) {
		GinkgoHelper()
		l.until(ctx, "v2 is no longer recorded", func() bool {
			recorded := false
			for _, v := range m.volumesOf(ctx) {
				recorded = recorded || v == "v2"
			}
			held := false
			for _, a := range m.volumes.AttachmentIDs() {
				held = held || a == id
			}
			Expect(recorded || !held).To(BeTrue(), "the backend has %s, and the record has not", id)
			return !recorded
		})
		l.settle(ctx)
		Expect(m.volumeGrants(ctx)).To(HaveLen(1))
	}

	It("loses a removed volume: first the VM, then the backend, then the record", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		m := l.deliver(ctx)
		l.starts(ctx, m, 6)
		data := m.plug(ctx, "data", "v2", "c-data", 20)
		m.accept(ctx, data)
		l.settle(ctx)
		m.away[ssd] = true
		m.unplug(ctx, "data")
		l.settle(ctx)
		uses(l, m, 6, "disk", "eth0")
		Expect(m.volumesOf(ctx)).To(ContainElement(types.UID("v2")), "its pool has not released it")
		m.away[ssd] = false
		withdrawn(ctx, l, m, "c-data.21")
		Expect(l.runs(m, 6)).NotTo(BeNil(), "the VM ran on")

		By("the same name again, for the same volume with a new range")
		Expect(m.broker.Delete(ctx, data)).To(Succeed())
		_, err := m.volumes.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "c-data", VolumeId: "v2", Epoch: 20,
			EndsDelegation: &corev1alpha1.EndedDelegation{AssignmentUid: m.central, UpToEpoch: 20 + runtimev1alpha1.DelegatedEpochs}})
		Expect(err).NotTo(HaveOccurred())
		m.accept(ctx, m.plug(ctx, "data", "v2", "c-data-again", 2000))
		l.settle(ctx)
		uses(l, m, 6, "disk", "eth0", "data")
		Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8", "c-data-again.2001"))
	})

	// A swap: the name stands for another volume from one write to the next. A
	// guest that runs is unplugged and gets the new one. One that is off keeps the
	// name, so that it never starts without the disk.
	DescribeTable("gets another volume under a name it has",
		func(ctx SpecContext, off bool) {
			l := newLab(ctx, cc, 1)
			m := l.deliver(ctx)
			l.starts(ctx, m, 6)
			data := m.plug(ctx, "data", "v2", "c-data", 20)
			m.accept(ctx, data)
			l.settle(ctx)
			if off {
				m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOff })
				l.settle(ctx)
				Expect(l.vm(m, 6).off).To(BeTrue())
			}
			Expect(m.broker.Delete(ctx, data)).To(Succeed())
			m.addVolume(ctx, "v3", "c-other", 40)
			next := &runtimev1alpha1.VolumeAttachment{ObjectMeta: *data.ObjectMeta.DeepCopy(), Spec: *data.Spec.DeepCopy()}
			next.UID, next.ResourceVersion, next.CreationTimestamp, next.ManagedFields = "", "", metav1.Time{}, nil
			next.Labels[runtimev1alpha1.LabelCentralUID], next.Labels[storagev1alpha1.LabelVolumeUID] = "c-other", "v3"
			next.Spec.VolumeRef.Name, next.Spec.Epoch, next.Spec.Delegation = "web-other", 40, &runtimev1alpha1.EpochDelegation{UpToEpoch: 40 + runtimev1alpha1.DelegatedEpochs}
			Expect(m.broker.Create(ctx, next)).To(Succeed())
			m.accept(ctx, next)
			if off {
				m.wants(ctx, func(s *runtimev1alpha1.MachineInstanceSpec) { s.Power = runtimev1alpha1.PowerOn })
				l.until(ctx, "it runs again", func() bool { return l.runs(m, 6) != nil })
				uses(l, m, 6, "disk", "eth0", "data")
			}
			l.settle(ctx)
			uses(l, m, 6, "disk", "eth0", "data")
			Expect(m.volumesOf(ctx)).To(ConsistOf(types.UID("v1"), types.UID("v3")))
			Expect(m.volumes.AttachmentIDs()).To(ConsistOf("c-disk.8", "c-other.41"))
		},
		Entry("while its guest runs", false),
		Entry("while it is off", true),
	)

	It("releases a removed volume whose grant was never made", func(ctx SpecContext) {
		l := newLab(ctx, cc, 1)
		m := l.deliver(ctx)
		l.starts(ctx, m, 6)
		data := m.plug(ctx, "data", "v2", "c-data", 20)
		m.accept(ctx, data)
		recorded := false
		l.late = func(verb string, obj client.Object) {
			if i, ok := obj.(*runtimev1alpha1.MachineInstance); ok && verb == "update status" && len(i.Status.Execution.Subjects.Volumes) == 2 {
				recorded = true
			}
		}
		l.dies = func(int) bool { return recorded }
		l.until(ctx, "v2 is recorded", func() bool { return recorded })
		l.late, l.dies = nil, nil
		Expect(m.volumeGrants(ctx)).To(HaveLen(1))
		m.unplug(ctx, "data")
		withdrawn(ctx, l, m, "c-data.21")
		unpublished := m.volumes.Unpublished("c-data.21")
		Expect(unpublished).To(BeTrue(), "the backend heard of the release")
	})

	It("goes on after a change of the leader at any write", func(ctx SpecContext) {
		change := func(dies func(int) bool) int {
			l := newLab(ctx, cc, 1)
			m := l.deliver(ctx)
			l.starts(ctx, m, 6)
			l.writes, l.dies = 0, dies
			m.accept(ctx, m.plug(ctx, "data", "v2", "c-data", 20))
			l.settle(ctx)
			uses(l, m, 6, "disk", "eth0", "data")
			m.unplug(ctx, "data")
			withdrawn(ctx, l, m, "c-data.21")
			uses(l, m, 6, "disk", "eth0")
			Expect(m.answers).To(BeEmpty())
			return l.writes
		}
		Expect(change(nil)).To(BeNumerically(">", 5))
		everyWrite(change)
	})
})
