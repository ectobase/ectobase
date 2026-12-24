// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A deleted Machine ends as an offline move does, without a next epoch: its
// guest stops, its epoch is released, its hosts let go of what they had, and the
// Machine goes. Nothing is fenced, and nobody but central deletes anything.
var _ = Describe("the deletion of a Machine", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "deletion-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// writers fails while more than one host has a client that can write to vol,
	// the only volume staged on the hosts.
	writers := func(vol *storagev1alpha1.Volume) func() error {
		return func() error {
			var can []string
			for _, h := range hosts {
				for _, id := range h.volumePlugin.AttachmentIDs() {
					if storage.Backend.CanWrite(h.volumePlugin.Client(id)) {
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
	// expectGone waits until nothing is left of m, whose epochs are those up to
	// epoch, in central, in the cell and on the hosts.
	expectGone := func(m *computev1alpha1.Machine, epoch int64) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), &computev1alpha1.Machine{})).To(Satisfy(apierrors.IsNotFound))
			for e := int64(1); e <= epoch; e++ {
				at := client.ObjectKey{Namespace: ns.Name, Name: fmt.Sprintf("%s.e%d", m.Name, e)}
				for _, c := range []client.Client{central, golden} {
					g.Expect(c.Get(ctx, at, &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound))
					g.Expect(c.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: at.Name + ".data"}, &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
					g.Expect(c.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: at.Name + ".eth0"}, &runtimev1alpha1.NetworkAttachment{})).To(Satisfy(apierrors.IsNotFound))
				}
			}
			for _, h := range hosts {
				g.Expect(machineOn(g, h, m)).To(BeFalse(), h.name)
				g.Expect(h.volumePlugin.AttachmentIDs()).To(BeEmpty(), h.name)
			}
		}).WithTimeout(migrationTimeout).Should(Succeed())
	}

	It("waits for the guest to stop, and shows that", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "stopped", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		h := hostNamed(hosts, m.Status.Host)
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "stopped.e1"}, inst)).To(Succeed())
		stop := h.rt.HoldCall("UpdatePower", string(inst.UID))
		DeferCleanup(stop)

		Expect(central.Delete(ctx, m)).To(Succeed())
		stopping := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Release).To(BeNil())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonStopping))
			g.Expect(c.Message).To(ContainSubstring(h.name))
			g.Expect(machineOn(g, h, m)).To(BeTrue())
		}
		Eventually(stopping).Should(Succeed())
		Consistently(stopping).WithTimeout(3 * time.Second).Should(Succeed())

		stop()
		expectGone(m, 1)
		expectNothingFenced(m, vol, 1)
		deleteVolume(vol)
	})

	// A live migration has the say about the guest, so its deletion waits for
	// nothing: the guest ends where it is. Nothing is left behind all the same.
	DescribeTable("ends a live migration in progress with everything it has",
		func(hold func(source, target *fakeHost), epoch int64) {
			vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
			m := waitRunning(liveMachine(ns.Name, "moving", "small", vol, goldenOnly), 1)
			releaseAtEnd(m, vol, golden, goldenHosts)
			source := hostNamed(hosts, m.Status.Host)
			target := otherHost(source)
			held, wrote := migrationHolds(vol, m, goldenHosts), watchInvariant(writers(vol))
			hold(source, target)
			annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
			Eventually(func(g Gomega) {
				_, st := migrationCondition(g, m)
				g.Expect(st).NotTo(BeNil())
				g.Expect(st.HandedOff).NotTo(BeEmpty())
				got := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				g.Expect(got.Status.Epoch).To(Equal(epoch))
				g.Expect(computev1alpha1.MigrationActive(got.Status.Migration)).To(BeTrue())
				g.Expect(machineOn(g, target, m)).To(BeTrue())
				if epoch == 2 {
					running, err := runningCopies(m, []*fakeHost{target})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(running).To(HaveLen(1), "the guest runs on the target")
				}
			}).WithTimeout(migrationTimeout).Should(Succeed())

			Expect(central.Delete(ctx, m)).To(Succeed())
			expectGone(m, 2)
			Expect(held()).NotTo(HaveOccurred())
			Expect(wrote()).NotTo(HaveOccurred())
			expectNothingFenced(m, vol, 2)
			deleteVolume(vol)
		},
		Entry("before the switchover", func(source, _ *fakeHost) {
			source.rt.SetMigrationHook(func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return fake.MigrationNeverFinishes })
			DeferCleanup(source.rt.SetMigrationHook, (func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome)(nil))
		}, int64(1)),
		Entry("after the switchover, before the target answered that it was promoted", func(_, target *fakeHost) {
			target.rt.DropAnswers("Promote", 1000)
			DeferCleanup(func() { target.rt.DropAnswers("Promote", -target.rt.AnswersToDrop("Promote")) })
		}, int64(2)),
	)
})
