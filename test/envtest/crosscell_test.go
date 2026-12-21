// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// setMigrationGroup makes h's MachineRuntime report group, and waits until
// the computelet labelled h's Host with it.
func setMigrationGroup(h *fakeHost, group string) {
	h.rt.SetMigrationGroup(group)
	Eventually(func(g Gomega) {
		host := &runtimev1alpha1.Host{}
		g.Expect(h.client.Get(context.Background(), client.ObjectKey{Name: h.name}, host)).To(Succeed())
		g.Expect(host.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelMigrationGroup, group))
	}).Should(Succeed())
}

// expectOfflineAt checks that m runs at epoch after an offline migration
// from the epoch from: the Migration condition says so and names epoch as
// the last attempt's; from is fenced for the migration; the new epoch booted
// fresh, never a live target (its instance never promoted, its grant
// published Active and never promoted); and the one usable holder of vol is
// m's machine on m's host.
func expectOfflineAt(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, from, epoch int64) {
	ctx := context.Background()
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: m.Namespace, Name: name} }
	Eventually(func(g Gomega) {
		c, st := migrationCondition(g, m)
		g.Expect(c.Message).To(HavePrefix("offline"))
		g.Expect(st.LastAttemptEpoch).To(Equal(epoch))
	}).Should(Succeed())
	expectFenced(m.Namespace, fmt.Sprintf("%s.e%d", m.Name, from), runtimev1alpha1.FenceReasonMigration, nil,
		"evpn", runtimev1alpha1.VolumePoolEnforcer(storage.Pool))
	at := fmt.Sprintf("%s.e%d", m.Name, epoch)
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(central.Get(ctx, key(at), inst)).To(Succeed())
	Expect(inst.Spec.Role).To(Equal(runtimev1alpha1.RoleActive))
	Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)).To(BeNil(), "a fresh boot is never promoted")
	va := &runtimev1alpha1.VolumeAttachment{}
	Expect(central.Get(ctx, key(at+".data"), va)).To(Succeed())
	Expect(va.Spec.Mode).To(Equal(runtimev1alpha1.GrantModeActive))
	Expect(va.Status.PromotedEpoch).To(BeZero(), "a grant published Active is never promoted")
	Eventually(func() ([]string, error) { return usableHolders(vol, hosts) }).Should(Equal([]string{m.Status.Host + "/" + string(m.UID)}))
	Eventually(storage.Backend.AttachmentIDs).Should(Equal([]string{string(va.UID)}))
}

var _ = Describe("migration across cells and offline", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	goldenHosts := func() []*fakeHost { return hosts }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "migration-far-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("moves a running Machine live into a second cell", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		either := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: "golden", Operator: metav1.LabelSelectorOpIn, Values: []string{goldenName, otherCell},
		}}}
		m := waitRunning(liveMachine(ns.Name, "far", "small", vol, either), 1)
		e1 := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("far.e1"), e1)).To(Succeed())
		Expect(e1.Spec.CellRef.Name).To(Equal(goldenName), "the second cell does not exist yet")
		source := hostNamed(hosts, m.Status.Host)

		By("starting a second cell, cell-b, with its broker and one host")
		hostB := startOtherCell(ctx)
		allHosts := func() []*fakeHost { return append(slices.Clone(hosts), hostB) }
		releaseAtEnd(m, vol, hostB.client, allHosts)
		violation := migrationHolds(vol, m, allHosts)

		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateCell: otherCell})
		m = waitMigrated(m, 2)
		Expect(m.Status.Host).To(Equal(hostB.name))
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Message).To(HavePrefix("live"))
			e2 := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("far.e2"), e2)).To(Succeed())
			g.Expect(e2.Spec.CellRef.Name).To(Equal(otherCell))
			g.Expect(e2.Spec.PreviousCellRef.Name).To(Equal(otherCell), "the cell hint")
			g.Expect(meta.IsStatusConditionTrue(e2.Status.Conditions, runtimev1alpha1.ConditionPromoted)).To(BeTrue())
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("far.e2.data"), va)).To(Succeed())
			g.Expect(va.Status.PromotedEpoch).To(Equal(va.Spec.Epoch))
		}).Should(Succeed())
		Expect(central.Get(ctx, key("far.e1"), &runtimev1alpha1.Fence{})).To(Satisfy(apierrors.IsNotFound), "no Fence on success")

		By("leaving one usable holder, on cell-b's host, once cell-a released the source")
		Eventually(func() ([]string, error) { return usableHolders(vol, allHosts()) }).Should(Equal([]string{hostB.name + "/" + string(m.UID)}))
		Eventually(golden.Get).WithArguments(ctx, key("far.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(func(g Gomega) { g.Expect(machineOn(g, source, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, hostB.client, allHosts())
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("falls back to an offline migration when the only free host is of another migration group", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "inc", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		source := hostNamed(hosts, m.Status.Host)
		other := otherHost(source)
		setMigrationGroup(other, "other-rack")
		DeferCleanup(setMigrationGroup, other, "fake")
		violation := migrationHolds(vol, m, goldenHosts)

		annotateMigrate(m, 1, nil)
		By("the live attempt finds no compatible host in time and rolls back")
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(st).NotTo(BeNil())
			g.Expect(st.TargetTimedOut).To(BeTrue())
			g.Expect(c.Message).To(ContainSubstring("no compatible target became Ready"))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		// A fresh read: the usable-disk monitor reads m while it runs.
		after := &computev1alpha1.Machine{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(m), after)).To(Succeed())
		Expect(after.Status.Epoch).To(Equal(int64(1)), "a rolled-back attempt leaves the Machine at its epoch")

		By("the next Auto attempt stops, fences and boots the Machine fresh, past the burned epoch")
		m = waitMigrated(m, 3)
		expectOfflineAt(m, vol, 1, 3)
		Expect(central.Get(ctx, key("inc.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "the burned target was deleted")
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 3, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("goes straight to an offline migration for a class that allows only Offline", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "offline-only"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{Modes: []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeOffline}},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "ofl", "offline-only", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		violation := migrationHolds(vol, m, goldenHosts)

		By("refusing Live, naming the class")
		expectLiveBlocked(m, "Live was asked for, but class offline-only does not allow Live")

		By("migrating it offline under Auto")
		annotateMigrate(m, 1, nil)
		m = waitMigrated(m, 2)
		expectOfflineAt(m, vol, 1, 2)
		Expect(m.Status.Migration.LiveAttempts).To(BeZero(), "no live attempt")
		Expect(m.Status.Migration.TargetTimedOut).To(BeFalse(), "no live attempt")
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("never moves a Machine with an EmptyDisk live: Live is Blocked, and Auto goes straight to an offline migration", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "scratch", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		violation := migrationHolds(vol, m, goldenHosts)

		By("refusing Live: the boot volume is an EmptyDisk, local to its host")
		annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
		Eventually(func(g Gomega) {
			c, st := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked))
			g.Expect(c.Message).To(ContainSubstring("Live was asked for, but volume boot is an EmptyDisk, local to host " + m.Status.Host))
			g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
		}).WithTimeout(migrationTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(got.Status.Host).To(Equal(m.Status.Host))
			g.Expect(central.Get(ctx, key("scratch.e2"), &runtimev1alpha1.MachineInstance{})).To(Satisfy(apierrors.IsNotFound), "no live target")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("migrating it offline under Auto, with no live attempt")
		annotateMigrate(m, 1, nil)
		m = waitMigrated(m, 2)
		expectOfflineAt(m, vol, 1, 2)
		Expect(m.Status.Migration.LiveAttempts).To(BeZero(), "no live attempt")
		Expect(m.Status.Migration.TargetTimedOut).To(BeFalse(), "no live attempt")
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("goes straight to an offline migration when a grant cannot be held from two hosts", func() {
		network.DenyLiveMigration(key("deny.e1.eth0"))
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "deny", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, goldenHosts)
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("deny.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(na.Status.LiveMigration).To(BeFalse())
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("deny.e1.data"), va)).To(Succeed())
			g.Expect(va.Status.LiveMigration).To(BeTrue(), "only the network grant refuses")
		}).Should(Succeed())
		violation := migrationHolds(vol, m, goldenHosts)

		By("refusing Live, naming the grant")
		expectLiveBlocked(m, "Live was asked for, but network attachment deny.e1.eth0 cannot be held from two hosts: its network provider does not support the transfer")

		By("migrating it offline under Auto")
		annotateMigrate(m, 1, nil)
		m = waitMigrated(m, 2)
		expectOfflineAt(m, vol, 1, 2)
		Expect(m.Status.Migration.LiveAttempts).To(BeZero(), "no live attempt")
		Expect(m.Status.Migration.TargetTimedOut).To(BeFalse(), "no live attempt")
		Expect(violation()).NotTo(HaveOccurred())

		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})
})

// expectLiveBlocked asks m, at epoch 1, to migrate Live and expects the
// attempt Blocked with message, and no live target.
func expectLiveBlocked(m *computev1alpha1.Machine, message string) {
	annotateMigrate(m, 1, map[string]string{computev1alpha1.AnnotationMigrateMode: "Live"})
	Eventually(func(g Gomega) {
		c, st := migrationCondition(g, m)
		g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonBlocked))
		g.Expect(c.Message).To(Equal(message))
		g.Expect(computev1alpha1.MigrationActive(st)).To(BeFalse())
	}).WithTimeout(migrationTimeout).Should(Succeed())
	Expect(central.Get(context.Background(), client.ObjectKey{Namespace: m.Namespace, Name: m.Name + ".e2"}, &runtimev1alpha1.MachineInstance{})).
		To(Satisfy(apierrors.IsNotFound), "no live target")
}
