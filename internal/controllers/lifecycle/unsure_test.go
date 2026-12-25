// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The host of an epoch that was given up let go of a volume, and does not know whether
// every write arrived. Its provider, which the specs play here, says so of the old grant,
// and nothing but a Fence lifts that. Central makes it, whatever ended the epoch.
var _ = Describe("lifecycle controller: a source that is not sure of its last writes", func() {
	const pool, enforcer = "upool", runtimev1alpha1.VolumePoolEnforcerPrefix + "upool"

	// disk is web's old volume grant, held by its provider.
	disk := func(g Gomega) *runtimev1alpha1.VolumeAttachment {
		va := &runtimev1alpha1.VolumeAttachment{}
		g.Expect(k8sClient.Get(ctx, key("web.e1.disk"), va)).To(Succeed())
		return va
	}
	// says has the provider say of the old grant why it is held.
	says := func(reason string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			va := disk(g)
			g.Expect(va.DeletionTimestamp).NotTo(BeNil())
			meta.SetStatusCondition(&va.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: "its answer"})
			g.Expect(k8sClient.Status().Update(ctx, va)).To(Succeed())
		}).Should(Succeed())
	}
	// running is web, which runs on host(1) with a disk of the pool.
	running := func() *computev1alpha1.Machine {
		GinkgoHelper()
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-disk"},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(vol.Name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		m := newMachineNamed("web", "offline", func(m *computev1alpha1.Machine) {
			m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: "disk", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}}
		})
		Eventually(func(g Gomega) {
			va := disk(g)
			controllerutil.AddFinalizer(va, storagev1alpha1.FinalizerVolumeProvider)
			g.Expect(k8sClient.Update(ctx, va)).To(Succeed())
		}).Should(Succeed())
		source("web.e1")
		return m
	}
	// moving is running, but web moves offline and its guest has stopped on host(1), which
	// has yet to say how it let go of the disk.
	moving := func() *computev1alpha1.Machine {
		GinkgoHelper()
		m := running()
		annotateMigrate(m, "1", nil)
		place("web.e2")
		expectMigration(m, computev1alpha1.ReasonStopping, "")
		stops("web.e1")
		says(runtimev1alpha1.ReasonReleaseRequired)
		return m
	}
	// waits checks that the next epoch only holds its place, and has nothing that it could write to.
	waits := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(1)))
			next := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), next)).To(Succeed())
			g.Expect(next.Spec.Reservation).NotTo(BeNil())
			g.Expect(k8sClient.Get(ctx, key("web.e2.disk"), &runtimev1alpha1.VolumeAttachment{})).To(Satisfy(apierrors.IsNotFound))
		}).WithTimeout(2 * time.Second).Should(Succeed())
	}
	answers := func(f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			var others []runtimev1alpha1.FenceEnforcerStatus
			for _, e := range f.Status.Enforcers {
				if e.Name != enforcer {
					others = append(others, e)
				}
			}
			f.Status.Enforcers = append(others, runtimev1alpha1.FenceEnforcerStatus{Name: enforcer, Phase: phase, Message: "its answer", ObservedGeneration: f.Generation})
			g.Expect(upool.Status().Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}
	// cutOff has the host say that it is not sure, and the Fence that follows take effect.
	cutOff := func(m *computev1alpha1.Machine) {
		GinkgoHelper()
		waits(m)
		noFence(Default, "web.e1")

		By("the host letting go of the disk")
		says(runtimev1alpha1.ReasonReleaseUnsure)
		var f *runtimev1alpha1.Fence
		Eventually(func(g Gomega) { f = fenceOf(g, "web.e1") }).Should(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonReleaseUnsure))
		Expect(f.Spec.HostAddresses).To(BeEmpty(), "its host is alive")
		Expect(f.Spec.HostExclusionRequired).To(BeFalse())
		Expect(f.Spec.Volumes).To(HaveLen(1))

		By("the backend refusing the Fence first")
		answers(f, runtimev1alpha1.FenceEnforcerFailed)
		waits(m)
		answers(f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, disk(Default), storagev1alpha1.FinalizerVolumeProvider)).To(Succeed())
	}

	// warned waits for the event that says what may be missing.
	warned := func(says string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(ns.Name))).To(Succeed())
			g.Expect(events.Items).To(ContainElement(And(HaveField("Type", corev1.EventTypeWarning), HaveField("Reason", runtimev1alpha1.ReasonReleaseUnsure),
				HaveField("Message", ContainSubstring(says)))))
		}).Should(Succeed())
	}
	// fenced has the host say that it is not sure, and the Fence that follows take effect.
	fenced := func() {
		GinkgoHelper()
		says(runtimev1alpha1.ReasonReleaseRequired)
		Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed())
		says(runtimev1alpha1.ReasonReleaseUnsure)
		var f *runtimev1alpha1.Fence
		Eventually(func(g Gomega) { f = fenceOf(g, "web.e1") }).Should(Succeed())
		Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonReleaseUnsure))
		answers(f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, disk(Default), storagev1alpha1.FinalizerVolumeProvider)).To(Succeed())
	}

	It("is cut off after a VM that ended by itself, which then starts again and says what may be missing", func() {
		m := running()
		requestRecoveryFor("web.e1", host(1), runtimev1alpha1.ReasonTerminated, hostAddress)
		Eventually(func(g Gomega) { releaseOf(g, m) }).Should(Succeed())
		fenced()
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2))) }).Should(Succeed())
		Expect(recoveryOf(Default, m).Message).To(ContainSubstring(lifecycle.CutOffMessage(host(1))))
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		Eventually(func(g Gomega) {
			g.Expect(recoveryOf(g, m)).To(HaveValue(And(HaveField("Status", metav1.ConditionTrue), HaveField("Message", ContainSubstring("may be missing")))))
		}).Should(Succeed())
		warned(lifecycle.CutOffMessage(host(1)))
	})

	It("is cut off for a Machine that is deleted, which goes, and its volume stays", func() {
		m := running()
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		stops("web.e1")
		fenced()
		gone("web", m)
		gone("web.e1.disk", &runtimev1alpha1.VolumeAttachment{})
		Expect(k8sClient.Get(ctx, key("web-disk"), &storagev1alpha1.Volume{})).To(Succeed())
		warned(lifecycle.CutOffForGoodMessage(host(1)))
	})

	It("is cut off once its host let go of everything, and the Machine starts at its place and says what may be missing", func() {
		m := moving()
		cutOff(m)
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the attempt's target") }).Should(Succeed())
		reflectOnto("web.e2", reflection{host: host(2), state: runtimev1alpha1.InstanceStateRunning})
		expectMigration(m, computev1alpha1.ReasonSucceeded, lifecycle.CutOffMessage(host(1)))
		warned(lifecycle.CutOffMessage(host(1)))
	})

	It("is cut off too when its place is lost meanwhile, and the Machine gets another", func() {
		m := moving()
		requestRecoveryOn("web.e2", host(2), address(2))
		Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed())
		says(runtimev1alpha1.ReasonReleaseUnsure)
		var f *runtimev1alpha1.Fence
		Eventually(func(g Gomega) { f = fenceOf(g, "web.e1") }).Should(Succeed())
		answers(f, runtimev1alpha1.FenceEnforcerEnforced)
		Expect(applyutil.DropFinalizer(ctx, k8sClient, k8sClient, disk(Default), storagev1alpha1.FinalizerVolumeProvider)).To(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(3))) }).Should(Succeed())
		expectMigration(m, computev1alpha1.ReasonRolledBack, "host "+host(1)+" let go of the volumes without knowing")
	})
})
