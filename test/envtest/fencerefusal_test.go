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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// refusalHold is how long a spec watches a refused Fence for an advance.
const refusalHold = 5 * time.Second

// A volume backend that cannot keep a fence's exclusion until it is released
// on evidence fails its Fence (allocation-fencing design §4.25, §7 #65 (d)).
// That is core's refusal path: the volume enforcer reports Failed, the Fence
// never turns Complete, and central never advances the epoch, so nothing
// reassigns the Volume while its fenced writer may still write. Once the
// backend fences again, the same Fence completes and the move goes on.
var _ = Describe("a Fence the volume backend refuses", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	enforcer := func() string { return runtimev1alpha1.VolumePoolEnforcer(storage.Pool) }

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "fencerefusal-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// refuse makes the backend fail every Fence of vol, as the Ceph provider
	// does when it cannot record the fence's obligation, until the spec ends
	// or the returned func lifts it.
	refuse := func(vol *storagev1alpha1.Volume) func() {
		lift := func() { storage.Backend.FailFence(string(vol.UID), nil) }
		storage.Backend.FailFence(string(vol.UID), eristatus.Unsupported("the fence obligation of volume %s cannot be recorded", vol.UID))
		DeferCleanup(lift)
		return lift
	}

	// expectRefused waits until the Fence name of m's epoch 1, for reason,
	// shows the volume enforcer Failed, then checks for refusalHold that it
	// never turns Complete, that m stays at epoch 1 with no epoch-2 Volume
	// holder, and that progress (Recovery, or Migration for a migration's
	// Fence) shows the epoch fencing with the failure.
	expectRefused := func(m *computev1alpha1.Machine, name string, reason runtimev1alpha1.FenceReason, progress string) {
		Eventually(func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(central.Get(ctx, key(name), f)).To(Succeed())
			g.Expect(f.Spec.Reason).To(Equal(reason))
			e := runtimev1alpha1.EnforcerStatus(f, enforcer())
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("cannot be recorded"))
		}).WithTimeout(recoveryTimeout).Should(Succeed(), "the volume enforcer reports the backend's refusal as Failed")

		failure := fmt.Sprintf("fencing epoch 1 (%s); failed: %s: ", reason, enforcer())
		Consistently(func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(central.Get(ctx, key(name), f)).To(Succeed())
			g.Expect(lifecycle.Complete(f)).To(BeFalse(), "a Fence an enforcer failed never turns Complete")
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)), "central does not advance past a refused Fence")
			err := central.Get(ctx, key(m.Name+".e2.data"), &runtimev1alpha1.VolumeAttachment{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no next holder of the Volume: %v", err)
			c := meta.FindStatusCondition(got.Status.Conditions, progress)
			g.Expect(c).NotTo(BeNil())
			if progress == computev1alpha1.ConditionRecovery {
				g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
				g.Expect(c.Message).To(HavePrefix(failure))
			} else {
				g.Expect(c.Message).To(ContainSubstring(failure))
			}
		}).WithTimeout(refusalHold).Should(Succeed())
	}

	It("keeps a Machine whose host is lost at its epoch, Fencing, while the backend refuses the HostLost Fence", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "lost", "small", vol, goldenOnly), 1)
		lift := refuse(vol)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		lostHost := hostNamed(hosts, m.Status.Host)

		By("stopping the computelet of the Machine's host")
		lostHost.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				lostHost.returnToService()
			}
		})
		expectRefused(m, "lost.e1", runtimev1alpha1.FenceReasonHostLost, computev1alpha1.ConditionRecovery)
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(BeEmpty(), "the refusing backend fenced nothing")

		By("the backend fencing again: the same Fence completes and the Machine moves")
		lift()
		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(ns.Name, "lost.e1", runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, "evpn", enforcer())

		lostHost.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("keeps a Machine an operator recovers under Manual at its epoch, Fencing, while the backend refuses the Manual Fence", func() {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "manual-refused"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyManual},
			},
		}
		Expect(central.Create(ctx, class)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, class)) })
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(recoveryMachine(ns.Name, "man", "manual-refused", vol, goldenOnly), 1)
		lift := refuse(vol)
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		lostHost := hostNamed(hosts, m.Status.Host)

		By("stopping the computelet of the Machine's host, and recovering it as an operator")
		lostHost.stop()
		back := false
		DeferCleanup(func() {
			if !back {
				lostHost.returnToService()
			}
		})
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator))
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Annotations = map[string]string{computev1alpha1.AnnotationRecover: "1"}
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		expectRefused(m, "man.e1", runtimev1alpha1.FenceReasonManual, computev1alpha1.ConditionRecovery)

		By("the backend fencing again: the same Fence completes and the Machine moves")
		lift()
		m = waitRunning(m, 2)
		expectFenced(ns.Name, "man.e1", runtimev1alpha1.FenceReasonManual, lostHost.storageAddresses, "evpn", enforcer())

		lostHost.returnToService()
		back = true
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
		releaseMachine(m, 2, golden, hosts)
		deleteVolume(vol)
	})

	It("keeps a Machine migrating offline at its epoch while the backend refuses the Migration Fence", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(liveMachine(ns.Name, "mig", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, golden, func() []*fakeHost { return hosts })
		violation := atMostOneHolder(vol, func() []*fakeHost { return hosts })
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = computev1alpha1.PowerOff
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateStopped))
		}).Should(Succeed())
		lift := refuse(vol)

		By("asking the stopped Machine to migrate, which moves it offline")
		annotateMigrate(m, 1, nil)
		expectRefused(m, "mig.e1", runtimev1alpha1.FenceReasonMigration, computev1alpha1.ConditionMigration)

		By("the attachment's outstanding Fence leaving the pool Ready on every host, the source's included (§7 #66)")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(golden.Get(ctx, key("mig.e1"), inst)).To(Succeed())
		reports := &runtimev1alpha1.HostProviderStatusList{}
		Expect(golden.List(ctx, reports)).To(Succeed())
		var ready []string
		for _, r := range reports.Items {
			if r.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderVolumePool && r.Status.ObservedGeneration == r.Generation &&
				meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady) {
				ready = append(ready, r.Spec.HostRef.Name)
			}
		}
		Expect(ready).To(ContainElement(inst.Spec.HostRef.Name))

		By("the backend fencing again: the same Fence completes and the migration ends")
		lift()
		Eventually(func(g Gomega) {
			c, _ := migrationCondition(g, m)
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonSucceeded), c.Message)
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(2)))
		}).WithTimeout(migrationTimeout).Should(Succeed())
		expectFenced(ns.Name, "mig.e1", runtimev1alpha1.FenceReasonMigration, nil, "evpn", enforcer())
		Expect(violation()).NotTo(HaveOccurred())
	})
})
