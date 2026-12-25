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

	// expectRefused waits until the Fence at, in c, of m's first run or of its
	// whole range, for reason, shows the volume enforcer Failed, then checks for
	// refusalHold that it never turns Complete, that m stays at that epoch with no
	// other Volume holder in its cell or in central, and says what shows checks.
	expectRefused := func(m *computev1alpha1.Machine, c client.Client, at client.ObjectKey, reason runtimev1alpha1.FenceReason, shows func(Gomega, *computev1alpha1.Machine)) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(c.Get(ctx, at, f)).To(Succeed())
			g.Expect(f.Spec.Reason).To(Equal(reason))
			e := runtimev1alpha1.EnforcerStatus(f, enforcer())
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerFailed))
			g.Expect(e.Message).To(ContainSubstring("cannot be recorded"))
		}).WithTimeout(recoveryTimeout).Should(Succeed(), "the volume enforcer reports the backend's refusal as Failed")

		stays := func(g Gomega) {
			f := &runtimev1alpha1.Fence{}
			g.Expect(c.Get(ctx, at, f)).To(Succeed())
			g.Expect(lifecycle.Complete(f)).To(BeFalse(), "a Fence an enforcer failed never turns Complete")
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)), "central does not advance past a refused Fence")
			g.Expect(recordOf(g, m).Epoch).To(Equal(runEpoch(1)), "nor does the cell")
			for at, holder := range map[string]client.Client{runKey(m, 2, "data").Name: golden, fmt.Sprintf("%s.e%d.data", m.Name, recoveredEpoch): central} {
				err := holder.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: at}, &runtimev1alpha1.VolumeAttachment{})
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no next holder of the Volume, %s: %v", at, err)
			}
			shows(g, got)
		}
		Eventually(stays).Should(Succeed())
		Consistently(stays).WithTimeout(refusalHold).Should(Succeed())
	}

	It("keeps a Machine whose host is lost at its epoch, Fencing, while the backend refuses the HostLost Fence", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "lost", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		lift := refuse(vol)
		violation := atMostOneHolder(vol, goldenHosts)
		lostHost := hostNamed(hosts, m.Status.Host)

		By("stopping the computelet of the Machine's host")
		back := away(lostHost)
		expectRefused(m, golden, runKey(m, 1), runtimev1alpha1.FenceReasonHostLost, func(g Gomega, _ *computev1alpha1.Machine) {
			c := localRecovery(g, m)
			g.Expect(c).NotTo(BeNil(), "central shows what the cell waits for")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
			g.Expect(c.Message).To(ContainSubstring(enforcer()))
			g.Expect(c.Message).To(ContainSubstring("cannot be recorded"))
		})
		Expect(storage.Backend.FencedHostAddresses(string(vol.UID))).To(BeEmpty(), "the refusing backend fenced nothing")

		By("the backend fencing again: the same Fence completes and the Machine moves")
		lift()
		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(lostHost.name))
		expectFenced(golden, runKey(m, 1), runtimev1alpha1.FenceReasonHostLost, lostHost.storageAddresses, "evpn", enforcer())

		back()
		Eventually(func(g Gomega) { g.Expect(machineOn(g, lostHost, m)).To(BeFalse()) }).Should(Succeed())
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("keeps a Machine an operator recovers from a host that is alive at its epoch while the backend refuses the Manual Fence, and that host Ready", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "alive", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		violation := atMostOneHolder(vol, goldenHosts)
		lift := refuse(vol)

		By("recovering it as an operator")
		annotate(m, computev1alpha1.AnnotationRecover, "1")
		failure := fmt.Sprintf("fencing epoch 1 (%s); failed: %s: ", runtimev1alpha1.FenceReasonManual, enforcer())
		expectRefused(m, central, assignmentKey(m), runtimev1alpha1.FenceReasonManual, func(g Gomega, m *computev1alpha1.Machine) {
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFenceFailed))
			g.Expect(c.Message).To(HavePrefix(failure))
		})

		By("the attachment's outstanding Fence leaving the pool Ready on every host, the source's included (§7 #66)")
		reports := &runtimev1alpha1.HostProviderStatusList{}
		Expect(golden.List(ctx, reports)).To(Succeed())
		var ready []string
		for _, r := range reports.Items {
			if r.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderVolumePool && r.Status.ObservedGeneration == r.Generation &&
				meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady) {
				ready = append(ready, r.Spec.HostRef.Name)
			}
		}
		Expect(ready).To(ContainElement(m.Status.Host))

		By("the backend fencing again: the same Fence completes and the Machine moves")
		lift()
		m = waitRecovered(m)
		expectFenced(central, assignmentKey(m), runtimev1alpha1.FenceReasonManual, nil, "evpn", enforcer())
		Expect(violation()).NotTo(HaveOccurred())
	})
})
