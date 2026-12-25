// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// recoveryTimeout bounds a recovery: a Lease running out, a grace period,

// recoveryTimeout bounds a recovery: a Lease running out, a grace period,
// fencing, advancing, and the next epoch booting.
const recoveryTimeout = 90 * time.Second

// A cell starts a Machine of its own anew. That it does so after the loss of a host, and
// after the end of a VM, is shown by test/autonomy and the scenarios host-loss and vm-ends.
var _ = Describe("recovery", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "recovery-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("moves a Machine whose host rebinds its interface to its next epoch, once the live host let go, with no Fence, on a new route", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "rebind", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		expectRoute(m, 1)
		violation := atMostOneHolder(vol, goldenHosts)
		host := hostNamed(hosts, m.Status.Host)

		By("the host answering another binding for the interface's attachment")
		Expect(host.network.Rebind(networkGrant(Default, m, 1).BackendAttachmentID(), []byte("rebound"))).To(BeTrue())

		m = waitRunning(m, 2)
		expectRunReleased(m, 1)
		expectNothingFenced(m, vol, 2)
		expectRoute(m, 2)
		route, _ := routeOf(m)
		Expect(route.Binding).NotTo(Equal("rebound"), "the new epoch is committed on its own binding")
		Eventually(localRecovery).WithArguments(m).Should(BeNil())
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("moves a Machine whose VM terminated as the drain of its host races its recovery, whichever wins", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "race", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		violation := atMostOneHolder(vol, goldenHosts)
		host := hostNamed(hosts, m.Status.Host)
		live := watchLive(m)

		By("the VM dying, and its host being drained as the cell sees it, within the terminated grace")
		terminate(host, m, 1)
		Eventually(func(g Gomega) {
			g.Expect(runOf(g, m, 1).Status.State).To(Equal(runtimev1alpha1.InstanceStateTerminated))
		}).Should(Succeed())
		setDrain(host, true)
		DeferCleanup(undrain, host)

		// The drain moves the dead VM offline, or the cell recovers it: both release it.
		m = waitRunning(m, 2)
		Expect(m.Status.Host).NotTo(Equal(host.name))
		expectRunReleased(m, 1)
		expectNothingFenced(m, vol, 2)
		Expect(live()).To(BeFalse(), "a dead VM never migrates live")
		Expect(violation()).NotTo(HaveOccurred())
	})

	// B7.4b.14 Step 4 (cell allocation and fencing design §4.21; §7 #26 in
	// its envtest form): a Host deleted and recreated while the cell
	// controller manager is down shows the hostwatch only a new UID. A copy
	// bound to the old incarnation is a lost incarnation all the same; the
	// new incarnation and its Lease are left alone. The addresses of the old one went with
	// it, and the storage cuts a lost host off by those: the run is cut off at once, and the
	// next one waits for an operator, who makes sure that the host is.
	It("cuts off a Machine whose Host was recreated while the controller manager was down, recovers it on an operator's word, and leaves the new incarnation alone", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "inc", "small", vol, goldenOnly), 1)
		releaseAtEnd(m, vol, goldenHosts)
		h := hostNamed(hosts, m.Status.Host)
		// The old incarnation's attachments of run 1: kept, as its VM, by
		// the new one (foreign), and removed by the operator below.
		nics, disks := h.network.AttachmentIDs(), h.volumePlugin.AttachmentIDs()
		old := &runtimev1alpha1.Host{}
		Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, old)).To(Succeed())

		By("stopping the cell controller manager")
		goldenControllerManager.Stop()
		start := sync.OnceFunc(startGoldenControllerManager)
		DeferCleanup(start)

		By("deleting the Host: its computelet registers a new incarnation, Ready, renewing its Lease")
		Expect(golden.Delete(ctx, old)).To(Succeed())
		cur := &runtimev1alpha1.Host{}
		Eventually(func(g Gomega) {
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, cur)).To(Succeed())
			g.Expect(cur.UID).NotTo(Equal(old.UID))
			g.Expect(meta.IsStatusConditionTrue(cur.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			lease := &coordinationv1.Lease{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
			g.Expect(hostlease.Of(cur.UID, lease)).NotTo(BeNil(), "the Lease names the new incarnation")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(1)))
			g.Expect(e.FenceReason).To(BeEmpty(), "nothing declares the loss while the controller manager is down")
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("starting the cell controller manager: the old incarnation's run is cut off at once")
		start()
		// The cell reports the controller manager ready again, as the
		// specs after this one expect.
		Eventually(func(g Gomega) {
			c := cellCondition(g, computev1alpha1.ConditionRecoveryControllerReady)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(time.Minute).Should(Succeed())
		f := &runtimev1alpha1.Fence{}
		waits := func(g Gomega) {
			g.Expect(golden.Get(ctx, runKey(m, 1), f)).To(Succeed())
			g.Expect(f.Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonHostLost))
			g.Expect(f.Spec.HostAddresses).To(BeEmpty())
			g.Expect(lifecycle.Complete(f)).To(BeFalse())
			c := localRecovery(g, m)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForFence))
			g.Expect(c.Message).To(And(ContainSubstring("the Fence "+ns.Name+"/"+f.Name), ContainSubstring("names no address of that host"),
				ContainSubstring("annotate that Fence "+runtimev1alpha1.AnnotationHostExclusionConfirmed+"=")), "what the operator has to do")
			g.Expect(recordOf(g, m).Epoch).To(Equal(runEpoch(1)))
			g.Expect(machinesOf(g, h, m)).To(HaveLen(1), "the old VM")
			g.Expect(machineOn(g, otherHost(h), m)).To(BeFalse())
		}
		Eventually(waits).Should(Succeed())
		Consistently(waits).WithTimeout(5 * time.Second).Should(Succeed())

		By("the operator's word that the old VM is disconnected")
		Eventually(func(g Gomega) {
			g.Expect(golden.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			metav1.SetMetaDataAnnotation(&f.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed, "disconnected")
			g.Expect(golden.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		m = waitRunning(m, 2)

		By("the new incarnation: neither Lost nor replaced, its Lease untouched, the new run not recovered")
		Consistently(func(g Gomega) {
			now := &runtimev1alpha1.Host{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: h.name}, now)).To(Succeed())
			g.Expect(now.UID).To(Equal(cur.UID))
			g.Expect(meta.IsStatusConditionTrue(now.Status.Conditions, runtimev1alpha1.ConditionLost)).To(BeFalse())
			lease := &coordinationv1.Lease{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)).To(Succeed())
			g.Expect(hostlease.Of(cur.UID, lease)).NotTo(BeNil())
			e := recordOf(g, m)
			g.Expect(e.Epoch).To(Equal(runEpoch(2)))
			g.Expect(e.FenceReason).To(BeEmpty())
			g.Expect(e.Release).To(BeNil())
			g.Expect(meta.FindStatusCondition(runOf(g, m, 2).Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)).To(BeNil())
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("an operator removing the old incarnation's VM, which the new one keeps as foreign")
		for _, vm := range machinesOf(Default, h, m) {
			if vm.GetRef().GetEpoch() == runEpoch(1) {
				_, err := h.machines.DeleteMachine(ctx, &machinev1alpha1.DeleteMachineRequest{Ref: vm.GetRef()})
				Expect(err).NotTo(HaveOccurred())
			}
		}
		for _, id := range nics {
			_, err := h.network.Detach(ctx, &networkpluginv1alpha1.DetachRequest{AttachmentId: id})
			Expect(err).NotTo(HaveOccurred())
		}
		for _, id := range disks {
			_, err := h.volumePlugin.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: id})
			Expect(err).NotTo(HaveOccurred())
		}
	})
})
