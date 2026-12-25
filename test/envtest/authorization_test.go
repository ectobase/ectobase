// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Host-scoped authorization (cell allocation and fencing design §4.26 item
// 5): the provider decides once more, after the cell bound the Machine to a
// host, whether that host gets the volume.
var _ = Describe("host authorization", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "authorize-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	// incident opens the integrity incident id at the storage backend; close
	// closes it, as the spec's end does.
	incident := func(id, scope, target string) (closeIt func()) {
		storage.Backend.Hosts.OpenIncident(id, scope, target)
		closeIt = func() { storage.Backend.Hosts.CloseIncident(id) }
		DeferCleanup(closeIt)
		return closeIt
	}
	// refusedAs checks that the volume data of m's first run is refused for its
	// host by the incident named: on the Authorized of its grant in the cell, and
	// nowhere else: the grant stays Ready, the Machine's VolumesReady True.
	refusedAs := func(g Gomega, m *computev1alpha1.Machine, incident string) {
		va := volumeGrant(g, m, 1)
		c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonIntegrityIncident))
		g.Expect(c.Message).To(ContainSubstring("incident " + incident + " "))
		g.Expect(va.Status.Authorization).To(BeNil())
		g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		g.Expect(meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)).To(BeTrue())
	}
	// shown checks that the Machine in central says so: its VolumesAuthorized names the volume
	// and the incident.
	shown := func(g Gomega, m *computev1alpha1.Machine, incident string) {
		got := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)
		g.Expect(c).NotTo(BeNil(), "the Machine has the condition VolumesAuthorized")
		g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonIntegrityIncident))
		g.Expect(c.Message).To(HavePrefix("volume data: "))
		g.Expect(c.Message).To(ContainSubstring("incident " + incident + " "))
	}
	// authorizedAgain waits until the grant is authorized, and central shows no refusal.
	authorizedAgain := func(m *computev1alpha1.Machine) *runtimev1alpha1.VolumeAttachment {
		GinkgoHelper()
		var va *runtimev1alpha1.VolumeAttachment
		Eventually(func(g Gomega) {
			va = volumeGrant(g, m, 1)
			g.Expect(meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)).To(BeTrue())
			g.Expect(va.Status.Authorization).NotTo(BeNil())
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)).To(BeNil())
		}).Should(Succeed())
		return va
	}

	// Spec #73: a placement passes, an incident opens after the bind and before the
	// attachment, and the provider refuses the new access, per incident scope, whatever
	// the scheduler decided. The provider gives no answer about the host until the first
	// one is open: the Machine waits between the two.
	It("refuses a bound Machine's volume under an incident of any scope, and starts the Machine once it is resolved (#73)", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		By("bound to a host, before its volume is authorized there")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		answer := func() { storage.Backend.FailCall("AuthorizeHost", string(vol.UID), nil) }
		storage.Backend.FailCall("AuthorizeHost", string(vol.UID), status.Error(codes.Unavailable, "the storage is away"))
		DeferCleanup(answer)
		m := machineWith(ns.Name, "guarded", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, goldenHosts)
		var inst *runtimev1alpha1.MachineInstance
		Eventually(func(g Gomega) {
			inst = runOf(g, m, 1)
			g.Expect(inst.Spec.HostRef).NotTo(BeNil())
			g.Expect(inst.Spec.Reservation).To(BeNil(), "it has its grants")
			g.Expect(volumeGrant(g, m, 1).Status.HostBinding).NotTo(BeNil())
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		host := hostNamed(hosts, inst.Spec.HostRef.Name)
		attachment := volumeGrant(Default, m, 1).BackendAttachmentID()

		closeLast := func() {}
		for _, in := range []struct{ id, scope, target string }{
			{"i-volume", fake.IncidentScopeVolume, string(vol.UID)},
			{"i-host", fake.IncidentScopeHost, string(inst.Spec.HostRef.UID)},
			{"i-provider", fake.IncidentScopeProvider, ""},
		} {
			By("refused under an incident of scope " + in.scope)
			closeEarlier := closeLast
			closeLast = incident(in.id, in.scope, in.target)
			closeEarlier()
			answer()
			refused := func(g Gomega) {
				refusedAs(g, m, in.id)
				shown(g, m, in.id)
				got := &computev1alpha1.Machine{}
				g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
				for _, c := range []*metav1.Condition{
					meta.FindStatusCondition(runOf(g, m, 1).Status.Conditions, runtimev1alpha1.ConditionReady),
					meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionInstanceReady),
				} {
					g.Expect(c).NotTo(BeNil())
					g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForAuthorization))
					g.Expect(c.Message).To(And(ContainSubstring("volume data"), ContainSubstring("incident "+in.id+" ")))
				}
				g.Expect(host.volumePlugin.AttachmentIDs()).NotTo(ContainElement(attachment))
				g.Expect(machineOn(g, host, m)).To(BeFalse())
			}
			Eventually(refused).Should(Succeed())
			Consistently(refused).WithTimeout(3 * time.Second).Should(Succeed())
		}

		By("resolved: authorized and started on its own, on the host it was bound to")
		closeLast()
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(host.name))
		Expect(authorizedAgain(m).Status.HostBinding.Revision).To(Equal(int64(1)))
		Expect(host.volumePlugin.AttachmentIDs()).To(ContainElement(attachment))
	})

	It("chooses no host while an incident covers the volume, says so on the Machine, and starts it once that is resolved", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		resolve := incident("i-first", fake.IncidentScopeVolume, string(vol.UID))
		m := machineWith(ns.Name, "early", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, goldenHosts)

		hostScheduled := func(g Gomega) *metav1.Condition {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			return meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionHostScheduled)
		}
		// Another cell has the same storage: the Machine is not given back to central.
		held := func(g Gomega) {
			g.Expect(runOf(g, m, 1).Spec.HostRef).To(BeNil())
			g.Expect(recordOf(g, m).Release).To(BeNil(), "it stays in its cell")
			for _, c := range []*metav1.Condition{
				meta.FindStatusCondition(volumeGrant(g, m, 1).Status.Conditions, runtimev1alpha1.ConditionReady),
				hostScheduled(g),
			} {
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonIntegrityIncident), c.Message)
				g.Expect(c.Message).To(ContainSubstring("incident i-first "))
			}
			g.Expect(hostScheduled(g).Message).To(HavePrefix("volume data: "))
		}
		Eventually(held).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(held).WithTimeout(5 * time.Second).Should(Succeed())

		resolve()
		m = waitRunning(m, 1)
		Eventually(func(g Gomega) { g.Expect(hostScheduled(g)).To(BeNil()) }).Should(Succeed())
	})

	// Nobody else tells the owner that the Machine would not get its volume again.
	It("shows on a running Machine that its volume is refused", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := machineWith(ns.Name, "shown", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, goldenHosts)
		m = waitRunning(m, 1)

		resolve := incident("i-runs", fake.IncidentScopeProvider, "")
		Eventually(refusedAs).WithArguments(m, "i-runs").Should(Succeed())
		Eventually(shown).WithArguments(m, "i-runs").Should(Succeed())
		resolve()
		authorizedAgain(m)
	})

	It("leaves a running Machine alone while its authorization is out, and while its computelet restarts meanwhile", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := machineWith(ns.Name, "steady", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, goldenHosts)
		m = waitRunning(m, 1)
		host := hostNamed(hosts, m.Status.Host)
		before := authorizedAgain(m)

		undisturbed := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(got.Status.Host).To(Equal(host.name))
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(got.Status.ExecutionEpoch).To(Equal(runEpoch(1)))
			g.Expect(machineAt(g, host, m, 1).GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_RUNNING))
			g.Expect(host.volumePlugin.AttachmentIDs()).To(ContainElement(before.BackendAttachmentID()))
		}
		resolve := incident("i-running", fake.IncidentScopeProvider, "")
		Eventually(refusedAs).WithArguments(m, "i-running").Should(Succeed())
		Consistently(undisturbed).WithTimeout(4 * time.Second).Should(Succeed())

		By("its computelet restarting meanwhile")
		host.stop()
		host.start()
		Consistently(undisturbed).WithTimeout(5 * time.Second).Should(Succeed())

		By("the incident resolved: the same binding's authorization returns, with the same credential")
		resolve()
		after := authorizedAgain(m)
		Expect(after.Status.Authorization).To(Equal(before.Status.Authorization))
		Consistently(undisturbed).WithTimeout(2 * time.Second).Should(Succeed())
	})
})
