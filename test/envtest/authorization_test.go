// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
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
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	goldenHosts := func() []*fakeHost { return hosts }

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
	// refusedAs checks that m's volume data is refused for its host by the
	// incident named: on the grant's Authorized, and on the Machine's
	// VolumesAuthorized, and nowhere else: the grant stays Ready, the
	// Machine's VolumesReady True.
	refusedAs := func(g Gomega, m *computev1alpha1.Machine, incident string) {
		va := &runtimev1alpha1.VolumeAttachment{}
		g.Expect(central.Get(ctx, key(m.Name+".e1.data"), va)).To(Succeed())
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
		shown := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)
		g.Expect(shown).NotTo(BeNil())
		g.Expect(shown.Status).To(Equal(metav1.ConditionFalse))
		g.Expect(shown.Reason).To(Equal(runtimev1alpha1.ReasonIntegrityIncident))
		g.Expect(shown.Message).To(HavePrefix("volume data: "))
		g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)).To(BeTrue())
	}
	// authorizedAgain waits until neither shows a refusal.
	authorizedAgain := func(m *computev1alpha1.Machine) *runtimev1alpha1.VolumeAttachment {
		GinkgoHelper()
		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key(m.Name+".e1.data"), va)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)).To(BeTrue())
			g.Expect(va.Status.Authorization).NotTo(BeNil())
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized)).To(BeNil())
		}).Should(Succeed())
		return va
	}

	// Spec #73: a placement passes, an incident opens after the bind and
	// before the attachment; the provider refuses the new access, per
	// incident scope, whatever the scheduler decided.
	It("refuses a bound Machine's volume under an incident of any scope, and starts the Machine once it is resolved (#73)", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		DeferCleanup(func() {
			for _, h := range hosts {
				undrain(h)
			}
		})
		By("placed on the cell and published, before the cell hears of it")
		expectPlaceable()
		// While the broker is down central keeps the capacity it reported last:
		// it must no longer be that of hosts an earlier spec filled.
		Eventually(func(g Gomega) {
			g.Expect(goldenCell(g).Status.Classes).To(ContainElement(And(HaveField("Name", "small"), HaveField("Allocatable", BeNumerically(">", 0)))))
		}).Should(Succeed())
		stopGoldenBroker()
		brokerStopped := true
		DeferCleanup(func() {
			if brokerStopped {
				// Central may have declared the cell Lost meanwhile. Nobody else
				// readmits it, and no spec after this one would run a Machine.
				startGoldenBroker()
				cellReturnsToService(goldenName)
			}
			expectPlaceable()
		})
		m := recoveryMachine(ns.Name, "guarded", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, golden, goldenHosts)
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("guarded.e1.data"), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())

		// Drained only now: a cell of drained hosts has no capacity, and
		// central would not place the Machine on it.
		By("delivered to the cell, whose drained hosts take no Machine yet")
		for _, h := range hosts {
			setDrain(h, true)
		}
		validUntil := func(g Gomega) time.Time {
			id := &runtimev1alpha1.CellIdentity{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id)).To(Succeed())
			g.Expect(id.Status.Authority).NotTo(BeNil())
			g.Expect(id.Status.Authority.ValidUntil).NotTo(BeNil())
			return id.Status.Authority.ValidUntil.Time
		}
		granted := validUntil(Default)
		startGoldenBroker()
		brokerStopped = false
		// What the stopped broker granted may run out before the new one
		// renews it, and is checked before the volume's authorization.
		Eventually(func(g Gomega) { g.Expect(validUntil(g)).To(BeTemporally(">", granted)) }).Should(Succeed())
		Eventually(func(g Gomega) {
			va, inst := &runtimev1alpha1.VolumeAttachment{}, &runtimev1alpha1.MachineInstance{}
			g.Expect(golden.Get(ctx, key("guarded.e1.data"), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(golden.Get(ctx, key("guarded.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
		}).Should(Succeed())

		By("bound to a host, with an incident on the volume opened before its attachment")
		closeLast := incident("i-volume", fake.IncidentScopeVolume, string(vol.UID))
		for _, h := range hosts {
			undrain(h)
		}
		inst := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(golden.Get(ctx, key("guarded.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).NotTo(BeNil())
		}).Should(Succeed())
		host := hostNamed(hosts, inst.Spec.HostRef.Name)
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("guarded.e1.data"), va)).To(Succeed())

		for _, in := range []struct{ id, scope, target string }{
			{"i-volume", fake.IncidentScopeVolume, string(vol.UID)},
			{"i-host", fake.IncidentScopeHost, string(inst.Spec.HostRef.UID)},
			{"i-provider", fake.IncidentScopeProvider, ""},
		} {
			By("refused under an incident of scope " + in.scope)
			if in.id != "i-volume" {
				closeEarlier := closeLast
				closeLast = incident(in.id, in.scope, in.target)
				closeEarlier()
			}
			refused := func(g Gomega) {
				refusedAs(g, m, in.id)
				g.Expect(golden.Get(ctx, key("guarded.e1"), inst)).To(Succeed())
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForAuthorization))
				g.Expect(host.volumePlugin.AttachmentIDs()).NotTo(ContainElement(string(va.UID)))
				g.Expect(machineOn(g, host, m)).To(BeFalse())
			}
			Eventually(refused).Should(Succeed())
			Consistently(refused).WithTimeout(3 * time.Second).Should(Succeed())
		}

		By("resolved: authorized and started on its own, on the host it was bound to")
		closeLast()
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(host.name))
		va = authorizedAgain(m)
		Expect(va.Status.HostBinding.Revision).To(Equal(int64(1)))
		Expect(host.volumePlugin.AttachmentIDs()).To(ContainElement(string(va.UID)))
	})

	It("leaves a running Machine alone while its authorization is out, and while its computelet restarts meanwhile", func() {
		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := recoveryMachine(ns.Name, "steady", "small", vol, goldenOnly)
		releaseAtEnd(m, vol, golden, goldenHosts)
		m = waitRunning(m, 1)
		host := hostNamed(hosts, m.Status.Host)
		before := authorizedAgain(m)

		undisturbed := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.State).To(Equal(computev1alpha1.MachineStateRunning))
			g.Expect(got.Status.Host).To(Equal(host.name))
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(machineOn(g, host, m)).To(BeTrue())
			g.Expect(host.volumePlugin.AttachmentIDs()).To(ContainElement(string(before.UID)))
		}
		resolve := incident("i-running", fake.IncidentScopeProvider, "")
		Eventually(refusedAs).WithArguments(m, "i-running").Should(Succeed())
		Eventually(func(g Gomega) {
			copied := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(golden.Get(ctx, key("steady.e1.data"), copied)).To(Succeed())
			g.Expect(copied.Status.Authorization).To(BeNil(), "the cell loses the authorization")
		}).Should(Succeed())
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
