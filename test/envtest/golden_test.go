// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("golden path", Ordered, func() {
	ctx := context.Background()
	var (
		ns  *corev1.Namespace
		vol *storagev1alpha1.Volume
		// web is the first Machine on the Volume, db the second.
		web, db *computev1alpha1.Machine
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// small is what the golden ComputeCell shows for class small.
	small := func(g Gomega) computev1alpha1.CellClassStatus {
		for _, c := range goldenCell(g).Status.Classes {
			if c.Name == "small" {
				return c
			}
		}
		return computev1alpha1.CellClassStatus{}
	}
	expectCapacity := func(allocatable, allocated int64) {
		Eventually(func(g Gomega) {
			g.Expect(small(g)).To(Equal(computev1alpha1.CellClassStatus{Name: "small", Allocatable: allocatable, Allocated: allocated}))
		}).Should(Succeed())
	}

	// newMachine creates a Machine of class small with interface eth0 and the
	// volume root, which names the Volume web-root.
	newMachine := func(name string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"golden": goldenName}},
				Interfaces: []computev1alpha1.MachineInterface{{
					Name:       "eth0",
					Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
				}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-root"}},
				},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		return m
	}

	// expectState waits until m reports state on a host at epoch 1, and its
	// central instance shows what its cell copy reports: the Machine's host
	// and state, and HostScheduled and Ready True at central's generation.
	expectState := func(m *computev1alpha1.Machine, state computev1alpha1.MachineState) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			g.Expect(m.Status.State).To(Equal(state))
			g.Expect(m.Status.Host).To(BeElementOf("host-1", "host-2"))
			g.Expect(m.Status.Epoch).To(Equal(int64(1)))
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key(m.Name+".e1"), inst)).To(Succeed())
			g.Expect(inst.Status.Host).To(Equal(m.Status.Host))
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceState(state)))
			for _, t := range []string{runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady} {
				c := meta.FindStatusCondition(inst.Status.Conditions, t)
				g.Expect(c).NotTo(BeNil(), t)
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue), t)
				g.Expect(c.ObservedGeneration).To(Equal(inst.Generation), t)
			}
		}).Should(Succeed())
	}

	// hostConnection returns the VolumeConnection m's host staged m's volume
	// root with, or nil.
	hostConnection := func(g Gomega, m *computev1alpha1.Machine) *corev1alpha1.VolumeConnection {
		for _, h := range hosts {
			if h.name != m.Status.Host {
				continue
			}
			resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			g.Expect(err).NotTo(HaveOccurred())
			for _, machine := range resp.GetMachines() {
				if machine.GetRef().GetMachineId() != string(m.UID) {
					continue
				}
				for _, v := range machine.GetVolumes() {
					if v.GetName() == "root" {
						return h.stagings.connection(v.GetDevice())
					}
				}
			}
		}
		return nil
	}

	// expectPublished checks that the VolumeAttachment grant carries epoch
	// and the connection the volumeprovider's Publish returned for it, and
	// that m's host received exactly that connection with the credential
	// AuthorizeHost issued for m's host.
	expectPublished := func(m *computev1alpha1.Machine, grant string, epoch int64) {
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key(grant), va)).To(Succeed())
			g.Expect(va.Spec.Epoch).To(Equal(epoch))
			published, err := computelet.VolumeConnection(va)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(published.GetDriver()).To(Equal("fake"))
			g.Expect(published.GetHandle()).To(Equal(string(vol.UID)), "volume_id is the Volume's UID")
			g.Expect(published.GetCredential()).To(BeEmpty(), "Publish issues no credential")
			host := &runtimev1alpha1.Host{}
			g.Expect(golden.Get(ctx, client.ObjectKey{Name: m.Status.Host}, host)).To(Succeed())
			g.Expect(host.Status.HostGeneration).NotTo(BeNil())
			g.Expect(va.Status.Authorization).NotTo(BeNil())
			g.Expect(va.Status.Authorization.HostRef).To(Equal(runtimev1alpha1.HostReference{Name: host.Name, UID: host.UID, Generation: host.Status.HostGeneration.Name}))
			g.Expect(storage.Backend.CheckCredential(string(va.UID), va.Status.Authorization.Credential)).To(Succeed(), "attachment_id is the VolumeAttachment's UID")
			received := hostConnection(g, m)
			g.Expect(received).NotTo(BeNil())
			published.Credential = va.Status.Authorization.Credential
			g.Expect(proto.Equal(received, published)).To(BeTrue(), "the host received %v, want %v", received, published)
		}).Should(Succeed())
	}

	// release deletes m and, as central's garbage collector would (envtest
	// runs none), its instance and grants, then waits for their cell copies
	// to go.
	release := func(m *computev1alpha1.Machine) {
		Expect(central.Delete(ctx, m)).To(Succeed())
		for _, obj := range []client.Object{
			&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: m.Name + ".e1"}},
			&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: m.Name + ".e1.eth0"}},
			&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: m.Name + ".e1.root"}},
		} {
			Expect(client.IgnoreNotFound(central.Delete(ctx, obj))).To(Succeed())
		}
		Eventually(golden.Get).WithArguments(ctx, key(m.Name+".e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(golden.Get).WithArguments(ctx, key(m.Name+".e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(golden.Get).WithArguments(ctx, key(m.Name+".e1.root"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(central.Get).WithArguments(ctx, key(m.Name+".e1.root"), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the volumeprovider unpublished the grant and let it go")
		Eventually(central.Get).WithArguments(ctx, key(m.Name+".e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).
			Should(Satisfy(apierrors.IsNotFound), "the networkprovider withdrew the grant and let it go")
		Eventually(func() bool { _, ok := routeOf(m); return ok }).Should(BeFalse(), "no route is left for the Machine")
	}

	BeforeAll(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "golden-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
	})

	It("starts with the capacity of both hosts", func() {
		expectCapacity(4, 0)
	})

	It("runs a Machine with one interface and a real Volume on a host", func() {
		vol = teststorage.NewVolume(ctx, central, ns.Name, "web-root")
		web = newMachine("web")

		expectState(web, computev1alpha1.MachineStateRunning)
		expectPublished(web, "web.e1.root", 1)
		expectRoute(web, 1)
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		Expect(vol.Status.VolumePoolRef.Name).To(Equal(storage.Pool))
		Expect(vol.Status.AttachmentEpoch).To(Equal(int64(1)))
	})

	It("reports the instance against the cell's capacity", func() {
		expectCapacity(3, 1)
	})

	It("powers the Machine off", func() {
		host := web.Status.Host
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(web), web)).To(Succeed())
			web.Spec.Power = computev1alpha1.PowerOff
			g.Expect(central.Update(ctx, web)).To(Succeed())
		}).Should(Succeed())
		expectState(web, computev1alpha1.MachineStateStopped)
		Expect(web.Status.Host).To(Equal(host))
	})

	It("keeps a second Machine off the Volume while the first holds it", func() {
		db = newMachine("db")

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(db), db)).To(Succeed())
			c := meta.FindStatusCondition(db.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
			g.Expect(c.Message).To(ContainSubstring("Machine web"))
		}).Should(Succeed())
		Consistently(central.Get).WithArguments(ctx, key("db.e1.root"), &runtimev1alpha1.VolumeAttachment{}).
			WithTimeout(3 * time.Second).Should(Satisfy(apierrors.IsNotFound))
		Expect(storage.Backend.AttachmentIDs()).To(HaveLen(1), "only web's attachment is published")
	})

	It("runs the second Machine once the first is deleted, at the Volume's next epoch, and says until then what it waits for", func() {
		storage.Backend.FailCall("AuthorizeHost", string(vol.UID), status.Error(codes.Unavailable, "the storage is away"))
		release(web)
		unready := func(g Gomega) *metav1.Condition {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(db), db)).To(Succeed())
			return meta.FindStatusCondition(db.Status.Conditions, computev1alpha1.ConditionInstanceReady)
		}
		Eventually(func(g Gomega) {
			c := unready(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonWaitingForAuthorization), c.Message)
			g.Expect(c.Message).To(And(HavePrefix("epoch 1: "), ContainSubstring("volume root")))
		}).Should(Succeed())
		storage.Backend.FailCall("AuthorizeHost", string(vol.UID), nil)

		expectState(db, computev1alpha1.MachineStateRunning)
		Eventually(func(g Gomega) { g.Expect(unready(g)).To(BeNil()) }).Should(Succeed())
		expectPublished(db, "db.e1.root", 2)
		expectRoute(db, 1)
		Expect(storage.Backend.AttachmentIDs()).To(HaveLen(1), "web's attachment is unpublished, db's published")
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.AttachmentEpoch).To(Equal(int64(2)))
		expectCapacity(3, 1)
	})

	It("releases everything once the second Machine is deleted", func() {
		release(db)

		Eventually(func(g Gomega) {
			for _, h := range hosts {
				resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(resp.GetMachines()).To(BeEmpty(), h.name)
				g.Expect(h.network.AttachmentIDs()).To(BeEmpty(), h.name)
			}
		}).Should(Succeed())
		Expect(storage.Backend.AttachmentIDs()).To(BeEmpty(), "every publication is revoked")
		expectCapacity(4, 0)
	})

	It("deletes the Volume on its backend", func() {
		Expect(central.Delete(ctx, vol)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(vol), &storagev1alpha1.Volume{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(storage.Backend.VolumeIDs()).To(BeEmpty(), "the fake backend ends empty")
	})
})
