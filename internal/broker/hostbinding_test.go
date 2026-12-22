// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cellproviders"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// listHost has the served cell's ComputeCell list host, as the broker's
// heartbeat does, and makes the storage pool's report of it, as central's
// controllers do.
func listHost(ctx context.Context, host runtimev1alpha1.HostReference) {
	GinkgoHelper()
	cell := &computev1alpha1.ComputeCell{}
	listed := computev1alpha1.CellHost{Name: host.Name, UID: host.UID, Addresses: []string{"192.0.2.10"}}
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKey{Name: servedCell}, cell)).To(Succeed())
		if !slices.ContainsFunc(cell.Status.Hosts, func(h computev1alpha1.CellHost) bool { return h.UID == host.UID }) {
			cell.Status.Hosts = append(cell.Status.Hosts, listed)
			g.Expect(central.Status().Update(ctx, cell)).To(Succeed())
		}
	}).Should(Succeed())
	volumePool := &storagev1alpha1.VolumePool{}
	Expect(central.Get(ctx, client.ObjectKey{Name: storage.Pool}, volumePool)).To(Succeed())
	cell.Status.Hosts = []computev1alpha1.CellHost{listed}
	cell.Status.Providers = []computev1alpha1.CellProvider{{Kind: cellproviders.KindVolumePool, Name: volumePool.Name, UID: volumePool.UID}}
	reports := cellproviders.Reports(cell)
	Expect(reports).To(HaveLen(1))
	Expect(client.IgnoreAlreadyExists(central.Create(ctx, &reports[0]))).To(Succeed())
}

// The host the cell commits an instance to reaches central, and the
// provider's permission for that host the cell (M4 contracts §2.4, §3).
var _ = Describe("host authorization of a delivered grant", func() {
	ctx := context.Background()
	var (
		ns  *corev1.Namespace
		key func(string) client.ObjectKey
	)

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "hostbinding-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		key = func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
		teststorage.NewVolume(ctx, central, ns.Name, "web-root")
		Expect(central.Create(ctx, &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": servedCell}},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
				Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-root"}}},
			},
		})).To(Succeed())
	})

	// bind binds the delivered instance copy to a new Host named host, and
	// returns the copy and the host's incarnation.
	bind := func(host string) (*runtimev1alpha1.MachineInstance, runtimev1alpha1.HostReference) {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		replica := &runtimev1alpha1.MachineInstance{}
		// The scheduler binds an instance once it has every grant's copy.
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
			g.Expect(pool.Get(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
			g.Expect(pool.Get(ctx, key("web.e1"), replica)).To(Succeed())
			g.Expect(replica.DeletionTimestamp).To(BeNil())
		}).Should(Succeed())
		Expect(testenv.Bind(ctx, pool, replica, host)).To(Succeed())
		return replica, *replica.Spec.HostRef
	}
	// bindings returns central's hostBinding of both grants.
	bindings := func(g Gomega) (network, volume *runtimev1alpha1.HostBinding) {
		na, va := &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}
		g.Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		g.Expect(central.Get(ctx, key("web.e1.root"), va)).To(Succeed())
		return na.Status.HostBinding, va.Status.HostBinding
	}
	reflected := func(revision int64, host runtimev1alpha1.HostReference) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
		want := &runtimev1alpha1.HostBinding{Revision: revision, HostRef: host, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
		Eventually(func(g Gomega) {
			network, volume := bindings(g)
			g.Expect(network).To(Equal(want))
			g.Expect(volume).To(Equal(want))
		}).WithTimeout(time.Minute).Should(Succeed())
	}
	// delivered waits until the cell's copy carries the authorization of
	// host at revision, and returns its credential.
	delivered := func(revision int64, host runtimev1alpha1.HostReference) []byte {
		GinkgoHelper()
		copied := &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.root"), copied)).To(Succeed())
			g.Expect(copied.Status.Authorization).NotTo(BeNil())
			g.Expect(copied.Status.Authorization.BindingRevision).To(Equal(revision))
			g.Expect(copied.Status.Authorization.HostRef).To(Equal(host))
		}).WithTimeout(time.Minute).Should(Succeed())
		return copied.Status.Authorization.Credential
	}
	withheld := func(g Gomega) {
		copied := &runtimev1alpha1.VolumeAttachment{}
		g.Expect(pool.Get(ctx, key("web.e1.root"), copied)).To(Succeed())
		g.Expect(copied.Status.Authorization).To(BeNil())
	}
	attachmentID := func() string {
		GinkgoHelper()
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("web.e1.root"), va)).To(Succeed())
		return string(va.UID)
	}

	It("reflects the committed host once central lists it, and delivers the authorization for exactly it", func() {
		_, host := bind("hb-unlisted")
		By("a host its ComputeCell does not list: central refuses the binding, and nothing is authorized")
		Consistently(func(g Gomega) {
			network, volume := bindings(g)
			g.Expect(network).To(BeNil())
			g.Expect(volume).To(BeNil())
			withheld(g)
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("the host listed: the refused reflection is tried again on its own")
		listHost(ctx, host)
		reflected(1, host)
		credential := delivered(1, host)
		Expect(storage.Backend.CheckCredential(attachmentID(), credential)).To(Succeed())
		original := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("web.e1.root"), original)).To(Succeed())
		Expect(original.ManagedFields).To(ContainElement(SatisfyAll(HaveField("Manager", broker.FieldManager), HaveField("Subresource", "status"))))

		By("an incident on the host: the authorization leaves the cell, the grant stays Ready, and it returns with the same credential")
		storage.Backend.Hosts.OpenIncident("hb-incident", fake.IncidentScopeHost, string(host.UID))
		DeferCleanup(storage.Backend.Hosts.CloseIncident, "hb-incident")
		Eventually(withheld).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1.root"), original)).To(Succeed())
			g.Expect(original.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(meta.IsStatusConditionTrue(original.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(meta.IsStatusConditionFalse(original.Status.Conditions, runtimev1alpha1.ConditionAuthorized)).To(BeTrue())
		}).WithTimeout(2 * time.Second).Should(Succeed())
		storage.Backend.Hosts.CloseIncident("hb-incident")
		Expect(delivered(1, host)).To(Equal(credential))
	})

	It("records a re-bound copy as the next revision, authorized once the earlier host's access is revoked", func() {
		replica, first := bind("hb-first")
		listHost(ctx, first)
		reflected(1, first)
		old := delivered(1, first)

		By("the copy lost and delivered again: unbound, the last binding stays on record")
		storage.Backend.HoldRevocation(attachmentID(), true)
		Expect(pool.Delete(ctx, replica)).To(Succeed())
		Eventually(func(g Gomega) {
			fresh, va := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e1"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(replica.UID))
			g.Expect(pool.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			g.Expect(metav1.GetControllerOf(va).UID).To(Equal(fresh.UID))
		}).Should(Succeed())
		reflected(1, first)
		Consistently(withheld).WithTimeout(time.Second).Should(Succeed(), "an unbound copy carries no authorization")

		By("bound to another host: refused while the first one's credential works")
		_, second := bind("hb-second")
		listHost(ctx, second)
		reflected(2, second)
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(central.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPreviousBindingNotRevoked))
			g.Expect(va.Status.Authorization).To(BeNil())
		}).Should(Succeed())
		Consistently(withheld).WithTimeout(2 * time.Second).Should(Succeed())

		By("revoked: authorized on its own")
		storage.Backend.HoldRevocation(attachmentID(), false)
		credential := delivered(2, second)
		Expect(storage.Backend.CheckCredential(attachmentID(), credential)).To(Succeed())
		Expect(storage.Backend.CheckCredential(attachmentID(), old)).NotTo(Succeed(), "the first host's credential still works")
	})
})
