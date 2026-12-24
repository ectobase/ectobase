// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
)

const authorizeHost = volumeruntimev1alpha1.VolumeRuntime_AuthorizeHost_FullMethodName

// newHost is a fresh host incarnation named name, with a report of the
// backend's pool, as central creates one per host a cell lists.
func (b *backend) newHost(name string, addresses ...string) runtimev1alpha1.HostReference {
	GinkgoHelper()
	pool := &storagev1alpha1.VolumePool{}
	Eventually(central.Get).WithArguments(ctx, client.ObjectKey{Name: b.pool}, pool).Should(Succeed())
	host := runtimev1alpha1.HostReference{Name: name, UID: uuid.NewUUID(), Generation: "x"}
	report := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(testenv.TestCell().UID, host.UID, runtimev1alpha1.ProviderVolumePool, pool.UID),
			Labels: map[string]string{storagev1alpha1.LabelVolumePool: b.pool, runtimev1alpha1.LabelCell: "pool-x"}},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: host, Addresses: addresses,
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: b.pool, UID: pool.UID}},
	}
	Expect(central.Create(ctx, report)).To(Succeed())
	DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, report)) })
	return host
}

// bind records host as va's hostBinding at revision, as the cell's broker
// does, of an instance at machine epoch 7.
func bind(va *runtimev1alpha1.VolumeAttachment, revision int64, host runtimev1alpha1.HostReference) {
	GinkgoHelper()
	Expect(central.Status().Apply(ctx, runtimeac.VolumeAttachment(va.Name, va.Namespace).WithUID(va.UID).WithStatus(
		runtimeac.VolumeAttachmentStatus().WithHostBinding(runtimeac.HostBinding().WithRevision(revision).
			WithHostRef(runtimeac.HostReference().WithName(host.Name).WithUID(host.UID).WithGeneration(host.Generation)).
			WithInstanceUID(va.Spec.InstanceUID).WithMachineEpoch(7))),
		client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
}

// authorizedOf reads va, and returns its Authorized condition.
func authorizedOf(g Gomega, va *runtimev1alpha1.VolumeAttachment) *metav1.Condition {
	*va = runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: va.Namespace, Name: va.Name}}
	g.Expect(central.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed())
	return meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
}

func beAuthorized(s metav1.ConditionStatus, reason string) gomegatypes.GomegaMatcher {
	return And(HaveField("Status", s), HaveField("Reason", reason))
}

var _ = Describe("a grant's host authorization", func() {
	var (
		b  *backend
		va *runtimev1alpha1.VolumeAttachment
	)

	// published starts the provider and returns a Ready grant at volume
	// epoch 3, with the function that stops the provider.
	published := func() (stop func()) {
		GinkgoHelper()
		b = newBackend()
		ns := newNamespace()
		stop = b.start()
		va = newGrant(availableVolume(b, ns), "web.e1.root", 3, true)
		Eventually(func(g Gomega) {
			g.Expect(readyOf(g, va).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
		return stop
	}
	// authorizedOn waits until va shows its authorization on host at revision,
	// and returns the credential.
	authorizedOn := func(revision int64, host runtimev1alpha1.HostReference) string {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(authorizedOf(g, va)).To(beAuthorized(metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized))
			g.Expect(va.Status.Authorization).NotTo(BeNil())
			g.Expect(va.Status.Authorization.BindingRevision).To(Equal(revision))
			g.Expect(va.Status.Authorization.HostRef).To(Equal(host))
		}).Should(Succeed())
		return string(va.Status.Authorization.Credential)
	}
	// refused waits until va shows reason and no authorization, and stays
	// published.
	refused := func(reason string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(authorizedOf(g, va)).To(beAuthorized(metav1.ConditionFalse, reason))
			g.Expect(va.Status.Authorization).To(BeNil())
			g.Expect(readyOf(g, va)).To(beAuthorized(metav1.ConditionTrue, runtimev1alpha1.ReasonReady), "the refusal is Authorized's only")
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
	}

	It("is asked for once the cell committed a host, for exactly that binding", func() {
		published()
		Consistently(func(g Gomega) {
			g.Expect(authorizedOf(g, va)).To(BeNil(), "nothing is authorized before there is a binding")
			g.Expect(va.Status.Authorization).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())
		Expect(b.calls.count(authorizeHost)).To(BeZero())

		h1 := b.newHost("h1", "192.0.2.1", "2001:db8::1")
		bind(va, 1, h1)
		credential := authorizedOn(1, h1)
		Expect(credential).NotTo(BeEmpty())
		Expect(b.volumes.CheckCredential(string(va.UID), []byte(credential))).To(Succeed())
		req := b.volumes.Authorization(string(va.UID))
		Expect(req.GetVolumeId()).To(Equal(va.Labels[storagev1alpha1.LabelVolumeUID]))
		Expect(req.GetHost().GetName()).To(Equal(h1.Name))
		Expect(req.GetHost().GetUid()).To(Equal(string(h1.UID)))
		Expect(req.GetAddresses()).To(Equal([]string{"192.0.2.1", "2001:db8::1"}), "the pool's report's")
		Expect(req.GetCellUid()).To(Equal(string(va.Spec.CellRef.UID)))
		Expect(req.GetInstanceUid()).To(Equal(string(va.Spec.InstanceUID)))
		Expect(req.GetEpoch()).To(BeEquivalentTo(3), "the volume epoch")
		Expect(req.GetMachineEpoch()).To(BeEquivalentTo(7), "the instance's, which is another counter")
		Expect(req.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))

		conn := &corev1alpha1.VolumeConnection{}
		Expect(proto.Unmarshal(va.Status.Context, conn)).To(Succeed())
		Expect(conn.GetCredential()).To(BeEmpty(), "the connection carries none")
	})

	It("waits for the previous binding's revocation, and is retried on its own", func() {
		published()
		h1, h2 := b.newHost("h1"), b.newHost("h2")
		bind(va, 1, h1)
		first := authorizedOn(1, h1)

		b.volumes.HoldRevocation(string(va.UID), true)
		bind(va, 2, h2)
		refused(runtimev1alpha1.ReasonPreviousBindingNotRevoked)
		calls := b.calls.count(authorizeHost)
		Eventually(func() int { return b.calls.count(authorizeHost) }).Should(BeNumerically(">", calls+1), "it is asked again")
		refused(runtimev1alpha1.ReasonPreviousBindingNotRevoked)

		b.volumes.HoldRevocation(string(va.UID), false)
		second := authorizedOn(2, h2)
		Expect(second).NotTo(Equal(first))
		Expect(b.volumes.CheckCredential(string(va.UID), []byte(first))).NotTo(Succeed(), "the earlier host's credential is dead")
	})

	It("is lifted by an incident, and returns once that is resolved", func() {
		published()
		h1 := b.newHost("h1")
		bind(va, 1, h1)
		credential := authorizedOn(1, h1)
		// The backend refuses even to repeat the Publish under an incident of
		// the volume or the provider.
		for scope, target := range map[string]string{
			fake.IncidentScopeHost:     string(h1.UID),
			fake.IncidentScopeVolume:   va.Labels[storagev1alpha1.LabelVolumeUID],
			fake.IncidentScopeProvider: "",
		} {
			By("an incident of scope " + scope)
			b.volumes.Hosts.OpenIncident("i-1", scope, target)
			refused(runtimev1alpha1.ReasonIntegrityIncident)
			b.volumes.Hosts.CloseIncident("i-1")
			Expect(authorizedOn(1, h1)).To(Equal(credential), "the same binding, the same credential")
		}
	})

	It("is not asked for again when the provider knows a newer binding, until there is another", func() {
		published()
		h1, h2 := b.newHost("h1"), b.newHost("h2")
		_, err := b.raw.AuthorizeHost(ctx, &volumeruntimev1alpha1.AuthorizeHostRequest{
			AttachmentId: string(va.UID), VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID], Epoch: 3, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Host: &corev1alpha1.HostIncarnation{Name: h2.Name, Uid: string(h2.UID)}, CellUid: string(va.Spec.CellRef.UID),
			InstanceUid: string(va.Spec.InstanceUID), MachineEpoch: 7, BindingRevision: 2,
		})
		Expect(err).NotTo(HaveOccurred())
		bind(va, 1, h1)
		refused(runtimev1alpha1.ReasonStaleBindingRevision)
		calls, publishes := b.calls.count(authorizeHost), b.calls.count(publish)
		Eventually(func() int { return b.calls.count(publish) }).Should(BeNumerically(">", publishes+2))
		Expect(b.calls.count(authorizeHost)).To(Equal(calls))

		By("the revision the provider has, on another host")
		bind(va, 2, h1)
		refused(runtimev1alpha1.ReasonBindingRevisionConflict)
		bind(va, 3, h1)
		authorizedOn(3, h1)
	})

	It("survives an outage and a restart of the provider", func() {
		stop := published()
		h1 := b.newHost("h1")
		bind(va, 1, h1)
		credential := authorizedOn(1, h1)
		rv := va.ResourceVersion

		b.calls.failWith(authorizeHost, status.Error(codes.Unavailable, "the backend restarts"))
		calls := b.calls.count(authorizeHost)
		Eventually(func() int { return b.calls.count(authorizeHost) }).Should(BeNumerically(">", calls+2))
		Expect(authorizedOf(Default, va)).To(beAuthorized(metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized))
		Expect(va.ResourceVersion).To(Equal(rv), "a call without an answer changes nothing")
		b.calls.failWith(authorizeHost, nil)

		stop()
		publishes := b.calls.count(publish)
		b.start()
		Eventually(func() int { return b.calls.count(publish) }).Should(BeNumerically(">", publishes+2))
		Expect(authorizedOn(1, h1)).To(Equal(credential))
		Expect(va.ResourceVersion).To(Equal(rv))
	})

	It("keeps what is authorized when the host's report goes, and waits for one before the first", func() {
		published()
		gone := runtimev1alpha1.HostReference{Name: "h9", UID: "unreported", Generation: "x"}
		bind(va, 1, gone)
		refused(runtimev1alpha1.ReasonProviderNotReady)
		Expect(b.calls.count(authorizeHost)).To(BeZero())

		h1 := b.newHost("h1")
		bind(va, 2, h1)
		authorizedOn(2, h1)
		rv := va.ResourceVersion
		reports := &runtimev1alpha1.HostProviderStatusList{}
		Expect(central.List(ctx, reports, client.MatchingLabels{storagev1alpha1.LabelVolumePool: b.pool})).To(Succeed())
		Expect(reports.Items).To(HaveLen(1))
		Expect(central.Delete(ctx, &reports.Items[0])).To(Succeed())
		publishes := b.calls.count(publish)
		Eventually(func() int { return b.calls.count(publish) }).Should(BeNumerically(">", publishes+2))
		Expect(authorizedOf(Default, va)).To(beAuthorized(metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized))
		Expect(va.ResourceVersion).To(Equal(rv))
	})

	// A pass of the instance controller from before a release may create a grant
	// of the epoch that ended after the next epoch's is served.
	It("stays with the next epoch's grant when one of the epoch before comes late, which gets none and goes without a Fence", func() {
		published()
		h1 := b.newHost("h1")
		bind(va, 1, h1)
		credential := authorizedOn(1, h1)

		vol := &storagev1alpha1.Volume{}
		Expect(central.Get(ctx, client.ObjectKey{Namespace: va.Namespace, Name: va.Spec.VolumeRef.Name}, vol)).To(Succeed())
		late := newGrant(vol, "web.e0.root", 2, true)
		bind(late, 1, b.newHost("h0"))
		Eventually(func(g Gomega) { g.Expect(readyOf(g, late).Reason).To(Equal(runtimev1alpha1.ReasonSuperseded)) }).Should(Succeed())
		Consistently(func(g Gomega) {
			authorizedOf(g, late)
			g.Expect(late.Status.Authorization).To(BeNil())
			g.Expect(b.volumes.Usable(string(late.UID))).To(BeFalse())
			g.Expect(b.volumes.Usable(string(va.UID))).To(BeTrue())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		Expect(central.Delete(ctx, late)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, client.ObjectKeyFromObject(late), &runtimev1alpha1.VolumeAttachment{}).
			Should(Satisfy(apierrors.IsNotFound))
		Expect(authorizedOn(1, h1)).To(Equal(credential))
		Expect(b.volumes.CheckCredential(string(va.UID), []byte(credential))).To(Succeed())
		Expect(b.calls.fencedVolumes()).To(BeEmpty())
	})

	It("goes with a grant that is superseded", func() {
		published()
		h1 := b.newHost("h1")
		bind(va, 1, h1)
		authorizedOn(1, h1)
		_, err := b.raw.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: "newer", VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID], Epoch: 9, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			g.Expect(authorizedOf(g, va)).To(beAuthorized(metav1.ConditionFalse, runtimev1alpha1.ReasonSuperseded))
			g.Expect(va.Status.Authorization).To(BeNil())
			g.Expect(readyOf(g, va).Reason).To(Equal(runtimev1alpha1.ReasonSuperseded))
		}).Should(Succeed())
	})

	// A pass that read revision 1 gets its answer after the cell bound the
	// grant again: the answer is not written, over the newer binding or
	// over the newer binding's authorization.
	It("never shows a delayed answer for an earlier binding", func() {
		published()()
		h1, h2 := b.newHost("h1"), b.newHost("h2")
		bind(va, 1, h1)
		atFirst := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(va), atFirst)).To(Succeed())
		bind(va, 2, h2)
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(va)}

		late := volumeprovider.NewGrantReconciler(staleCache(atFirst), b.pool, b.calls)
		calls := b.calls.count(authorizeHost)
		_, err := late.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(b.calls.count(authorizeHost)).To(Equal(calls+1), "the backend answered")
		Expect(authorizedOf(Default, va)).To(BeNil())
		Expect(va.Status.Authorization).To(BeNil())

		_, err = volumeprovider.NewGrantReconciler(central, b.pool, b.calls).Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		authorizedOn(2, h2)
		rv := va.ResourceVersion
		_, err = late.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		authorizedOn(2, h2)
		Expect(va.ResourceVersion).To(Equal(rv))
	})
})
