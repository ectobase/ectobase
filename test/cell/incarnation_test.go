// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"crypto/x509"
	"encoding/pem"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/cellserver/authn"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// B7.4b.15 Step 5 (cell allocation and fencing design §4.20, T4): a host
// sees only what is bound to its Host's current incarnation, at the
// freshness each operation needs. A recreated Host under the same name
// sees nothing of its predecessor's, through a GET (the barrier decides,
// not the object's revision), a LIST, an open watch (ended at the Host's
// revocation) or a resume from before it (410).
var _ = Describe("the hypervisor boundary per Host incarnation", func() {
	It("shows a host nothing of its Host's earlier incarnation, by GET, LIST, open watch or resume", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		inst := bindInstance(ctx, ns, "web.e1", h)
		grantForIn(ctx, admin, inst, h, "eth0")
		hc := versioned.NewForConfigOrDie(cell.HostConfig(h)).RuntimeV1alpha1()

		By("the current incarnation sees its instance and grant")
		_, err := hc.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		w := watchList(ctx, cell, h, ns)
		defer w.Stop()
		evs, closed := changes(w, 3*time.Second)
		Expect(closed).To(BeFalse())
		Expect(names(evs)).To(ConsistOf("ADDED web.e1.eth0"))
		list, err := hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(HaveLen(1))
		before := list.ResourceVersion

		By("the Host deleted and registered again: a new incarnation")
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		Expect(admin.Delete(ctx, host)).To(Succeed())
		registerHost(ctx, h)
		again := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, again)).To(Succeed())
		Expect(again.UID).NotTo(Equal(host.UID))

		By("the open watch ends at the Host's revocation, delivering nothing")
		evs, closed = changes(w, 10*time.Second)
		Expect(closed).To(BeTrue())
		Expect(evs).To(BeEmpty())

		By("a GET of the unchanged instance and grant is 404: the barrier decides, not their revisions")
		_, err = hc.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "instance: %v", err)
		_, err = hc.NetworkAttachments(ns).Get(ctx, "web.e1.eth0", metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "grant: %v", err)

		By("a LIST omits them; a resume from before the recreation is 410")
		list, err = hc.NetworkAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.Items).To(BeEmpty())
		_, err = hc.NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h, ResourceVersion: before})
		Expect(apierrors.IsResourceExpired(err) || apierrors.IsGone(err)).To(BeTrue(), "resume: %v", err)

		By("a relist shows only the new incarnation's: nothing")
		w2 := watchList(ctx, cell, h, ns)
		defer w2.Stop()
		evs, closed = changes(w2, 3*time.Second)
		Expect(closed).To(BeFalse())
		Expect(evs).To(BeEmpty())
	})
})

// fingerprintOf is the fingerprint of cfg's client certificate.
func fingerprintOf(cfg *rest.Config) string {
	GinkgoHelper()
	b, _ := pem.Decode(cfg.TLSClientConfig.CertData)
	c, err := x509.ParseCertificate(b.Bytes)
	Expect(err).NotTo(HaveOccurred())
	return authn.Fingerprint(c)
}

// B7.4b.15 Step 6 (design §4.20, T3): a cell admin retires a hypervisor
// certificate with a RevokedHostCredential named after its fingerprint.
// Its creation ends every open watch of the host, and the certificate is
// refused from then on, for reads and writes; a renewed certificate of
// the same host keeps working. /readyz/fence?revision=R tells when a
// replica has applied the retirement.
var _ = Describe("a retired hypervisor credential", func() {
	It("ends the host's open watches and refuses the certificate, not a renewed one", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		inst := bindInstance(ctx, ns, "web.e1", h)
		grantForIn(ctx, admin, inst, h, "eth0")
		old, renewed := cell.HostConfig(h), cell.HostConfig(h)
		oldClient := versioned.NewForConfigOrDie(old).RuntimeV1alpha1()
		w, err := oldClient.NetworkAttachments(ns).Watch(ctx, metav1.ListOptions{LabelSelector: hostSel + h})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()
		evs, closed := changes(w, 2*time.Second)
		Expect(closed).To(BeFalse())
		Expect(names(evs)).To(ConsistOf("ADDED web.e1.eth0"))

		By("a cell admin retiring the old certificate")
		cred := &runtimev1alpha1.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: fingerprintOf(old)},
			Spec: runtimev1alpha1.RevokedHostCredentialSpec{Host: h, RevokedAt: metav1.Now(), Reason: "test",
				NotAfter: metav1.NewTime(time.Now().Add(time.Hour))}}
		Expect(admin.Create(ctx, cred)).To(Succeed())
		evs, closed = changes(w, 10*time.Second)
		Expect(closed).To(BeTrue(), "the open watch ends at the retirement")
		Expect(evs).To(BeEmpty())

		By("the replica reports the retirement applied")
		rev := cred.ResourceVersion
		Eventually(func() int {
			res := versioned.NewForConfigOrDie(cell.AdminConfig()).RuntimeV1alpha1().RESTClient().Get().AbsPath("/readyz/fence").
				Param("revision", rev).Do(ctx)
			var code int
			res.StatusCode(&code)
			return code
		}).Should(Equal(200))

		By("the old certificate refused for reads and writes, the renewed one served")
		_, err = oldClient.MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(apierrors.IsUnauthorized(err)).To(BeTrue(), "a read: %v", err)
		_, err = oldClient.Hosts().Get(ctx, h, metav1.GetOptions{})
		Expect(apierrors.IsUnauthorized(err)).To(BeTrue(), "a read of its own Host: %v", err)
		_, err = versioned.NewForConfigOrDie(renewed).RuntimeV1alpha1().MachineInstances(ns).Get(ctx, "web.e1", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred(), "the renewed certificate")

		By("the retirement deleted only after the certificate expired")
		err = admin.Delete(ctx, cred)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("notAfter"))
	})
})
