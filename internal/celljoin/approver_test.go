// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celljoin_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"net/url"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/testenv"
)

// template is the request for the certificate of user.
func template(user string, groups ...string) *x509.CertificateRequest {
	return &x509.CertificateRequest{Subject: pkix.Name{CommonName: user, Organization: groups}}
}

// ask asks for the certificate as whoever kube is.
func ask(ctx context.Context, kube kubernetes.Interface, t *x509.CertificateRequest, usages ...certificatesv1.KeyUsage) (*certificatesv1.CertificateSigningRequest, error) {
	GinkgoHelper()
	if len(usages) == 0 {
		usages = []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature, certificatesv1.UsageClientAuth}
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	der, err := x509.CreateCertificateRequest(rand.Reader, t, key)
	Expect(err).NotTo(HaveOccurred())
	return kube.CertificatesV1().CertificateSigningRequests().Create(ctx, &certificatesv1.CertificateSigningRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "cell-"},
		Spec: certificatesv1.CertificateSigningRequestSpec{Request: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}),
			SignerName: certificatesv1.KubeAPIServerClientSignerName, Usages: usages}}, metav1.CreateOptions{})
}

// answer waits for the one condition of r, and is its type and message.
func answer(ctx context.Context, r *certificatesv1.CertificateSigningRequest) (certificatesv1.RequestConditionType, string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		var err error
		r, err = admin.CertificatesV1().CertificateSigningRequests().Get(ctx, r.Name, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(r.Status.Conditions).To(HaveLen(1))
	}).Should(Succeed())
	c := r.Status.Conditions[0]
	Expect(c.Reason).To(Equal(celljoin.ConditionReason))
	return c.Type, c.Message
}

var _ = Describe("The approver of the cells' certificates", func() {
	var (
		cell, other *computev1alpha1.ComputeCell
		joiner      kubernetes.Interface
	)
	BeforeEach(func(ctx context.Context) {
		name := "a" + strings.ToLower(rand.Text()[:8])
		cell = testenv.CreateCell(ctx, central.Client, name, nil)
		other = testenv.CreateCell(ctx, central.Client, name+"-b", nil)
		joiner = kubernetes.NewForConfigOrDie(tokenConfig(join(ctx, name)))
	})
	// as is the cell with a certificate of user.
	as := func(user string) kubernetes.Interface {
		cfg, err := central.Clients.AddUser(envtest.User{Name: user, Groups: []string{computev1alpha1.CellsGroup}}, central.Config)
		Expect(err).NotTo(HaveOccurred())
		return kubernetes.NewForConfigOrDie(cfg)
	}
	user := func() string { return computev1alpha1.CellUserName(cell) }

	It("approves the cell's own certificate, for its join token and for the certificate itself", func(ctx context.Context) {
		for _, kube := range []kubernetes.Interface{joiner, as(user())} {
			r, err := ask(ctx, kube, template(user(), computev1alpha1.CellsGroup))
			Expect(err).NotTo(HaveOccurred())
			t, message := answer(ctx, r)
			Expect(t).To(Equal(certificatesv1.CertificateApproved), message)
		}
	})

	It("denies everything else that a cell asks for", func(ctx context.Context) {
		withName, withURI, withUnit := template(user(), computev1alpha1.CellsGroup), template(user(), computev1alpha1.CellsGroup), template(user(), computev1alpha1.CellsGroup)
		withName.DNSNames = []string{"kube-apiserver"}
		withURI.URIs = []*url.URL{{Scheme: "spiffe", Host: "central"}}
		withUnit.Subject.OrganizationalUnit = []string{"x"}
		unknown := cell.DeepCopy()
		unknown.Name += "-x"
		higher := cell.DeepCopy()
		higher.Spec.CredentialGeneration++
		recreated := cell.DeepCopy()
		recreated.UID = "another"
		for _, kube := range map[string]kubernetes.Interface{"the join token": joiner, "the certificate": as(user())} {
			for what, t := range map[string]*x509.CertificateRequest{
				"another cell":     template(computev1alpha1.CellUserName(other), computev1alpha1.CellsGroup),
				"an unknown cell":  template(computev1alpha1.CellUserName(unknown), computev1alpha1.CellsGroup),
				"another number":   template(computev1alpha1.CellUserName(higher), computev1alpha1.CellsGroup),
				"another UID":      template(computev1alpha1.CellUserName(recreated), computev1alpha1.CellsGroup),
				"an administrator": template("kubernetes-admin", "kubeadm:cluster-admins"),
				"one more group":   template(user(), computev1alpha1.CellsGroup, "kubeadm:cluster-admins"),
				"another group":    template(user(), "kubeadm:cluster-admins"),
				"no group":         template(user()),
				"a DNS name":       withName, "a URI": withURI, "a unit": withUnit,
			} {
				r, err := ask(ctx, kube, t)
				Expect(err).NotTo(HaveOccurred(), what)
				got, _ := answer(ctx, r)
				Expect(got).To(Equal(certificatesv1.CertificateDenied), what)
			}
			r, err := ask(ctx, kube, template(user(), computev1alpha1.CellsGroup), certificatesv1.UsageClientAuth, certificatesv1.UsageServerAuth)
			// kube-apiserver's signer may refuse the usage by itself.
			if err == nil {
				got, _ := answer(ctx, r)
				Expect(got).To(Equal(certificatesv1.CertificateDenied))
			}
			// And it does not approve for itself.
			r.Status.Conditions = []certificatesv1.CertificateSigningRequestCondition{{Type: certificatesv1.CertificateApproved, Status: corev1.ConditionTrue, Reason: "Me"}}
			_, err = kube.CertificatesV1().CertificateSigningRequests().UpdateApproval(ctx, r.Name, r, metav1.UpdateOptions{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		}
	})

	It("denies a certificate of an earlier number, and every one of a revoked cell", func(ctx context.Context) {
		before := user()
		Expect(central.Client.Get(ctx, client.ObjectKeyFromObject(cell), cell)).To(Succeed())
		cell.Spec.CredentialGeneration = 1
		Expect(central.Client.Update(ctx, cell)).To(Succeed())
		for _, want := range []string{before, user()} {
			r, err := ask(ctx, as(before), template(want, computev1alpha1.CellsGroup))
			Expect(err).NotTo(HaveOccurred())
			got, _ := answer(ctx, r)
			Expect(got).To(Equal(certificatesv1.CertificateDenied))
		}
		cell.Spec.CredentialGeneration = 0
		Expect(central.Client.Update(ctx, cell)).To(MatchError(ContainSubstring("only ever raised")))
		cell.Spec.CredentialGeneration, cell.Spec.Revoked = 1, true
		Expect(central.Client.Update(ctx, cell)).To(Succeed())
		for _, kube := range []kubernetes.Interface{joiner, as(user())} {
			r, err := ask(ctx, kube, template(user(), computev1alpha1.CellsGroup))
			Expect(err).NotTo(HaveOccurred())
			got, message := answer(ctx, r)
			Expect(got).To(Equal(certificatesv1.CertificateDenied))
			Expect(message).To(ContainSubstring("revoked"))
		}
	})

	It("leaves a join by hand and other people's requests alone", func(ctx context.Context) {
		byHand := kubernetes.NewForConfigOrDie(tokenConfig(join(ctx, cell.Name, "--approve-by-hand")))
		for _, kube := range []kubernetes.Interface{byHand, admin} {
			r, err := ask(ctx, kube, template(user(), computev1alpha1.CellsGroup))
			Expect(err).NotTo(HaveOccurred())
			Consistently(func(g Gomega) {
				r, err := admin.CertificatesV1().CertificateSigningRequests().Get(ctx, r.Name, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(r.Status.Conditions).To(BeEmpty())
			}).WithTimeout(2 * time.Second).Should(Succeed())
		}
	})
})
