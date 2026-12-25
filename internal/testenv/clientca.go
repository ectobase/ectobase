// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// ClientCA is the CA of a kube-apiserver's clients whose key is known, unlike that of
// envtest's own: so certificates can be signed for requests. It is an envtest.Authn, for
// an API server's SecureServing.Authn before the start. CertFile and KeyFile are what
// kube-controller-manager signs with.
type ClientCA struct {
	CertFile, KeyFile string

	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

var _ envtest.Authn = (*ClientCA)(nil)

// NewClientCA returns a new CA with its files in dir.
func NewClientCA(dir string) *ClientCA {
	key := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	ca := &ClientCA{CertFile: filepath.Join(dir, "clients-ca.crt"), KeyFile: filepath.Join(dir, "clients-ca.key"),
		cert: must(cert.NewSelfSignedCACert(cert.Config{CommonName: "central's clients"}, key)), key: key}
	for file, data := range map[string][]byte{ca.CertFile: certPEM(ca.cert.Raw), ca.KeyFile: must(keyutil.MarshalPrivateKeyToPEM(key))} {
		if err := os.WriteFile(file, data, 0o600); err != nil {
			panic(err)
		}
	}
	return ca
}

// Configure has kube-apiserver trust the CA, and take join tokens.
func (ca *ClientCA) Configure(_ string, args *envtest.Arguments) error {
	args.Set("client-ca-file", ca.CertFile).Set("enable-bootstrap-token-auth", "true")
	return nil
}

// Start and Stop have nothing to do.
func (*ClientCA) Start() error { return nil }
func (*ClientCA) Stop() error  { return nil }

// AddUser is base with a certificate of user.
func (ca *ClientCA) AddUser(user envtest.User, base *rest.Config) (*rest.Config, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	cfg := rest.CopyConfig(base)
	cfg.CertData = ca.sign(pkix.Name{CommonName: user.Name, Organization: user.Groups}, &key.PublicKey, 24*time.Hour)
	cfg.KeyData, err = keyutil.MarshalPrivateKeyToPEM(key)
	return cfg, err
}

// sign is a client certificate of subject, valid for life.
func (ca *ClientCA) sign(subject pkix.Name, key any, life time.Duration) []byte {
	now := time.Now()
	return certPEM(must(x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: must(rand.Int(rand.Reader, big.NewInt(1<<62))), Subject: subject, NotBefore: now, NotAfter: now.Add(life),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, ca.cert, key, ca.key)))
}

func certPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: cert.CertificateBlockType, Bytes: der})
}

// SignRequests signs approved requests for client certificates, valid for life, until ctx
// ends: what kube-controller-manager does, which envtest does not have.
func (ca *ClientCA) SignRequests(ctx context.Context, admin kubernetes.Interface, life time.Duration) {
	requests := admin.CertificatesV1().CertificateSigningRequests()
	for ; ctx.Err() == nil; time.Sleep(100 * time.Millisecond) {
		l, err := requests.List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		for _, r := range l.Items {
			if r.Spec.SignerName != certificatesv1.KubeAPIServerClientSignerName || len(r.Status.Certificate) != 0 ||
				!slices.ContainsFunc(r.Status.Conditions, func(c certificatesv1.CertificateSigningRequestCondition) bool {
					return c.Type == certificatesv1.CertificateApproved
				}) {
				continue
			}
			block, _ := pem.Decode(r.Spec.Request)
			req := must(x509.ParseCertificateRequest(block.Bytes))
			r.Status.Certificate = ca.sign(req.Subject, req.PublicKey, life)
			// A conflict or a central that is away: the next round.
			_, _ = requests.UpdateStatus(ctx, &r, metav1.UpdateOptions{})
		}
	}
}
