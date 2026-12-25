// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celljoin

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
	"k8s.io/client-go/util/certificate"
	"k8s.io/client-go/util/connrotation"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// SecretName is the Secret of the cell's Kubernetes, in the broker's namespace, with
// which the cell reaches central. cell-join.sh writes the first four keys, the broker
// its certificate and key: to apply the script's Secret again keeps those.
const SecretName = "ectobase-cell-central"

// The keys of the Secret SecretName.
const (
	KeyServer = "server" // central's address
	KeyCA     = "ca.crt" // the CA of central's kube-apiserver
	KeyUser   = "user"   // the name for the cell's certificate (CellUserName)
	KeyToken  = "token"  // the join token
)

var (
	// ErrNotJoined: the cell has no Secret SecretName.
	ErrNotJoined = errors.New("the cell has not joined central: apply the Secret " + SecretName + " that cell-join.sh prints")
	// ErrNoCertificate is the error of each request to central while the cell has no valid
	// certificate.
	ErrNoCertificate = errors.New("the cell has no valid certificate for central")
	// ErrCentralChanged ends Start: the Secret names another address or CA of central.
	ErrCentralChanged = errors.New("the address or the CA of central has changed: starting again with it")
)

// Secrets are what a Credential does with the Secrets of the broker's namespace.
type Secrets interface {
	Get(ctx context.Context, name string, o metav1.GetOptions) (*corev1.Secret, error)
	Update(ctx context.Context, s *corev1.Secret, o metav1.UpdateOptions) (*corev1.Secret, error)
}

// Options are what a Credential is loaded with.
type Options struct {
	Secrets Secrets
	// Cell is the cell whose certificate it has to be.
	Cell string
	// Interval is how often the Secret is read; zero means 10 s.
	Interval time.Duration
	// Dial and Wrap are those of every connection and request to central; nil: none.
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	Wrap transport.WrapperFunc
}

// Credential is a cell's certificate for central: it asks for the first one with the
// join token, for each further one with the certificate itself, and keeps them in the
// Secret SecretName. When the Secret gets another name, for a cell that joins again, it
// asks for a certificate of that name with the token that came with it, and uses the
// one it has until then. Add it to the broker's manager.
type Credential struct {
	o       Options
	server  string
	ca      []byte
	manager certificate.Manager
	conns   *connrotation.Dialer
	rt      http.RoundTripper

	mu          sync.Mutex
	user, token string
	leaf        *x509.Certificate
	failing     time.Time
	// loaded is the certificate that the Secret had at the start.
	loaded *tls.Certificate
}

// Load reads the Secret SecretName; ErrNotJoined if there is none.
func Load(ctx context.Context, o Options) (*Credential, error) {
	if o.Interval <= 0 {
		o.Interval = 10 * time.Second
	}
	s, err := o.Secrets.Get(ctx, SecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ErrNotJoined
	}
	if err != nil {
		return nil, fmt.Errorf("reading the Secret %s: %w", SecretName, err)
	}
	c := &Credential{o: o, server: string(s.Data[KeyServer]), ca: s.Data[KeyCA]}
	if err := c.read(s); err != nil {
		return nil, err
	}
	if crt := s.Data[corev1.TLSCertKey]; len(crt) != 0 {
		pair, err := tls.X509KeyPair(crt, s.Data[corev1.TLSPrivateKeyKey])
		if err != nil {
			return nil, fmt.Errorf("the certificate in the Secret %s: %w", SecretName, err)
		}
		c.loaded, c.leaf = &pair, pair.Leaf
	}
	c.manager, err = certificate.NewManager(&certificate.Config{
		Name: "central", SignerName: certificatesv1.KubeAPIServerClientSignerName,
		GetTemplate: c.template, ClientsetFn: c.requester, CertificateStore: (*store)(c),
		Usages:                  []certificatesv1.KeyUsage{certificatesv1.UsageDigitalSignature, certificatesv1.UsageClientAuth},
		CertificateRenewFailure: (*failures)(c),
	})
	if err != nil {
		return nil, err
	}
	tlsConfig, err := rest.TLSConfigFor(c.Central())
	if err != nil {
		return nil, fmt.Errorf("the CA of central in the Secret %s: %w", SecretName, err)
	}
	tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		if crt := c.manager.Current(); crt != nil {
			return crt, nil
		}
		return nil, ErrNoCertificate
	}
	dial := o.Dial
	if dial == nil {
		// As client-go's.
		dial = (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	}
	c.conns = connrotation.NewDialer(dial)
	c.rt = utilnet.SetTransportDefaults(&http.Transport{Proxy: http.ProxyFromEnvironment, TLSHandshakeTimeout: 10 * time.Second,
		TLSClientConfig: tlsConfig, MaxIdleConnsPerHost: 25, DialContext: c.conns.DialContext})
	return c, nil
}

// read takes the name and the token over from s.
func (c *Credential) read(s *corev1.Secret) error {
	user := string(s.Data[KeyUser])
	if cell, ok := computev1alpha1.CellOfUser(user); !ok || cell != c.o.Cell {
		return fmt.Errorf("the Secret %s is for %q, this is cell %s", SecretName, user, c.o.Cell)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.user, c.token = user, string(s.Data[KeyToken])
	return nil
}

// Central is central's address and CA, with no identity.
func (c *Credential) Central() *rest.Config {
	return &rest.Config{Host: c.server, TLSClientConfig: rest.TLSClientConfig{CAData: c.ca}}
}

// Config reaches central with the certificate that the cell has at each request.
func (c *Credential) Config() *rest.Config {
	return &rest.Config{Host: c.server, Transport: (*roundTripper)(c), WrapTransport: c.o.Wrap}
}

// Status is what is known of the certificate.
type Status struct {
	// NotBefore and NotAfter are zero while the cell never had one.
	NotBefore, NotAfter time.Time
	// Failing is since when every attempt at a new one has failed; zero if the last
	// did not.
	Failing time.Time
}

// Status returns the certificate's status.
func (c *Credential) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := Status{Failing: c.failing}
	if c.leaf != nil {
		s.NotBefore, s.NotAfter = c.leaf.NotBefore, c.leaf.NotAfter
	}
	return s
}

// NeedLeaderElection is false: a broker that waits to lead has a certificate too.
func (*Credential) NeedLeaderElection() bool { return false }

// Start keeps the certificate until ctx ends. It returns ErrCentralChanged when the
// Secret has another address or CA of central: all clients were made with these.
func (c *Credential) Start(ctx context.Context) error {
	c.manager.Start()
	defer c.manager.Stop()
	log := ctrl.LoggerFrom(ctx).WithName("central-certificate")
	used, reread := c.manager.Current(), time.Now().Add(c.o.Interval)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
		// A connection keeps the certificate that it was opened with.
		if now := c.manager.Current(); now != nil && now != used {
			used = now
			c.conns.CloseAll()
			log.Info("the cell has a new certificate for central", "user", now.Leaf.Subject.CommonName, "until", now.Leaf.NotAfter)
		}
		if time.Now().Before(reread) {
			continue
		}
		reread = time.Now().Add(c.o.Interval)
		gctx, cancel := context.WithTimeout(ctx, c.o.Interval)
		s, err := c.o.Secrets.Get(gctx, SecretName, metav1.GetOptions{})
		cancel()
		if err == nil {
			if string(s.Data[KeyServer]) != c.server || !bytes.Equal(s.Data[KeyCA], c.ca) {
				return ErrCentralChanged
			}
			err = c.read(s)
		}
		if err != nil && ctx.Err() == nil {
			log.Error(err, "reading the Secret of the cell's join; going on with what the broker has")
		}
	}
}

func (c *Credential) template() *x509.CertificateRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &x509.CertificateRequest{Subject: pkix.Name{CommonName: c.user, Organization: []string{computev1alpha1.CellsGroup}}}
}

// requester asks for certificates: with the present one if it is of the wanted name,
// otherwise with the join token.
func (c *Credential) requester(current *tls.Certificate) (kubernetes.Interface, error) {
	c.mu.Lock()
	user, token := c.user, c.token
	c.mu.Unlock()
	if current != nil && current.Leaf.Subject.CommonName == user {
		return kubernetes.NewForConfig(c.Config())
	}
	cfg := c.Central()
	cfg.BearerToken, cfg.Dial, cfg.WrapTransport = token, c.o.Dial, c.o.Wrap
	return kubernetes.NewForConfig(cfg)
}

// store is the certificate.Store of a Credential.
type store Credential

// Current is the certificate that the Secret had at the start.
func (s *store) Current() (*tls.Certificate, error) {
	if s.loaded == nil {
		none := certificate.NoCertKeyError("the Secret " + SecretName + " has no certificate yet")
		return nil, &none
	}
	return s.loaded, nil
}

// Update writes a new certificate into the Secret.
func (s *store) Update(crt, key []byte) (*tls.Certificate, error) {
	pair, err := tls.X509KeyPair(crt, key)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		secret, err := s.o.Secrets.Get(ctx, SecretName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if secret.Data == nil {
			secret.Data = map[string][]byte{}
		}
		secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey] = crt, key
		_, err = s.o.Secrets.Update(ctx, secret, metav1.UpdateOptions{})
		return err
	}); err != nil {
		return nil, fmt.Errorf("writing the certificate into the Secret %s: %w", SecretName, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaf, s.failing = pair.Leaf, time.Time{}
	return &pair, nil
}

// failures is told of each attempt at a new certificate that failed.
type failures Credential

// Inc records the first since the last success.
func (f *failures) Inc() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing.IsZero() {
		f.failing = time.Now()
	}
}

// roundTripper is the transport of Config.
type roundTripper Credential

func (t *roundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	// An open connection has the certificate that was valid when it was opened.
	if t.manager.Current() == nil {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, ErrNoCertificate
	}
	return t.rt.RoundTrip(r)
}

// WrappedRoundTripper is for apimachinery's util/net.
func (t *roundTripper) WrappedRoundTripper() http.RoundTripper { return t.rt }
