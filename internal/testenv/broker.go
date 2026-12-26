// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"crypto/rand"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// ReconciledCellPrincipal is the principal of a cell that a CellReconciler
// serves: it waits until the cell, as its ComputeCell is now, may renew its
// heartbeat Lease.
func ReconciledCellPrincipal(ctx context.Context, c client.Client, cellName string) *rest.Config {
	return AsCell(ReconciledCellUser(ctx, c, cellName))
}

// ReconciledCellUser is the user name of cellName's certificate, once the
// CellReconciler lets it renew the cell's Lease.
func ReconciledCellUser(ctx context.Context, c client.Client, cellName string) string {
	var user string
	gomega.Eventually(func(g gomega.Gomega) {
		rb := &rbacv1.RoleBinding{}
		g.Expect(c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: cell.HeartbeatRoleName(cellName)}, rb)).To(gomega.Succeed())
		g.Expect(rb.Subjects).To(gomega.HaveLen(1))
		user = rb.Subjects[0].Name
		// While central's ectobase API is down (a spec's outage) the
		// ComputeCell cannot be read; the binding then has to do.
		cc := &computev1alpha1.ComputeCell{}
		if err := c.Get(ctx, client.ObjectKey{Name: cellName}, cc); err == nil {
			g.Expect(user).To(gomega.Equal(computev1alpha1.CellUserName(cc)))
		}
	}).Should(gomega.Succeed())
	return user
}

// StartBroker runs what cmd/ectobase-broker runs (broker.Assemble) against
// the cell cellEnv with the broker's certificate, and against central with
// c.Credential, or c.CentralConfig (CellPrincipal if both are nil), until the
// returned func is called; the broker stopping by itself (a registration
// conflict) fails the spec. Every call builds a new manager, so a spec can
// stop a cell's broker and start it again. Unset timings are short:
// registration and the exchange of CAs every 500ms, attachment every 200ms, and central is
// asked every second whether it answers.
func StartBroker(cellEnv *Cell, scheme *runtime.Scheme, c broker.Config) (stop func()) {
	b := RunBroker(cellEnv, scheme, c)
	go func() {
		defer ginkgo.GinkgoRecover()
		gomega.Expect(b.Supervise()).To(gomega.Succeed(), "the broker failed")
	}()
	return b.Stop
}

// Broker is a broker RunBroker runs.
type Broker struct {
	// Registration is its registration loop.
	Registration *broker.RegistrationLoop
	*Process
}

// RunBroker is StartBroker for a spec that expects the broker may stop by
// itself: it returns the running broker.
func RunBroker(cellEnv *Cell, scheme *runtime.Scheme, c broker.Config) *Broker {
	ctx := context.Background()
	central := c.CentralConfig
	switch {
	case c.Credential != nil:
		c.CentralConfig, central = c.Credential.Config(), c.Credential.Central()
	case central == nil:
		c.CentralConfig = CellPrincipal(ctx, c.Cell)
		central = c.CentralConfig
	}
	if c.CentralEndpoint.Server == "" {
		e, err := broker.CentralEndpointOf(central)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		c.CentralEndpoint = e
	}
	if c.LeaseNamespace == "" {
		c.LeaseNamespace = runtimev1alpha1.DefaultHostLeaseNamespace
	}
	if c.RegistrationInterval == 0 {
		c.RegistrationInterval = 500 * time.Millisecond
	}
	if c.ConfigMaps == nil {
		c.ConfigMaps = &cellEnv.trust
	}
	if c.TrustInterval == 0 {
		c.TrustInterval = 500 * time.Millisecond
	}
	if c.ContactDuration == 0 {
		c.ContactDuration = 3 * time.Second
	}
	if c.AttachInterval == 0 {
		c.AttachInterval = 200 * time.Millisecond
	}
	// Both of its clients have the binary's rate, unless c.CentralConfig has its own.
	cellConfig := cellEnv.BrokerConfig()
	clientrate.Default(cellConfig, clientrate.Controllers)
	c.CentralConfig = rest.CopyConfig(c.CentralConfig)
	clientrate.Default(c.CentralConfig, clientrate.Controllers)
	// Its readiness checks answer on a port of its own (Broker.Ready).
	probes := ProbeAddress()
	mgr, err := ctrl.NewManager(cellConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: probes,
		// Brokers run one after another, or side by side, in this process:
		// controller names are otherwise unique per process.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		// The same cache as cmd/ectobase-broker: Leases in the lease and the
		// election namespace only.
		Cache: broker.CellCacheOptions(c.LeaseNamespace),
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	loop, err := broker.Assemble(mgr, c)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return &Broker{Registration: loop, Process: runProcess(mgr.Start, probes)}
}

// CellSecrets are the Secrets of the namespace of a cell's broker, in memory: the
// suites and the simulator have no Kubernetes that a cell runs in. It holds one.
type CellSecrets struct {
	// Updated is called with each new state of the Secret; nil: nobody.
	Updated func(*corev1.Secret)

	mu     sync.Mutex
	secret *corev1.Secret
}

var _ celljoin.Secrets = (*CellSecrets)(nil)

// Apply creates or changes the Secret as kubectl apply does: it keeps the keys that
// s does not have.
func (c *CellSecrets) Apply(s *corev1.Secret) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := s.DeepCopy()
	if c.secret != nil {
		next.Data = maps.Clone(c.secret.Data)
		maps.Copy(next.Data, s.Data)
	}
	c.secret = next
}

// Get returns the Secret if it has the name.
func (c *CellSecrets) Get(_ context.Context, name string, _ metav1.GetOptions) (*corev1.Secret, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.secret == nil || c.secret.Name != name {
		return nil, apierrors.NewNotFound(corev1.Resource("secrets"), name)
	}
	return c.secret.DeepCopy(), nil
}

// Update replaces the Secret.
func (c *CellSecrets) Update(_ context.Context, s *corev1.Secret, _ metav1.UpdateOptions) (*corev1.Secret, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.secret = s.DeepCopy()
	if c.Updated != nil {
		c.Updated(s.DeepCopy())
	}
	return s, nil
}

// cellTrust is the ConfigMap of a cell with its copy of central's trust bundle, empty
// at first as the chart makes it, in memory as CellSecrets is.
type cellTrust struct {
	mu   sync.Mutex
	data map[string]string
}

// Get returns the ConfigMap, whatever it is called.
func (c *cellTrust) Get(_ context.Context, name string, _ metav1.GetOptions) (*corev1.ConfigMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: maps.Clone(c.data)}, nil
}

// TrustBundle is what the cell's copy of central's trust bundle has, which its hosts mount.
func (c *Cell) TrustBundle() map[string]string {
	c.trust.mu.Lock()
	defer c.trust.mu.Unlock()
	return maps.Clone(c.trust.data)
}

// Update replaces what is in it.
func (c *cellTrust) Update(_ context.Context, cm *corev1.ConfigMap, _ metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = maps.Clone(cm.Data)
	return cm, nil
}

// JoinSecret makes a join token for cell in central, and is the Secret with which the
// cell joins, as hack/cell-join.sh does: for a program that has no kubectl.
func JoinSecret(ctx context.Context, central client.Client, cfg *rest.Config, cell *computev1alpha1.ComputeCell) *corev1.Secret {
	id, secret := strings.ToLower(rand.Text()[:6]), strings.ToLower(rand.Text()[:16])
	gomega.Expect(central.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: "bootstrap-token-" + id},
		Type:       corev1.SecretTypeBootstrapToken,
		StringData: map[string]string{"token-id": id, "token-secret": secret, "usage-bootstrap-authentication": "true",
			"expiration":        time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
			"auth-extra-groups": computev1alpha1.CellJoinersGroup + "," + computev1alpha1.CellJoinGroupPrefix + cell.Name},
	})).To(gomega.Succeed())
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: celljoin.SecretName}, Data: map[string][]byte{
		celljoin.KeyServer: []byte(cfg.Host), celljoin.KeyCA: cfg.CAData,
		celljoin.KeyUser: []byte(computev1alpha1.CellUserName(cell)), celljoin.KeyToken: []byte(id + "." + secret)}}
}
