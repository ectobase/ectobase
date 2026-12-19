// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

// ReconciledCellPrincipal is CellPrincipal for a cell whose ServiceAccount
// the CellReconciler makes: it waits until the CellReconciler made it for
// the ComputeCell cellName now is (its cell-uid label), so the token is
// never minted for a ServiceAccount the CellReconciler then replaces.
func ReconciledCellPrincipal(ctx context.Context, c client.Client, cellName string) *rest.Config {
	gomega.Eventually(func(g gomega.Gomega) {
		sa := &corev1.ServiceAccount{}
		g.Expect(c.Get(ctx, client.ObjectKey{Namespace: computev1alpha1.CellNamespace, Name: cellName}, sa)).To(gomega.Succeed())
		g.Expect(sa.Labels).To(gomega.HaveKeyWithValue(cell.LabelCell, cellName))
		// While central's ectobase API is down (a spec's outage) the
		// ComputeCell cannot be read; the label then has to do.
		cc := &computev1alpha1.ComputeCell{}
		if err := c.Get(ctx, client.ObjectKey{Name: cellName}, cc); err == nil {
			g.Expect(sa.Labels).To(gomega.HaveKeyWithValue(cell.LabelCellUID, string(cc.UID)))
		}
	}).Should(gomega.Succeed())
	cfg, _ := CellPrincipal(ctx, cellName)
	return cfg
}

// StartBroker runs what cmd/ectobase-broker runs (broker.Assemble) against
// the cell cellEnv with the broker's certificate, and against central with
// c.CentralConfig, a cell principal's (CellPrincipal if nil), until the
// returned func is called; the broker stopping by itself (a registration
// conflict) fails the spec. Every call builds a new manager, so a spec can
// stop a cell's broker and start it again. Unset timings are short:
// registration every 500ms, attachment every 200ms.
func StartBroker(cellEnv *Cell, scheme *runtime.Scheme, c broker.Config) (stop func()) {
	b := RunBroker(cellEnv, scheme, c)
	go func() {
		defer ginkgo.GinkgoRecover()
		<-b.Exited()
		gomega.Expect(b.Err()).To(gomega.Succeed(), "the broker stopped by itself")
	}()
	return b.Stop
}

// Broker is a broker RunBroker runs.
type Broker struct {
	// Registration is its registration loop.
	Registration *broker.RegistrationLoop

	probes string
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	once   sync.Once
}

// Ready returns the HTTP status of the broker's readiness check named
// check (its manager's /readyz/<check>), 0 if it cannot be reached.
func (b *Broker) Ready(check string) int {
	resp, err := http.Get(fmt.Sprintf("http://%s/readyz/%s", b.probes, check))
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
}

// Stop stops the broker and waits until it has.
func (b *Broker) Stop() {
	b.once.Do(func() {
		b.cancel()
		<-b.done
	})
}

// Exited is closed once the broker stopped, by Stop or by itself.
func (b *Broker) Exited() <-chan struct{} { return b.done }

// Err is why the broker stopped: nil after Stop, the manager's error if it
// stopped by itself. Read it once Exited is closed.
func (b *Broker) Err() error {
	<-b.done
	return b.err
}

// RunBroker is StartBroker for a spec that expects the broker may stop by
// itself: it returns the running broker.
func RunBroker(cellEnv *Cell, scheme *runtime.Scheme, c broker.Config) *Broker {
	ctx := context.Background()
	if c.CentralConfig == nil {
		c.CentralConfig, _ = CellPrincipal(ctx, c.Cell)
	}
	if c.CentralEndpoint.Server == "" {
		e, err := broker.CentralEndpointOf(c.CentralConfig)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		c.CentralEndpoint = e
	}
	if c.LeaseNamespace == "" {
		c.LeaseNamespace = runtimev1alpha1.DefaultHostLeaseNamespace
	}
	if c.RegistrationInterval == 0 {
		c.RegistrationInterval = 500 * time.Millisecond
	}
	if c.AttachInterval == 0 {
		c.AttachInterval = 200 * time.Millisecond
	}
	// Its readiness checks answer on a port of its own (Broker.Ready).
	probes := fmt.Sprintf("127.0.0.1:%d", freePort())
	mgr, err := ctrl.NewManager(cellEnv.BrokerConfig(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: probes,
		// Brokers run one after another, or side by side, in this process:
		// controller names are otherwise unique per process.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		// The same manager options as cmd/ectobase-broker: Leases are cached
		// in the lease namespace only.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{c.LeaseNamespace: {}}},
		}},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	loop, err := broker.Assemble(mgr, c)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	mctx, cancel := context.WithCancel(ctx)
	b := &Broker{Registration: loop, probes: probes, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(b.done)
		b.err = mgr.Start(mctx)
	}()
	return b
}
