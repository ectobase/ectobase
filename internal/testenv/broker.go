// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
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
	"github.com/ectobase/ectobase/internal/controllers/cell"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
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
	*Process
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
	probes := ProbeAddress()
	mgr, err := ctrl.NewManager(cellEnv.BrokerConfig(), ctrl.Options{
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
