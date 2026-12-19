// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	poolGrace      = 4 * time.Second
	healthDeadline = 3 * time.Second
	clusterRole    = "ectobase-cell"
)

var central client.Client

func TestCell(t *testing.T) {
	SetDefaultEventuallyTimeout(15 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "cell reconciler suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cfg := testenv.Start(scheme)
	central = c
	testenv.CreateCellNamespaces(ctx, central, clusterRole)

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	Expect(err).NotTo(HaveOccurred())
	Expect((&cell.Reconciler{
		Client:         mgr.GetClient(),
		APIReader:      mgr.GetAPIReader(),
		PoolGrace:      poolGrace,
		HealthDeadline: healthDeadline,
	}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
})

// newCell creates the ComputeCell name designated to pool and the pool,
// bound back to it, as an operator does.
func newCell(ctx context.Context, name, pool string) (*computev1alpha1.ComputeCell, *computev1alpha1.MachinePool) {
	return testenv.CreateCell(ctx, central, name, pool, nil)
}

// register records the cell's registration as its broker would, naming
// identity and the principal's ServiceAccount (once it exists).
func register(ctx context.Context, cc *computev1alpha1.ComputeCell, identity string) {
	testenv.RegisterCell(ctx, central, cc, identity)
}

// renew renews the cell's heartbeat Lease as holder, for seconds.
func renew(ctx context.Context, name, holder string, seconds int32) {
	testenv.RenewCellLease(ctx, central, name, holder, seconds, time.Now())
}

// condition returns cc's condition t as it is now.
func condition(ctx context.Context, cc *computev1alpha1.ComputeCell, t string) func() metav1.ConditionStatus {
	return func() metav1.ConditionStatus {
		got := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKeyFromObject(cc), got); err != nil {
			return ""
		}
		for _, c := range got.Status.Conditions {
			if c.Type == t {
				return c.Status
			}
		}
		return ""
	}
}

// reason returns the reason of cc's condition t as it is now.
func reason(ctx context.Context, cc *computev1alpha1.ComputeCell, t string) func() string {
	return func() string {
		got := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKeyFromObject(cc), got); err != nil {
			return ""
		}
		for _, c := range got.Status.Conditions {
			if c.Type == t {
				return c.Reason
			}
		}
		return ""
	}
}
