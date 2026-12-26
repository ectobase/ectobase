// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// grace is the hostwatch's host grace period in this suite.
const grace = 2 * time.Second

// frozenLeases is a Lease namespace the suite's hostwatch does not read, for
// the spec that drives a hostwatch of its own.
const frozenLeases = "frozen-leases"

var pool client.Client

// manager writes as the suite's hostwatch does: as the cell controller manager, in the one
// tenure that the suite holds. Another cell.Fenced would take the election Lease from it.
var manager client.Client

// cellEnv is the suite's cell: its hosts' identities hold copies (Hold).
var cellEnv *testenv.Cell

// suiteCache reads what the suite's hostwatch reads: its manager's cache.
var suiteCache client.Reader

// suiteBrake is what the suite's hostwatch reads past its cache with, the brake (Brake)
// too. While it is held, the brake answers nothing, and that hostwatch writes no
// recovery request for a spec whose own hostwatch does: a cell has one, and the two see
// other Leases.
var suiteBrake = &heldReader{}

type heldReader struct {
	client.Reader
	held atomic.Bool
}

func (r *heldReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, hosts := list.(*runtimev1alpha1.HostList); hosts && r.held.Load() {
		return errors.New("held by a spec with a hostwatch of its own")
	}
	return r.Reader.List(ctx, list, opts...)
}

// probes is the address of the suite hostwatch's health probes.
var probes string

func TestHostwatch(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "hostwatch suite")
}

var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	scheme := testenv.Scheme()
	c, cell := testenv.StartCellClient(scheme)
	pool, cellEnv = c, cell

	// The hostwatch runs as the cell controller manager (cell-controllers
	// spec §5.1), assembled as cmd/ectobase-cell-controller-manager
	// assembles it: with its progress Lease and its readiness checks.
	probes = testenv.ProbeAddress()
	cfg := cell.Fenced(ctx, cell.ControllerManagerConfig(), policy.GroupCellControllerManager)
	var err error
	manager, err = client.New(cfg, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: probes,
		Cache:                  testenv.LeaseCache(runtimev1alpha1.DefaultHostLeaseNamespace, runtimev1alpha1.DefaultElectionNamespace)})
	Expect(err).NotTo(HaveOccurred())
	suiteCache = mgr.GetClient()
	testenv.SetCellConfiguration(ctx, pool, cellConfiguration(grace))
	suiteBrake.Reader = mgr.GetAPIReader()
	Expect(hostwatch.Assemble(mgr, hostwatch.Options{LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace, APIReader: suiteBrake})).To(Succeed())
	testenv.RunManager(mgr)
})

// cellConfiguration is the cell's default configuration with the host
// grace period grace, and a clock skew bound below it.
func cellConfiguration(grace time.Duration) runtimev1alpha1.CellConfigurationSpec {
	spec := testenv.DefaultCellConfiguration()
	spec.HostGracePeriod.Duration = grace
	spec.MaxClockSkew.Duration = min(spec.MaxClockSkew.Duration, grace/4)
	return spec
}

// graceOf is a configuration reader that reads the default configuration
// with the host grace period grace, for a spec's own hostwatch.
func graceOf(grace time.Duration) func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
	return func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
		return cellConfiguration(grace), nil
	}
}
