// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package teststorage runs central's storage for controller test suites: the
// volume scheduler, and a volumeprovider serving one VolumePool on a fake
// VolumeRuntime. Call Start from a Ginkgo BeforeSuite.
package teststorage

import (
	"context"
	"time"

	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/controllers/volumescheduler"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

const (
	// Class is the VolumeClass Start creates; its provisioner is Provisioner,
	// and it allows live migration.
	Class = "standard"
	// Provisioner is the provisioner of Class, which the volumeprovider serves.
	Provisioner = "fake.storage.ectobase.dev"
)

// Storage is the storage Start runs.
type Storage struct {
	// Pool is the VolumePool the volumeprovider serves: 1Ti, reachable from every cell.
	Pool string
	// Backend is the fake VolumeRuntime the volumeprovider drives.
	Backend *fake.VolumeRuntime

	cells     *testenv.ProviderCells
	run, stop func()
}

// Stop ends the volumeprovider's process: nothing renews its Lease, and its
// reports turn stale. The backend stays.
func (s *Storage) Stop() {
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
}

// Restart runs the volumeprovider, unless it runs.
func (s *Storage) Restart() {
	if s.stop == nil {
		s.run()
	}
}

// FindCells restarts the volumeprovider: from now on it finds the cells in central and
// serves them directly as well, which delegation needs, and elects a leader in central
// and in each of them.
func (s *Storage) FindCells(cells *testenv.ProviderCells) {
	s.Stop()
	s.cells = cells
	s.Restart()
}

// Start is StartProvider, and the volume scheduler in a manager of its own,
// for a suite that does not run central's controller manager
// (centralmanager.Assemble).
func Start(ctx context.Context, central client.Client, cfg *rest.Config, scheme *runtime.Scheme, pool string) *Storage {
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect((&volumescheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(gomega.Succeed())
	testenv.RunManager(mgr)
	return StartProvider(ctx, central, cfg, pool)
}

// StartProvider runs a volumeprovider serving pool, against central at cfg
// until the suite ends, without leader election and with a 1s resync. It
// also creates the VolumeClass Class, unless it exists. mutate adjusts the backend
// before it serves.
//
// A volumeprovider's finalizer holds every Volume and VolumeAttachment it
// served until it released them on the backend, so a suite that deletes
// either needs it running.
func StartProvider(ctx context.Context, central client.Client, cfg *rest.Config, pool string, mutate ...func(*fake.VolumeRuntime)) *Storage {
	// The fake implements the writer handoff for the suites' live
	// migrations (design §4.24); a spec withdraws it with
	// Backend.SetCapability.
	backend := fake.NewVolumeRuntime()
	backend.Capabilities[volumeprovider.CapabilityVolumeWriterHandoff] = "true"
	for _, m := range mutate {
		m(backend)
	}
	return start(ctx, central, cfg, pool, Class, storagev1alpha1.VolumeClassSpec{Provisioner: Provisioner, AllowExpansion: true, LiveMigration: true}, backend)
}

// start is StartProvider for backend and a VolumeClass of any name.
func start(ctx context.Context, central client.Client, cfg *rest.Config, pool, class string, spec storagev1alpha1.VolumeClassSpec, backend *fake.VolumeRuntime) *Storage {
	err := central.Create(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{Name: class}, Spec: spec})
	if !apierrors.IsAlreadyExists(err) {
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}
	// The pool is registered with its own provider identity, which the
	// volumeprovider runs as (design §4.26).
	providerCfg := testenv.RegisterVolumePool(ctx, central, cfg, pool, pool)
	conn := fake.Serve(ginkgo.GinkgoT(), backend.Register)
	s := &Storage{Pool: pool, Backend: backend}
	s.run = func() { s.stop = run(providerCfg, pool, spec.Provisioner, conn, s.cells) }
	s.Restart()
	ginkgo.DeferCleanup(s.Stop)
	return s
}

// Serve runs a volumeprovider serving pool on backend as providerCfg's
// identity, without leader election and with a 1s resync, until the suite,
// or the spec that called it, ends.
func Serve(providerCfg *rest.Config, pool, provisioner string, backend *fake.VolumeRuntime, cells *testenv.ProviderCells) {
	ginkgo.DeferCleanup(run(providerCfg, pool, provisioner, fake.Serve(ginkgo.GinkgoT(), backend.Register), cells))
}

// run is Serve on conn, a backend's, until stop.
func run(providerCfg *rest.Config, pool, provisioner string, conn grpc.ClientConnInterface, cells *testenv.ProviderCells) (stop func()) {
	opts := volumeprovider.Options{
		Pool:                  pool,
		Provisioner:           provisioner,
		Capacity:              resource.MustParse("1Ti"),
		Config:                providerCfg,
		VolumeRuntime:         conn,
		ResyncInterval:        time.Second,
		DisableLeaderElection: cells == nil,
	}
	if cells != nil {
		opts.Cells = cells.Open()
	}
	p, err := volumeprovider.New(opts)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer ginkgo.GinkgoRecover()
		defer close(done)
		gomega.Expect(p.Start(pctx)).To(gomega.Succeed())
	}()
	return func() {
		cancel()
		<-done
	}
}

// NewVolume creates a 1Gi Volume of Class named name in namespace.
func NewVolume(ctx context.Context, c client.Client, namespace, name string) *storagev1alpha1.Volume {
	vol := &storagev1alpha1.Volume{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: storagev1alpha1.VolumeSpec{
			VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: Class},
			Size:           resource.MustParse("1Gi"),
		},
	}
	gomega.Expect(c.Create(ctx, vol)).To(gomega.Succeed())
	return vol
}
