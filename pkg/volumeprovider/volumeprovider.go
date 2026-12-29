// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// FieldManager is the server-side-apply field manager of every volumeprovider.
const FieldManager = "ectobase-volumeprovider"

// VolumeProvider is the agent of one VolumePool. Create it with New and run it
// with Start.
type VolumeProvider struct {
	opts Options
	// cells is what the cells' side knows of the backend. It is checked by
	// this process itself: central's check needs central.
	cells *cellEndpoint
}

// endpoints is what the pool reporter last learned about the backend's
// VolumeRuntime endpoint. Volumes and grants are reconciled only while it
// is ready.
//
// Readiness and capabilities are one state, recorded and read together, so no
// reconcile sees a ready endpoint without its capabilities (and refuses a
// sourced Volume for it). A failed check says nothing of what the backend
// supports: the capabilities stay those of the last one that passed, as on
// the pool's status (PoolStatus).
type endpoints struct {
	state atomic.Pointer[endpointState]
	// All cell managers wait on the same channel for the next recovery.
	mu        sync.Mutex
	recovered chan struct{}
}

// endpointState is what is known after a check.
type endpointState struct {
	// ready reports whether the check passed and the pool was registered.
	ready bool
	// capabilities are the pool capabilities that the last check that passed
	// gave (see PoolCapabilities); none before the first.
	capabilities []string
}

// record stores a check's outcome; capabilities count only if it is ready. One
// goroutine records.
func (e *endpoints) record(ready bool, capabilities []string) {
	if !ready {
		capabilities = e.load().capabilities
	}
	before := e.state.Swap(&endpointState{ready: ready, capabilities: slices.Clone(capabilities)})
	if ready && before != nil && !before.ready {
		e.mu.Lock()
		if e.recovered != nil {
			close(e.recovered)
			e.recovered = nil
		}
		e.mu.Unlock()
	}
}

// nextRecovery closes once the endpoint comes back. A stopped manager
// simply stops listening. The endpoint keeps no list of cells.
func (e *endpoints) nextRecovery() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.recovered == nil {
		e.recovered = make(chan struct{})
	}
	return e.recovered
}

// load returns the last outcome recorded; not ready before the first.
func (e *endpoints) load() endpointState {
	if s := e.state.Load(); s != nil {
		return *s
	}
	return endpointState{}
}

// Ready reports whether the last check passed and the pool was registered.
func (e *endpoints) Ready() bool { return e.load().ready }

// New returns a volumeprovider for the pool opts describes.
func New(opts Options) (*VolumeProvider, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	return &VolumeProvider{opts: opts, cells: &cellEndpoint{conn: opts.VolumeRuntime, interval: opts.ResyncInterval, timeout: opts.CallTimeout}}, nil
}

// Start runs the volumeprovider until ctx is done. Without cells it also ends,
// with an error, when it loses its leader election or cannot read central. With
// cells it goes on: see cellconn.Run.
func (p *VolumeProvider) Start(ctx context.Context) error {
	if p.opts.Cells == nil {
		mgr, err := newCentral(ctx, p.opts)
		if err != nil {
			return err
		}
		return mgr.Start(ctx)
	}
	go p.cells.run(ctx)
	central := cellconn.Connection{Name: "central", New: func(ctx context.Context) (manager.Manager, error) { return newCentral(ctx, p.opts) }}
	return cellconn.Run(ctx, central, p.opts.Cells, func(ctx context.Context, cell providercell.Cell) (manager.Manager, error) {
		return newCell(ctx, p.opts, cell, &p.cells.endpoints)
	})
}

// apis is what a reconciler takes of the manager it runs in.
type apis interface {
	GetClient() client.Client
	GetAPIReader() client.Reader
}

// grantReconciler and fenceReconciler make the reconcilers of central's side or of a
// cell's: both get the same Options. backend is a cellconn.Conn's in a cell.
func (o *Options) grantReconciler(mgr apis, inCell bool, eps *endpoints, backend volumeruntimev1alpha1.VolumeRuntimeClient) *grantReconciler {
	return &grantReconciler{
		Client:        mgr.GetClient(),
		inCell:        inCell,
		reader:        mgr.GetAPIReader(),
		pool:          o.Pool,
		reachableFrom: *o.ReachableFrom,
		resync:        o.ResyncInterval,
		refresh:       o.GrantRefreshInterval,
		callTimeout:   o.CallTimeout,
		eps:           eps,
		volumes:       backend,

		handoverDeadline: o.HandoverDeadline,
	}
}

func (o *Options) fenceReconciler(mgr apis, inCell bool, eps *endpoints, backend volumeruntimev1alpha1.VolumeRuntimeClient) *fenceReconciler {
	return &fenceReconciler{
		Client:      mgr.GetClient(),
		inCell:      inCell,
		pool:        o.Pool,
		resync:      o.ResyncInterval,
		callTimeout: o.CallTimeout,
		eps:         eps,
		volumes:     backend,
	}
}

// newCentral returns a manager that serves central.
func newCentral(ctx context.Context, opts Options) (manager.Manager, error) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, computev1alpha1.AddToScheme, storagev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	mgr, err := ctrl.NewManager(opts.Config, opts.managerOptions(ctx, scheme))
	if err != nil {
		return nil, fmt.Errorf("creating the volumeprovider's manager: %w", err)
	}
	if opts.Cells != nil {
		if err := opts.Cells.Discover(mgr); err != nil {
			return nil, fmt.Errorf("adding the discovery of the cells: %w", err)
		}
	}
	eps := &endpoints{}

	// The pool's own reconcile is kicked once at start: until the pool is
	// registered, no event names it.
	kick := make(chan event.GenericEvent, 1)
	kick <- event.GenericEvent{Object: &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: opts.Pool}}}
	if err := (&poolReporter{
		Client: mgr.GetClient(),
		reader: mgr.GetAPIReader(),
		opts:   opts,
		eps:    eps,
	}).SetupWithManager(mgr, kick); err != nil {
		return nil, fmt.Errorf("setting up the pool reporter: %w", err)
	}
	lease := &providerreport.Lease{Client: mgr.GetClient(), Reader: mgr.GetAPIReader(),
		Namespace: opts.ProviderLeaseNamespace, Name: runtimev1alpha1.VolumeProviderLeaseName(opts.Pool)}
	if err := mgr.Add(lease); err != nil {
		return nil, fmt.Errorf("adding the provider Lease: %w", err)
	}
	backend := volumeruntimev1alpha1.NewVolumeRuntimeClient(opts.VolumeRuntime)
	if err := (&volumeReconciler{
		Client:      mgr.GetClient(),
		reader:      mgr.GetAPIReader(),
		pool:        opts.Pool,
		resync:      opts.ResyncInterval,
		callTimeout: opts.CallTimeout,
		eps:         eps,
		volumes:     backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the volume reconciler: %w", err)
	}
	if err := opts.grantReconciler(mgr, false, eps, backend).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the grant reconciler: %w", err)
	}
	if err := opts.fenceReconciler(mgr, false, eps, backend).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	// The pool's readiness per host incarnation (design §4.26, plan B PR.3).
	if err := (&providerreport.Reporter{
		Client:   mgr.GetClient(),
		Kind:     runtimev1alpha1.ProviderVolumePool,
		Name:     opts.Pool,
		Selector: labels.SelectorFromSet(labels.Set{storagev1alpha1.LabelVolumePool: opts.Pool}),
		UID: func(ctx context.Context) (types.UID, error) {
			p := &storagev1alpha1.VolumePool{}
			if err := mgr.GetClient().Get(ctx, client.ObjectKey{Name: opts.Pool}, p); err != nil {
				return "", client.IgnoreNotFound(err)
			}
			return p.UID, nil
		},
		Assess: func(ctx context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			resp, err := backend.AssessHosts(ctx, &volumeruntimev1alpha1.AssessHostsRequest{Hosts: hosts})
			return resp.GetHosts(), err
		},
		Advance:     lease.Advance,
		Resync:      opts.ResyncInterval,
		CallTimeout: opts.CallTimeout,
	}).SetupWithManager(mgr, "volumeprovider-reports"); err != nil {
		return nil, fmt.Errorf("setting up the host reports: %w", err)
	}
	return mgr, nil
}
