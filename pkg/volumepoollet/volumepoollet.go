// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// FieldManager is the server-side-apply field manager of every volumepoollet.
const FieldManager = "ectobase-volumepoollet"

// VolumePoollet is the agent of one VolumePool. Create it with New and run it
// with Start.
type VolumePoollet struct {
	mgr manager.Manager
}

// endpoints is what the pool reporter last learned about the backend's
// VolumeRuntime endpoint. Volumes and grants are reconciled only while it
// is ready.
type endpoints struct {
	ready        atomic.Bool
	capabilities atomic.Pointer[[]string]
}

func (e *endpoints) set(ready bool) { e.ready.Store(ready) }

// Ready reports whether the last check passed and the pool was registered.
func (e *endpoints) Ready() bool { return e.ready.Load() }

// setCapabilities records the pool capabilities the last check gave (see
// PoolCapabilities). The pool reporter sets them before ready, so a volume
// reconciled once the endpoint is ready sees them.
func (e *endpoints) setCapabilities(capabilities []string) {
	c := slices.Clone(capabilities)
	e.capabilities.Store(&c)
}

// Capabilities are the pool capabilities the last check gave.
func (e *endpoints) Capabilities() []string {
	if c := e.capabilities.Load(); c != nil {
		return *c
	}
	return nil
}

// New returns a volumepoollet for the pool opts describes.
func New(opts Options) (*VolumePoollet, error) {
	if err := opts.complete(); err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, storagev1alpha1.AddToScheme, runtimev1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			return nil, err
		}
	}
	mgr, err := ctrl.NewManager(opts.Config, opts.managerOptions(scheme))
	if err != nil {
		return nil, fmt.Errorf("creating the volumepoollet's manager: %w", err)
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
	if err := (&grantReconciler{
		Client:        mgr.GetClient(),
		reader:        mgr.GetAPIReader(),
		pool:          opts.Pool,
		reachableFrom: *opts.ReachableFrom,
		resync:        opts.ResyncInterval,
		callTimeout:   opts.CallTimeout,
		eps:           eps,
		volumes:       backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the grant reconciler: %w", err)
	}
	if err := (&fenceReconciler{
		Client:      mgr.GetClient(),
		pool:        opts.Pool,
		resync:      opts.ResyncInterval,
		callTimeout: opts.CallTimeout,
		eps:         eps,
		volumes:     backend,
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("setting up the fence reconciler: %w", err)
	}
	return &VolumePoollet{mgr: mgr}, nil
}

// Start runs the volumepoollet until ctx is done.
func (p *VolumePoollet) Start(ctx context.Context) error {
	return p.mgr.Start(ctx)
}
