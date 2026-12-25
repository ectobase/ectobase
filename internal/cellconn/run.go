// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/election"
	"github.com/ectobase/ectobase/internal/informer"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// ManagerOptions are the options of the manager of one cell's connection, on
// the configuration cfg to the cell named cell: no metrics address, which the
// managers of a process would share, and the Leases in the cell's election
// namespace. electionID is the name of the leader-election Lease, or "" for no
// election. byObject selects what is cached, as the cell's API allows it.
//
// A request that is not a watch times out within half the renew deadline, so
// that a slow API costs a reconcile and never holds it, and a deposed leader's
// write is not sent long after it lost the lead.
func ManagerOptions(cfg *rest.Config, cell, electionID string, byObject map[client.Object]cache.ByObject) (ctrl.Options, error) {
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), runtimev1alpha1.AddToScheme(scheme)); err != nil {
		return ctrl.Options{}, err
	}
	o := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		Controller:              config.Controller{SkipNameValidation: ptr.To(true)},
		RenewDeadline:           ptr.To(election.RenewDeadline),
		GracefulShutdownTimeout: ptr.To(gracefulShutdown),
		Cache:                   cache.Options{NewInformer: informer.Of("cell/" + cell), ByObject: byObject},
		NewClient: func(cfg *rest.Config, options client.Options) (client.Client, error) {
			cfg = rest.CopyConfig(cfg)
			cfg.Timeout = election.RenewDeadline / 2
			// The HTTP client handed over is the cache's, without the timeout.
			options.HTTPClient = nil
			return client.New(cfg, options)
		},
	}
	if electionID == "" {
		return o, nil
	}
	// A cell serves no Events, which controller-runtime's own lock writes.
	lock, err := election.Lock(rest.CopyConfig(cfg), runtimev1alpha1.DefaultElectionNamespace, electionID, election.RenewDeadline)
	if err != nil {
		return ctrl.Options{}, fmt.Errorf("the leader-election lock: %w", err)
	}
	o.LeaderElection, o.LeaderElectionID, o.LeaderElectionNamespace = true, electionID, runtimev1alpha1.DefaultElectionNamespace
	o.LeaderElectionResourceLockInterface, o.LeaderElectionReleaseOnCancel = &lapsingLock{Interface: lock, deadline: election.RenewDeadline}, true
	return o, nil
}

// lapsingLock is a leader-election lock that fails at once when its last
// renewal is older than deadline. The elector gives the Lease up before it
// tells the manager that the lead is lost. While the API does not answer that
// takes a request's timeout, longer than the Lease lasts: the reconcilers would
// run on next to the next leader's.
type lapsingLock struct {
	resourcelock.Interface
	deadline time.Duration
	// renewed is when the last renewal that succeeded began, nil before the
	// first.
	renewed atomic.Pointer[time.Time]
}

func (l *lapsingLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	if at := l.renewed.Load(); at != nil && time.Since(*at) >= l.deadline {
		return nil, nil, fmt.Errorf("the Lease was last renewed %v ago", time.Since(*at).Round(time.Second))
	}
	return l.Interface.Get(ctx)
}

func (l *lapsingLock) Create(ctx context.Context, r resourcelock.LeaderElectionRecord) error {
	return l.write(func() error { return l.Interface.Create(ctx, r) })
}

func (l *lapsingLock) Update(ctx context.Context, r resourcelock.LeaderElectionRecord) error {
	return l.write(func() error { return l.Interface.Update(ctx, r) })
}

func (l *lapsingLock) write(do func() error) error {
	now := time.Now()
	err := do()
	if err == nil {
		l.renewed.Store(&now)
	}
	return err
}

// gracefulShutdown is how long a connection that stops waits for its
// reconciles.
const gracefulShutdown = 15 * time.Second

// Backoff is the rate limiter of a cell's controllers: a failed pass is
// repeated at the latest after resync. Nobody restarts the provider in an
// outage, and controller-runtime's own reaches a quarter of an hour.
func Backoff(resync time.Duration) workqueue.TypedRateLimiter[reconcile.Request] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](5*time.Millisecond, resync)
}

// restartDelay is how long a connection that ended waits before the next one.
const restartDelay = 2 * time.Second

// Connection is one API server a provider serves, central or a cell.
type Connection struct {
	Name string
	// New returns a new manager with everything that runs on it: a manager
	// starts once. That of a cell connects first (see Connect).
	New func(context.Context) (manager.Manager, error)
}

// Served are the cells to connect to, and a channel that is closed when they change:
// providercell.Cells.
type Served interface {
	Served() ([]providercell.Cell, <-chan struct{})
}

// Run serves central, and every cell that cells has at the time, until ctx is done,
// each on its own: one that is down, slow or broken changes nothing for another.
// newCell is New of a cell's Connection.
//
// A manager needs no API server to be created and started: central's tries to
// become leader for as long as its API is unreachable. A cell's is created once
// the cell's API answered (see Connect), which is tried again until then. It ends by
// itself when it loses its Lease, or when a cache does not sync in time after
// it became leader. In a process that serves one API that ends the process;
// here only the connection starts again, with a new manager.
func Run(ctx context.Context, central Connection, cells Served, newCell func(context.Context, providercell.Cell) (manager.Manager, error)) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { central.keep(ctx) })
	type connection struct {
		cell providercell.Cell
		stop context.CancelFunc
		done chan struct{}
	}
	running := map[types.UID]connection{}
	log := ctrl.Log.WithName("provider-connection")
	for {
		served, changed := cells.Served()
		now := map[types.UID]providercell.Cell{}
		for _, c := range served {
			now[c.UID] = c
		}
		// What the next connection to a cell waits for: that its last one ended.
		ended := map[types.UID]chan struct{}{}
		for uid, r := range running {
			c, still := now[uid]
			if still && c.Equal(r.cell) {
				continue
			}
			if still {
				log.Info("the cell has another address or CA: connecting anew", "cell", c.Name, "uid", uid, "server", c.Server)
			} else {
				log.Info("the cell is not served any more: ending the connection", "cell", r.cell.Name, "uid", uid)
			}
			r.stop()
			ended[uid] = r.done
			delete(running, uid)
		}
		for uid, c := range now {
			if _, ok := running[uid]; ok {
				continue
			}
			cctx, cancel := context.WithCancel(ctx)
			r := connection{cell: c, stop: cancel, done: make(chan struct{})}
			running[uid] = r
			last := ended[uid]
			wg.Go(func() {
				defer close(r.done)
				defer cancel()
				if last != nil {
					<-last
				}
				defer wrongCell.DeleteLabelValues(c.Name)
				Connection{Name: "cell/" + c.Name, New: func(ctx context.Context) (manager.Manager, error) { return newCell(ctx, c) }}.keep(cctx)
			})
		}
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		}
	}
}

func (c Connection) keep(ctx context.Context) {
	log := ctrl.Log.WithName("provider-connection").WithValues("connection", c.Name)
	for ctx.Err() == nil {
		mgr, err := c.New(ctx)
		if err == nil {
			err = mgr.Start(ctx)
		}
		if ctx.Err() != nil {
			return
		}
		log.Error(err, "the connection ended; starting it again")
		select {
		case <-ctx.Done():
			return
		case <-time.After(restartDelay):
		}
	}
}
