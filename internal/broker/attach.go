// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// DefaultAttachInterval is how often a CentralAttacher tries again, unless
// configured otherwise.
const DefaultAttachInterval = 5 * time.Second

// CentralAttacher attaches the broker to central's ectobase API once that
// API answers. The central cluster's cache needs the REST mapping of
// runtime.ectobase.dev to be built, so it cannot be made while central's
// aggregated apiserver is down; a broker that waited for it before starting
// would leave its pools' Leases unrenewed for the whole outage, and central
// would declare the pools Lost once it is back. So the broker starts
// without it: the heartbeat needs only central's kube-apiserver, and this
// runnable adds the central cluster and runs the controllers that need it (Setup)
// once Attach succeeds. It runs only while the broker leads its pool cluster.
//
// It runs them itself and does not add them to the manager: a manager that is
// stopped while runnables are added to it one after the other can block itself
// until its grace period is over (controller-runtime 0.25.3, runnableGroup).
type CentralAttacher struct {
	// Attach makes the central cluster; an error means central's ectobase
	// API is not available yet. One attempt cannot be cancelled
	// (cluster.New takes no context), so Attach must bound its own time;
	// the broker's main probes central's discovery with a short timeout
	// before calling NewCentralCluster.
	Attach func() (cluster.Cluster, error)
	// Add adds the attached cluster to the manager, which starts it.
	Add func(manager.Runnable) error
	// Setup sets up, on the attached cluster, the controllers that need it, and
	// returns them and whatever else is to run with them.
	// An error from Add or Setup stops the whole broker, deliberately: it
	// is deterministic (a controller that cannot be built), unlike
	// central's absence, which Attach already covers by retrying.
	Setup func(cluster.Cluster) ([]manager.Runnable, error)
	// Interval is the pause between attempts; zero means
	// DefaultAttachInterval.
	Interval time.Duration
}

// Start tries Attach every Interval until it succeeds or ctx ends, then
// adds the cluster and runs what Setup returns until ctx ends. If one of them
// fails, the others are ended too, and then the broker. It returns nil at once if
// ctx is already done, and nil if ctx ends during an attempt or while
// waiting between attempts, without adding anything;
// a broker shutting down is not an error. It returns the error of Add or
// Setup, which stops the broker.
func (a *CentralAttacher) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return nil
	}
	log := ctrl.LoggerFrom(ctx).WithName("central-attacher")
	interval := a.interval()
	t := time.NewTimer(interval)
	defer t.Stop()
	for {
		c, err := a.Attach()
		if err == nil {
			// A broker shut down during the attempt: the manager is
			// stopping its runnables and would refuse the cluster.
			if ctx.Err() != nil {
				return nil
			}
			if err := a.Add(c); err != nil {
				return fmt.Errorf("adding central to the manager: %w", err)
			}
			parts, err := a.Setup(c)
			if err != nil {
				return fmt.Errorf("setting up the controllers on central: %w", err)
			}
			log.Info("attached to central's ectobase API")
			group, ctx := errgroup.WithContext(ctx)
			for _, part := range parts {
				group.Go(func() error { return part.Start(ctx) })
			}
			return group.Wait()
		}
		log.Info("central's ectobase API is not available yet; the pool Leases are still renewed", "error", err.Error(), "retryIn", interval)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			t.Reset(interval)
		}
	}
}

// interval is the pause between attempts; zero means DefaultAttachInterval.
func (a *CentralAttacher) interval() time.Duration {
	if a.Interval > 0 {
		return a.Interval
	}
	return DefaultAttachInterval
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (a *CentralAttacher) NeedLeaderElection() bool { return true }

// collector is a manager whose Add only collects: what is set up on it is for its
// caller to run.
type collector struct {
	manager.Manager
	parts []manager.Runnable
}

func (c *collector) Add(r manager.Runnable) error {
	c.parts = append(c.parts, r)
	return nil
}
