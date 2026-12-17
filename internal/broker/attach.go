// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"time"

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
// without it: the pool Lease renewer, the host scheduler and the hostwatch
// need only central's kube-apiserver or the pool cluster, and this runnable
// adds the central cluster and the controllers that need it (Setup) once
// Attach succeeds. It runs only while the broker leads its pool cluster.
type CentralAttacher struct {
	// Attach makes the central cluster; an error means central's ectobase
	// API is not available yet. One attempt cannot be cancelled
	// (cluster.New takes no context), so Attach must bound its own time;
	// the broker's main probes central's discovery with a short timeout
	// before calling NewCentralCluster.
	Attach func() (cluster.Cluster, error)
	// Add adds the attached cluster to the manager, which starts it.
	Add func(manager.Runnable) error
	// Setup sets up, on the attached cluster, the controllers that need it.
	// An error from Add or Setup stops the whole broker, deliberately: it
	// is deterministic (a controller that cannot be built), unlike
	// central's absence, which Attach already covers by retrying.
	Setup func(cluster.Cluster) error
	// Interval is the pause between attempts; zero means
	// DefaultAttachInterval.
	Interval time.Duration
}

// Start tries Attach every Interval until it succeeds or ctx ends, then
// adds the cluster and sets up its controllers. It returns nil at once if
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
			if err := a.Setup(c); err != nil {
				return fmt.Errorf("setting up the controllers on central: %w", err)
			}
			log.Info("attached to central's ectobase API")
			return nil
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
