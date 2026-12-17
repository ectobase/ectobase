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
	// API is not available yet.
	Attach func() (cluster.Cluster, error)
	// Add adds the attached cluster to the manager, which starts it.
	Add func(manager.Runnable) error
	// Setup sets up, on the attached cluster, the controllers that need it.
	Setup func(cluster.Cluster) error
	// Interval is the pause between attempts; zero means
	// DefaultAttachInterval.
	Interval time.Duration
}

// Start tries Attach every Interval until it succeeds or ctx ends, then
// adds the cluster and sets up its controllers. It returns nil when ctx
// ends first, and the error of Add or Setup, which stops the broker.
func (a *CentralAttacher) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("central-attacher")
	interval := a.Interval
	if interval <= 0 {
		interval = DefaultAttachInterval
	}
	for {
		c, err := a.Attach()
		if err == nil {
			if err := a.Add(c); err != nil {
				return fmt.Errorf("adding central to the manager: %w", err)
			}
			if err := a.Setup(c); err != nil {
				return err
			}
			log.Info("attached to central's ectobase API")
			return nil
		}
		log.Info("central's ectobase API is not available yet; the pool Leases are still renewed", "error", err.Error(), "retryIn", interval)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (a *CentralAttacher) NeedLeaderElection() bool { return true }
