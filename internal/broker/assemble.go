// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/hostwatch"
)

const (
	// DefaultRegistrationInterval is how often registration is tried
	// until it is confirmed.
	DefaultRegistrationInterval = 5 * time.Second
	// DefaultRevalidationInterval is how often a confirmed registration
	// is revalidated.
	DefaultRevalidationInterval = time.Minute
)

// Config is what one cell's broker runs with.
type Config struct {
	// Cell is the ComputeCell this cell is; Pool its designated pool.
	Cell, Pool string
	// CentralConfig reaches central as the cell's principal (its token
	// file kept fresh by the credential agent).
	CentralConfig *rest.Config
	// CentralEndpoint is CentralConfig's endpoint (CentralEndpointOf).
	CentralEndpoint runtimev1alpha1.CentralEndpoint
	// LeaseNamespace holds the hosts' Leases, in the cell.
	LeaseNamespace     string
	HostGrace          time.Duration
	LostHostQuarantine time.Duration
	HeartbeatDuration  time.Duration
	// Health is the health report's cadence; its Cell is set to Cell.
	Health Cadence
	// RegistrationInterval and RevalidationInterval pace the registration
	// loop; zero means DefaultRegistrationInterval and
	// DefaultRevalidationInterval.
	RegistrationInterval, RevalidationInterval time.Duration
	// AttachInterval paces the central attacher; zero means
	// DefaultAttachInterval.
	AttachInterval time.Duration
	// CredentialStatus is the credential agent's status file of the
	// central token; empty: none (CredentialRenewal Unknown).
	CredentialStatus string
	// DisableHealthReports runs no health reporter: a test seam for a
	// broker that renews its heartbeat but cannot report.
	DisableHealthReports bool
}

// Assemble adds to mgr (the cell's manager) the registration loop, the
// heartbeat, the health reporter, and — once registration is confirmed —
// the central attacher with delivery, reflection and capacity; the host
// scheduler and hostwatch run on the cell until plan B moves them out.
// cmd/ectobase-broker and every suite that runs a broker use it.
func Assemble(mgr ctrl.Manager, c Config) error {
	scheme := mgr.GetScheme()
	// Uncached: the registration and the health report read central's
	// stored state, and a plain client asks central's ectobase API for its
	// REST mapping only when it is used, so it is made while that API is
	// down.
	central, err := client.New(c.CentralConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("central's client: %w", err)
	}
	cs, err := kubernetes.NewForConfig(c.CentralConfig)
	if err != nil {
		return fmt.Errorf("central's Kubernetes client: %w", err)
	}
	local, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("the cell's uncached client: %w", err)
	}
	loop := &RegistrationLoop{
		Registration: &Registration{
			Cell: c.Cell, Central: central, Local: local, Endpoint: c.CentralEndpoint,
			Principal: func(ctx context.Context) (types.UID, error) { return Principal(ctx, cs, c.Cell) },
		},
		Interval:   c.RegistrationInterval,
		Revalidate: c.RevalidationInterval,
	}
	if err := mgr.Add(loop); err != nil {
		return err
	}
	if err := mgr.Add(&Heartbeat{Kube: central, Cell: c.Cell, Duration: c.HeartbeatDuration, Holder: loop.Holder}); err != nil {
		return err
	}
	if !c.DisableHealthReports {
		cadence := c.Health
		cadence.Cell = c.Cell
		if err := mgr.Add(&HealthReporter{
			Central: central, Reader: central, Cell: mgr.GetClient(),
			CellName: c.Cell, Pool: c.Pool, LeaseNamespace: c.LeaseNamespace,
			Quarantine: c.LostHostQuarantine, Cadence: cadence, Registered: loop.Confirmed, CredentialStatus: c.CredentialStatus,
		}); err != nil {
			return err
		}
	}
	if err := mgr.Add(&CentralAttacher{
		// Delivery and reflection start only after a registration
		// confirmed at this start (spec §3.5: every (re)start
		// revalidates).
		Attach: func() (cluster.Cluster, error) {
			if !loop.Confirmed() {
				return nil, errors.New("the cell's registration with central is not confirmed yet")
			}
			return AttachCentral(c.CentralConfig, scheme, c.Cell, c.Pool, 10*time.Second)
		},
		Add:      mgr.Add,
		Interval: c.AttachInterval,
		Setup: func(cc cluster.Cluster) error {
			if err := (&Reconciler{
				Central:       cc.GetClient(),
				CentralReader: cc.GetAPIReader(),
				Pool:          mgr.GetClient(),
				PoolReader:    mgr.GetAPIReader(),
				PoolName:      c.Pool,
			}).SetupWithManager(mgr, cc); err != nil {
				return fmt.Errorf("setting up the broker: %w", err)
			}
			if err := (&CapacityReporter{
				Central:            cc.GetClient(),
				Pool:               mgr.GetClient(),
				PoolName:           c.Pool,
				LeaseNamespace:     c.LeaseNamespace,
				LostHostQuarantine: c.LostHostQuarantine,
			}).SetupWithManager(mgr, cc); err != nil {
				return fmt.Errorf("setting up the capacity reporter: %w", err)
			}
			return nil
		},
	}); err != nil {
		return err
	}
	if err := (&hostscheduler.Reconciler{
		Client:             mgr.GetClient(),
		LeaseNamespace:     c.LeaseNamespace,
		LostHostQuarantine: c.LostHostQuarantine,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the host scheduler: %w", err)
	}
	if err := (&hostwatch.Reconciler{
		Client:         mgr.GetClient(),
		LeaseNamespace: c.LeaseNamespace,
		Grace:          c.HostGrace,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setting up the hostwatch: %w", err)
	}
	return nil
}

// RegistrationLoop runs a Registration while the broker leads: every
// Interval until it is confirmed, then every Revalidate. A conflict or a
// blocked registration is logged and retried at Interval: it never
// adopts, and an operator resolves it. It tells the heartbeat its holder
// and the rest of the broker whether the registration is confirmed now.
type RegistrationLoop struct {
	Registration *Registration
	// Interval and Revalidate: zero means DefaultRegistrationInterval and
	// DefaultRevalidationInterval.
	Interval, Revalidate time.Duration

	mu       sync.Mutex
	state    RegistrationState
	identity types.UID
}

// Start runs the loop until ctx ends.
func (l *RegistrationLoop) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("registration")
	for {
		state, err := l.Registration.Ensure(ctx)
		var identity types.UID
		if state != Unregistered {
			if id, ierr := l.Registration.localIdentity(ctx); ierr == nil && id != nil {
				identity = id.UID
			} else if ierr != nil {
				err = errors.Join(err, ierr)
			}
		}
		l.mu.Lock()
		changed := l.state != state
		l.state, l.identity = state, identity
		l.mu.Unlock()
		if err != nil && ctx.Err() == nil {
			log.Error(err, "registering with central", "state", state.String())
		} else if changed {
			log.Info("registration", "state", state.String(), "identity", identity)
		}
		wait := l.Interval
		if wait <= 0 {
			wait = DefaultRegistrationInterval
		}
		if state == Registered {
			if wait = l.Revalidate; wait <= 0 {
				wait = DefaultRevalidationInterval
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (l *RegistrationLoop) NeedLeaderElection() bool { return true }

// Holder returns the cell's CellIdentity UID while its registration was
// confirmed (now, or before while central's ectobase API is unreachable):
// the heartbeat's holder.
func (l *RegistrationLoop) Holder() (types.UID, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.identity, l.state != Unregistered && l.identity != ""
}

// Confirmed reports whether central confirmed the registration at the last
// pass.
func (l *RegistrationLoop) Confirmed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state == Registered
}
