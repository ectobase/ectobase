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
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/celljoin"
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
	// Cell is the ComputeCell this cell is.
	Cell string
	// CentralConfig reaches central as the cell (celljoin.Credential.Config).
	CentralConfig *rest.Config
	// CentralEndpoint is CentralConfig's endpoint (CentralEndpointOf).
	CentralEndpoint runtimev1alpha1.CentralEndpoint
	// LeaseNamespace holds the hosts' Leases, in the cell.
	LeaseNamespace    string
	HeartbeatDuration time.Duration
	// Health is the health report's cadence; its Cell is set to Cell.
	Health Cadence
	// RegistrationInterval and RevalidationInterval pace the registration
	// loop; zero means DefaultRegistrationInterval and
	// DefaultRevalidationInterval.
	RegistrationInterval, RevalidationInterval time.Duration
	// AttachInterval paces the central attacher; zero means
	// DefaultAttachInterval.
	AttachInterval time.Duration
	// DenialGrace bounds how long central's 401s and 403s count as a
	// moment's once the registration was confirmed; zero means
	// DefaultDenialGrace.
	DenialGrace time.Duration
	// Credential keeps the certificate with which CentralConfig reaches
	// central, while the manager runs. Nil: CentralConfig has its own, and
	// CredentialRenewal is not reported.
	Credential *celljoin.Credential
	// ConfigMaps are those of the broker's namespace, in the Kubernetes it runs
	// in: it copies central's trust bundle there, and tells central of the
	// cell's CAs (TrustCopy). Nil: neither, and the cell is never Trusted.
	ConfigMaps corev1client.ConfigMapInterface
	// TrustInterval paces the copy; zero means DefaultTrustInterval.
	TrustInterval time.Duration
	// SyncCheckInterval paces the central synchronization check that
	// execution authority waits for; zero means the heartbeat's renewal
	// interval (a quarter of its duration), at most
	// DefaultSyncCheckInterval.
	SyncCheckInterval time.Duration
	// DisableHealthReports runs no health reporter: a test seam for a
	// broker that renews its heartbeat but cannot report.
	DisableHealthReports bool
}

// Assemble adds to mgr (the cell's manager) the registration loop, the
// heartbeat, the health reporter, and — once registration is confirmed —
// the central attacher with delivery, reflection and capacity. The host
// scheduler and the hostwatch are processes of their own
// (cmd/ectobase-cell-scheduler, cmd/ectobase-cell-controller-manager;
// cell-controllers spec §5.1). The capacity and the health reports read
// the cell's CellConfiguration; while it is missing they report no room
// and no schedulable host, and the readiness check "cell-configuration"
// fails.
// cmd/ectobase-broker and every suite that runs a broker use it; it
// returns the registration loop, whose State the suites read.
func Assemble(mgr ctrl.Manager, c Config) (*RegistrationLoop, error) {
	scheme := mgr.GetScheme()
	// Uncached: the registration and the health report read central's
	// stored state, and a plain client asks central's ectobase API for its
	// REST mapping only when it is used, so it is made while that API is
	// down.
	central, err := client.New(c.CentralConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("central's client: %w", err)
	}
	local, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("the cell's uncached client: %w", err)
	}
	var credential func() celljoin.Status
	if c.Credential != nil {
		if err := mgr.Add(c.Credential); err != nil {
			return nil, err
		}
		credential = c.Credential.Status
	}
	cellConfig := cellconfig.NewReader(mgr.GetClient())
	if err := mgr.AddReadyzCheck("cell-configuration", cellConfig.Check); err != nil {
		return nil, err
	}
	loop := &RegistrationLoop{
		Registration: &Registration{
			Cell: c.Cell, Central: central, Local: local, Endpoint: c.CentralEndpoint, DenialGrace: c.DenialGrace,
		},
		Interval:   c.RegistrationInterval,
		Revalidate: c.RevalidationInterval,
	}
	if err := mgr.Add(loop); err != nil {
		return nil, err
	}
	if c.ConfigMaps != nil {
		if err := mgr.Add(&TrustCopy{Central: central, CellName: c.Cell, Cell: mgr.GetConfig(), Local: c.ConfigMaps,
			Confirmed: loop.Confirmed, Interval: c.TrustInterval,
			// No host migrates live between cells yet: every bundle counts at once.
			Confirm: func(_ context.Context, number int64) (int64, error) { return number, nil }}); err != nil {
			return nil, err
		}
	}
	// The cell's execution authority (M2): renewed with the heartbeat while
	// central synchronization is complete and recent.
	syncCheck := &SyncCheck{Central: central, Cell: local, CellName: c.Cell, Confirmed: loop.Confirmed, Interval: c.syncCheckInterval()}
	if err := mgr.Add(syncCheck); err != nil {
		return nil, err
	}
	if err := mgr.Add(&Heartbeat{Kube: central, Cell: c.Cell, Duration: c.HeartbeatDuration, Holder: loop.Holder,
		Authority: &Authority{Cell: local, Synced: syncCheck.Synced}}); err != nil {
		return nil, err
	}
	// The copies whose delivery the cell refuses (B-frozen): reported on the
	// CellIdentity and, through the health report, to central.
	// A broker that starts leading recomputes them (RefusalRecompute).
	refusals := &DeliveryRefusals{Recompute: true}
	if err := mgr.Add(&DeliveryConditionWriter{Cell: mgr.GetClient(), Refusals: refusals}); err != nil {
		return nil, err
	}
	if !c.DisableHealthReports {
		cadence := c.Health
		cadence.Cell = c.Cell
		if err := mgr.Add(&HealthReporter{
			Central: central, Reader: central, Cell: mgr.GetClient(),
			CellName: c.Cell, LeaseNamespace: c.LeaseNamespace,
			Config: cellConfig.Get, Cadence: cadence, Registered: loop.Confirmed, Credential: credential,
			Refusals: refusals,
		}); err != nil {
			return nil, err
		}
	}
	if err := mgr.Add(&CentralAttacher{
		// Delivery and reflection start only after a registration
		// confirmed at this start (spec §3.5: every (re)start
		// revalidates).
		Attach: func() (cluster.Cluster, error) {
			// A conflict found later ends the process (RegistrationLoop), so
			// what is attached here never outlives the registration.
			if !loop.Confirmed() {
				return nil, errors.New("the cell's registration with central is not confirmed yet")
			}
			return AttachCentral(c.CentralConfig, scheme, c.Cell, 10*time.Second)
		},
		Add:      mgr.Add,
		Interval: c.AttachInterval,
		Setup: func(cc cluster.Cluster) ([]manager.Runnable, error) {
			to := &collector{Manager: mgr}
			if err := (&Reconciler{
				Central:       cc.GetClient(),
				CentralReader: cc.GetAPIReader(),
				Pool:          mgr.GetClient(),
				PoolReader:    mgr.GetAPIReader(),
				CellName:      c.Cell,
				Refusals:      refusals,
				Config:        cellConfig.Get,
			}).SetupWithManager(to, cc); err != nil {
				return nil, fmt.Errorf("setting up the broker: %w", err)
			}
			if err := to.Add(&RefusalRecompute{Refusals: refusals, Central: cc.GetCache(), Pool: mgr.GetCache()}); err != nil {
				return nil, err
			}
			if err := (&ReportReflector{
				Central:       cc.GetClient(),
				CentralReader: cc.GetAPIReader(),
				Pool:          mgr.GetClient(),
				CellName:      c.Cell,
			}).SetupWithManager(to, cc); err != nil {
				return nil, fmt.Errorf("setting up the report reflector: %w", err)
			}
			if err := (&CapacityReporter{
				Central:        cc.GetClient(),
				Pool:           mgr.GetClient(),
				CellName:       c.Cell,
				LeaseNamespace: c.LeaseNamespace,
				Config:         cellConfig.Get,
			}).SetupWithManager(to, cc); err != nil {
				return nil, fmt.Errorf("setting up the capacity reporter: %w", err)
			}
			return to.parts, nil
		},
	}); err != nil {
		return nil, err
	}
	return loop, nil
}

// RegistrationLoop runs a Registration while the broker leads: every
// Interval until it is confirmed, then every Revalidate. It tells the
// heartbeat its holder and the rest of the broker whether the
// registration is confirmed now.
//
// A conflict or a blocked registration never adopts and is retried only
// every ConflictRetry, logged once when the state changes; an operator
// resolves it. Once the cell's identity was confirmed in this process
// (Registered or RegisteredUnconfirmed), a conflict or a blocked
// registration ends the process instead: Start returns the error, which
// stops the manager, so delivery, reflection and capacity reports stop
// with the heartbeat and the health reports. A restarted broker finds the
// conflict at its first pass and stays detached (the attach gate waits for
// Confirmed).
type RegistrationLoop struct {
	Registration *Registration
	// Interval and Revalidate: zero means DefaultRegistrationInterval and
	// DefaultRevalidationInterval. ConflictRetry paces the passes after a
	// conflict or a blocked registration; zero means DefaultConflictRetry.
	Interval, Revalidate, ConflictRetry time.Duration

	mu       sync.Mutex
	state    RegistrationState
	identity types.UID
	err      error
	// confirmed: the identity was confirmed at a pass of this process.
	confirmed bool
}

// DefaultConflictRetry is how often a conflict or a blocked registration is
// tried again.
const DefaultConflictRetry = 30 * time.Second

// errLogEvery is how often the same registration error is logged again.
const errLogEvery = time.Minute

// Start runs the loop until ctx ends, or until a conflict or a blocked
// registration follows a confirmation in this process: then it returns
// the error, and the manager stops.
func (l *RegistrationLoop) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("registration")
	var (
		lastKind   string
		lastErr    string
		lastLogged time.Time
	)
	for {
		state, err := l.Registration.Ensure(ctx)
		if ctx.Err() != nil {
			return nil
		}
		var identity types.UID
		if state != Unregistered {
			if id, ierr := l.Registration.localIdentity(ctx); ierr == nil && id != nil {
				identity = id.UID
			} else if ierr != nil {
				err = errors.Join(err, ierr)
			}
		}
		halted := errors.Is(err, ErrIdentityConflict) || errors.Is(err, ErrRegistrationBlocked)
		l.mu.Lock()
		l.state, l.identity, l.err = state, identity, err
		if state != Unregistered {
			l.confirmed = true
		}
		terminal := halted && l.confirmed
		l.mu.Unlock()

		kind := state.String()
		switch {
		case errors.Is(err, ErrIdentityConflict):
			kind = "IdentityConflict"
		case errors.Is(err, ErrRegistrationBlocked):
			kind = "RegistrationBlocked"
		}
		if terminal {
			log.Error(err, "the cell's registration was confirmed and no longer is: stopping the broker", "state", kind)
			return fmt.Errorf("the cell's registration with central: %w", err)
		}
		// Once per state change; an error of the same state again only if it
		// changed or errLogEvery passed.
		if kind != lastKind || (err != nil && !halted && (err.Error() != lastErr || time.Since(lastLogged) >= errLogEvery)) {
			if err != nil {
				log.Error(err, "registration", "state", kind, "identity", identity)
				lastErr = err.Error()
			} else {
				log.Info("registration", "state", kind, "identity", identity)
			}
			lastLogged = time.Now()
		}
		lastKind = kind

		wait := l.Interval
		if wait <= 0 {
			wait = DefaultRegistrationInterval
		}
		switch {
		case halted:
			if wait = l.ConflictRetry; wait <= 0 {
				wait = DefaultConflictRetry
			}
		case state == Registered:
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

// State returns the last pass's state and error (ErrIdentityConflict,
// ErrRegistrationBlocked, or why central could not confirm).
func (l *RegistrationLoop) State() (RegistrationState, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state, l.err
}

// syncCheckInterval is SyncCheckInterval, or the heartbeat's renewal
// interval, at most DefaultSyncCheckInterval: a renewal then finds a
// synchronization at most two intervals old (SyncCheck.MaxAge).
func (c Config) syncCheckInterval() time.Duration {
	if c.SyncCheckInterval > 0 {
		return c.SyncCheckInterval
	}
	return min((&Heartbeat{Duration: c.HeartbeatDuration}).interval(), DefaultSyncCheckInterval)
}
