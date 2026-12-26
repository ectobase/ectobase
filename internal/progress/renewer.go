// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Defaults of a Renewer (cell-controllers plan B D-B6).
const (
	// DefaultDuration is the progress Lease's leaseDurationSeconds.
	DefaultDuration = 20 * time.Second
	// DefaultInterval is how often the Lease is renewed.
	DefaultInterval = 5 * time.Second
	// DefaultStallBound is how long one reconcile may be in flight before
	// the controller counts as stalled (--progress-stall-bound).
	DefaultStallBound = 2 * time.Minute
)

// Renewer renews a controller process's progress Lease, Namespace/Name,
// every Interval, but only while Synced reports its caches synced and
// Tracker reports no reconcile in flight longer than Bound. A process that
// stalls stops renewing; whoever reads the Lease (the broker, by local
// observation) then sees it expire after Duration.
//
// It is a leader-elected runnable: a process that does not lead renews
// nothing. A leader stalled for Bound plus Duration gives up its lead: Start
// returns an error, which stops the manager. Caches that never sync stop
// nothing (a slow first sync is no stall), and once they synced the
// manager's cache never reports them unsynced again: Synced is a one-shot
// latch in practice. That is accepted: the progress Lease is evidence of
// liveness and progress, not of correct reconciliation (spec §4). Add it to the manager whose reconcilers Tracker wraps, and its
// Check to the manager's readiness checks.
type Renewer struct {
	// Client reads and writes the Lease; its identity must be allowed to
	// create and update it (the cell's permission matrix pins each
	// identity's progress Lease).
	Client client.Client
	// Namespace and Name are the Lease's.
	Namespace, Name string
	// Holder is the Lease's holderIdentity; empty means the hostname (the
	// pod's name).
	Holder string
	// Duration is the Lease's duration, rounded up to whole seconds; zero
	// means DefaultDuration.
	Duration time.Duration
	// Interval is how often the Lease is renewed; zero means
	// DefaultInterval.
	Interval time.Duration
	// Bound is how long a reconcile may be in flight; zero means
	// DefaultStallBound.
	Bound time.Duration
	// Tracker records the process's reconciles (Wrap).
	Tracker *Tracker
	// Synced reports whether the process's caches are synced.
	Synced func() bool
	// Ready, when set, must also report true for a renewal: what else the
	// process must have done in its tenure before its progress counts (the
	// cell scheduler: its first allocation classification, design §4.11).
	Ready func() bool
	// Now is the local clock; nil means time.Now. Wrap must be given the
	// same clock.
	Now func() time.Time

	state renewState
}

// Start renews the Lease at once, then every Interval, until ctx is done.
// A failed renewal is logged and tried again on the next tick.
func (r *Renewer) Start(ctx context.Context) error {
	if r.Client == nil || r.Tracker == nil || r.Synced == nil || r.Name == "" || r.Namespace == "" {
		return errors.New("progress: a Renewer needs a Client, a Tracker, Synced, a Namespace and a Name")
	}
	holder := r.Holder
	if holder == "" {
		host, err := os.Hostname()
		if err != nil {
			return fmt.Errorf("progress: the Lease's holder: %w", err)
		}
		holder = host
	}
	r.state.lead()
	defer r.state.unlead()
	log := ctrl.LoggerFrom(ctx).WithValues("lease", r.Namespace+"/"+r.Name)
	ticker := time.NewTicker(r.interval())
	defer ticker.Stop()
	var stalled, waiting bool
	for {
		now := r.now()
		switch {
		case !r.Synced() || (r.Ready != nil && !r.Ready()):
			if !waiting {
				log.Info("caches not synced, or the process not ready: not renewing the progress Lease")
			}
			waiting = true
		// Stalled past the bound and a whole Lease duration on top: whoever
		// reads the Lease has seen it expire. Give up the lead, so a standby
		// takes over: the manager exits on the error and the pod restarts. A
		// hung reconcile must not hold the lead forever.
		case r.Tracker.Stalled(now, r.bound()+r.duration()):
			return fmt.Errorf("progress: a reconcile has been in flight longer than %s plus the progress Lease's duration %s: giving up the lead", r.bound(), r.duration())
		case r.Tracker.Stalled(now, r.bound()):
			if !stalled {
				log.Info("a reconcile has been in flight longer than the stall bound: not renewing the progress Lease", "bound", r.bound())
			}
			stalled = true
		default:
			if stalled {
				log.Info("reconciliation progresses again: renewing the progress Lease")
			}
			stalled, waiting = false, false
			err := func() error {
				ctx, cancel := context.WithTimeout(ctx, r.interval()) // a stuck renewal holds up no later one
				defer cancel()
				return Renew(ctx, r.Client, client.ObjectKey{Namespace: r.Namespace, Name: r.Name}, holder, r.duration(), now)
			}()
			if err != nil {
				log.Error(err, "renewing the progress Lease")
			} else {
				r.state.renewed(now)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: only the leader's progress is reported.
func (r *Renewer) NeedLeaderElection() bool { return true }

// Renew creates or updates the Lease key once, as holder's, for duration (rounded up to
// whole seconds) from now on.
func Renew(ctx context.Context, c client.Client, key client.ObjectKey, holder string, duration time.Duration, now time.Time) error {
	renewTime := metav1.NewMicroTime(now)
	seconds := durationSeconds(duration)
	lease := &coordinationv1.Lease{}
	err := c.Get(ctx, key, lease)
	switch {
	case apierrors.IsNotFound(err):
		lease = &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       &holder,
				LeaseDurationSeconds: &seconds,
				AcquireTime:          &renewTime,
				RenewTime:            &renewTime,
			},
		}
		return c.Create(ctx, lease)
	case err != nil:
		return err
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != holder {
		lease.Spec.HolderIdentity = &holder
		lease.Spec.AcquireTime = &renewTime
	}
	lease.Spec.LeaseDurationSeconds = &seconds
	lease.Spec.RenewTime = &renewTime
	return c.Update(ctx, lease)
}

func (r *Renewer) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Renewer) duration() time.Duration {
	if r.Duration > 0 {
		return r.Duration
	}
	return DefaultDuration
}

func (r *Renewer) interval() time.Duration {
	if r.Interval > 0 {
		return r.Interval
	}
	return DefaultInterval
}

func (r *Renewer) bound() time.Duration {
	if r.Bound > 0 {
		return r.Bound
	}
	return DefaultStallBound
}

// durationSeconds is d in whole seconds, rounded up and at least one, so the
// Lease never claims less time than the renewal relies on.
func durationSeconds(d time.Duration) int32 {
	secs := int64(d / time.Second)
	if d%time.Second > 0 {
		secs++
	}
	return int32(min(max(secs, 1), math.MaxInt32))
}
