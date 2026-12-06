// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"math"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// DefaultPoolLeaseDuration is the duration of a pool's Lease in central,
// unless configured otherwise (--pool-lease-duration).
const DefaultPoolLeaseDuration = 40 * time.Second

// PoolLeaseRenewer renews, in central, the Lease of every pool the broker
// serves: pool-<name> in Namespace, every Duration/4 (recovery spec §3).
// Central's lifecycle controller declares a pool Lost once its Lease stayed
// expired longer than the pool grace period. It runs only while the broker
// leads its pool cluster, as everything else the broker does.
type PoolLeaseRenewer struct {
	// Central writes central's Leases.
	Central client.Client
	// Pools are the pools this broker serves.
	Pools sets.Set[string]
	// Namespace holds the pools' Leases in central.
	Namespace string
	// Duration is each Lease's duration, rounded up to whole seconds. Zero
	// means DefaultPoolLeaseDuration.
	Duration time.Duration
}

// Start renews every pool's Lease at once, then every Duration/4, until ctx
// is done. A failed renewal is logged and tried again on the next tick.
func (r *PoolLeaseRenewer) Start(ctx context.Context) error {
	ticker := time.NewTicker(r.interval())
	defer ticker.Stop()
	for {
		r.renewAll(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (r *PoolLeaseRenewer) NeedLeaderElection() bool { return true }

// renewAll renews every pool's Lease. Each apply is bounded by the renewal
// interval, so a stuck one holds up neither the other pools nor the next
// tick.
func (r *PoolLeaseRenewer) renewAll(ctx context.Context) {
	for _, pool := range sets.List(r.Pools) {
		r.renew(ctx, pool)
	}
}

func (r *PoolLeaseRenewer) renew(ctx context.Context, pool string) {
	ctx, cancel := context.WithTimeout(ctx, r.interval())
	defer cancel()
	lease := coordinationv1ac.Lease(runtimev1alpha1.PoolLeaseName(pool), r.Namespace).
		WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(FieldManager).
			WithLeaseDurationSeconds(durationSeconds(r.duration())).
			WithRenewTime(metav1.NewMicroTime(time.Now())))
	if err := r.Central.Apply(ctx, lease, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "renewing the pool's Lease in central", "pool", pool)
	}
}

func (r *PoolLeaseRenewer) duration() time.Duration {
	if r.Duration > 0 {
		return r.Duration
	}
	return DefaultPoolLeaseDuration
}

// interval is how often the Leases are renewed, a quarter of their duration,
// and how long one renewal may take.
func (r *PoolLeaseRenewer) interval() time.Duration {
	return max(r.duration()/4, time.Millisecond)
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
