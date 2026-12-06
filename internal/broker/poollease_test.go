// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPoolLeaseRenewerRenewsOneLeasePerPool(t *testing.T) {
	var applied []*coordinationv1ac.LeaseApplyConfiguration
	centralClient := crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			applied = append(applied, obj.(*coordinationv1ac.LeaseApplyConfiguration))
			return nil
		},
	}).Build()
	r := &PoolLeaseRenewer{Central: centralClient, Pools: sets.New("pool-b", "pool-a"), Namespace: "ectobase-system", Duration: 5500 * time.Millisecond}
	if !r.NeedLeaderElection() {
		t.Fatal("only the leading broker may renew its pools' Leases")
	}

	before := time.Now()
	r.renewAll(context.Background())
	if len(applied) != 2 {
		t.Fatalf("%d Leases renewed, want one per pool", len(applied))
	}
	for i, pool := range []string{"pool-a", "pool-b"} {
		l := applied[i]
		if *l.Name != "pool-"+pool || *l.Namespace != "ectobase-system" {
			t.Errorf("Lease %d is %s/%s, want ectobase-system/pool-%s", i, *l.Namespace, *l.Name, pool)
		}
		if *l.Spec.LeaseDurationSeconds != 6 {
			t.Errorf("duration %ds, want 5.5s rounded up to 6", *l.Spec.LeaseDurationSeconds)
		}
		if *l.Spec.HolderIdentity != FieldManager {
			t.Errorf("holder %q, want %q", *l.Spec.HolderIdentity, FieldManager)
		}
		if l.Spec.RenewTime.Time.Before(before.Truncate(time.Microsecond)) {
			t.Errorf("renewed at %v, before the renewal began (%v)", l.Spec.RenewTime, before)
		}
	}
}

// countingCentral records every Lease apply and the context it came with;
// block makes the apply for that pool's Lease wait until its context ends.
type countingCentral struct {
	mu      sync.Mutex
	applies []time.Time
	pools   []string
	ctxs    []context.Context
	block   string
}

func (c *countingCentral) client() client.Client {
	return crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(ctx context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			l := obj.(*coordinationv1ac.LeaseApplyConfiguration)
			c.mu.Lock()
			c.applies = append(c.applies, time.Now())
			c.pools = append(c.pools, *l.Name)
			c.ctxs = append(c.ctxs, ctx)
			c.mu.Unlock()
			if *l.Name == "pool-"+c.block {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	}).Build()
}

func (c *countingCentral) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.applies)
}

// TestPoolLeaseRenewerRenewsAtAQuarterOfTheDuration pins the renewal
// interval: a renewer that renewed only once per duration would leave its
// Lease expired between two renewals at the slightest delay.
func TestPoolLeaseRenewerRenewsAtAQuarterOfTheDuration(t *testing.T) {
	central := &countingCentral{}
	r := &PoolLeaseRenewer{Central: central.client(), Pools: sets.New("pool-a"), Namespace: "ectobase-system", Duration: 4 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Start(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	began := time.Now()
	for central.count() < 3 {
		if time.Since(began) > 3*time.Second {
			t.Fatalf("%d renewals within 3s of a 4s Lease, want one at once and then one every second", central.count())
		}
		time.Sleep(10 * time.Millisecond)
	}
	central.mu.Lock()
	defer central.mu.Unlock()
	if gap := central.applies[2].Sub(central.applies[1]); gap < 900*time.Millisecond || gap > 1500*time.Millisecond {
		t.Fatalf("renewed %v apart, want a quarter of the 4s duration", gap)
	}
}

// TestPoolLeaseRenewerDefaultsAZeroDuration pins that a renewer left without
// a duration renews with the default one instead of panicking.
func TestPoolLeaseRenewerDefaultsAZeroDuration(t *testing.T) {
	var applied *coordinationv1ac.LeaseApplyConfiguration
	centralClient := crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			applied = obj.(*coordinationv1ac.LeaseApplyConfiguration)
			return nil
		},
	}).Build()
	r := &PoolLeaseRenewer{Central: centralClient, Pools: sets.New("pool-a"), Namespace: "ectobase-system"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if applied == nil || *applied.Spec.LeaseDurationSeconds != int32(DefaultPoolLeaseDuration/time.Second) {
		t.Fatalf("renewed %+v, want a Lease of the default duration", applied)
	}
}

// TestPoolLeaseRenewerBoundsEveryApply pins that one stuck renewal neither
// holds up the other pools' nor the next tick: each apply has its own
// timeout, well within the renewal interval.
func TestPoolLeaseRenewerBoundsEveryApply(t *testing.T) {
	central := &countingCentral{block: "a"}
	r := &PoolLeaseRenewer{Central: central.client(), Pools: sets.New("a", "b"), Namespace: "ectobase-system", Duration: 400 * time.Millisecond}
	began := time.Now()
	// The stuck apply is released at the latest when the test gives up.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.renewAll(ctx)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatalf("renewing took over 2s with one apply stuck, want each apply bounded")
	}
	central.mu.Lock()
	defer central.mu.Unlock()
	if len(central.pools) != 2 || central.pools[1] != "pool-b" {
		t.Fatalf("renewed %v, want pool-b renewed after pool-a got stuck", central.pools)
	}
	for i, ctx := range central.ctxs {
		deadline, ok := ctx.Deadline()
		if !ok || deadline.Sub(began) > 400*time.Millisecond {
			t.Fatalf("apply %d had deadline %v (set: %v), want one within the renewal interval", i, deadline.Sub(began), ok)
		}
	}
}
