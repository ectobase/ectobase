// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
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
