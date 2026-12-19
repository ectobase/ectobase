// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// LeaseLive reports whether lease was renewed less than its duration before
// now, by its renewTime. Only a test whose renewers share its clock may ask
// this; the controllers time renewals as they see them instead (see
// liveness.Observer), as a renewer's clock may be skewed.
func LeaseLive(lease *coordinationv1.Lease, now time.Time) bool {
	if lease == nil || lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return false
	}
	return lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second).After(now)
}

// LeaseCache is a cell controller's cache: Leases in namespaces (the host
// Lease namespace, and the election namespace for a process that reads its
// progress Lease or another process's Leases) only. The cell's permission
// matrix lets a controller list and watch Leases there, never across
// namespaces (cell-controllers spec §5.3).
func LeaseCache(namespaces ...string) cache.Options {
	byNamespace := map[string]cache.Config{}
	for _, ns := range namespaces {
		byNamespace[ns] = cache.Config{}
	}
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&coordinationv1.Lease{}: {Namespaces: byNamespace},
	}}
}
