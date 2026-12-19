// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// LeaderElectionID is the name of the broker's leader-election Lease, in
// the cell's election namespace (election.Lock).
const LeaderElectionID = policy.LeaseBroker

// CellCacheOptions are the broker's cache options on the cell: Leases in
// leaseNamespace (the hosts') and in the election namespace (the cell
// scheduler's and the cell controller manager's election and progress
// Leases), the only namespaces where the cell lets a controller list and
// watch Leases (cell-controllers spec §5.3).
func CellCacheOptions(leaseNamespace string) cache.Options {
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{leaseNamespace: {}, runtimev1alpha1.DefaultElectionNamespace: {}}},
	}}
}
