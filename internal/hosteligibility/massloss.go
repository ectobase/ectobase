// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility

import (
	"fmt"

	coordinationv1 "k8s.io/api/coordination/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// MassLoss says that most of the cell's hosts are lost or do not renew their Leases, ""
// if that is not so. No recovery starts then (hostwatch's Brake), and the host scheduler
// does not say that the cell has no room. renewed is whether the caller saw a Lease
// renewed.
func MassLoss(hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, renewed func(*coordinationv1.Lease) bool) string {
	of := make(map[string]*coordinationv1.Lease, len(leases))
	for i := range leases {
		of[leases[i].Name] = &leases[i]
	}
	lost := 0
	for i := range hosts {
		h := &hosts[i]
		// A host that never renewed a Lease never ran anything.
		lease := hostlease.Of(h.UID, of[h.Name])
		if Lost(h) || lease != nil && !renewed(lease) {
			lost++
		}
	}
	if !massLoss(lost, len(hosts)) {
		return ""
	}
	return fmt.Sprintf("%d of the cell's %d hosts are lost or do not renew their Leases", lost, len(hosts))
}

// massLoss: more than one host is lost, and more than half of all.
func massLoss(lost, hosts int) bool { return lost > 1 && 2*lost > hosts }
