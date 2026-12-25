// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch

import (
	"context"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// BrakePoll is when somebody whom the brake holds asks again: a host that renews its
// Lease before it was declared Lost changes no Host.
const BrakePoll = 5 * time.Second

// Brake says why no recovery from a lost host starts in the cell now, "" if nothing
// holds it back. It is the one rule for the Machines that central recovers
// (requestRecovery) and for those that the cell recovers itself (celllifecycle).
//
// A cell in which most hosts vanish at once has more likely lost its own network, and
// what still runs there would be cut off for nothing. So nothing starts while more than
// one host is lost, and more than half of all. A host counts from the end of its Lease
// on, before it is declared Lost: hosts that vanish together are declared one after the
// other, and the first ones would be recovered before the others count. One whose
// renewals this process has not seen yet counts too. So after a change of leaders the
// brake holds until the hosts have renewed once.
//
// It lets go by itself when hosts come back, or when a cell admin deletes those that do
// not. It holds nothing back of a host whose generation is over, as nothing is left
// there to protect: whoever asks looks at that first.
func (r *Reconciler) Brake(ctx context.Context) (string, error) {
	hosts, leases := &runtimev1alpha1.HostList{}, &coordinationv1.LeaseList{}
	if err := r.reader().List(ctx, hosts); err != nil {
		return "", fmt.Errorf("listing the hosts: %w", err)
	}
	if err := r.reader().List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return "", fmt.Errorf("listing the hosts' Leases: %w", err)
	}
	of := make(map[string]*coordinationv1.Lease, len(leases.Items))
	for i := range leases.Items {
		of[leases.Items[i].Name] = &leases.Items[i]
	}
	now, lost := r.now(), 0
	for i := range hosts.Items {
		h := &hosts.Items[i]
		// A host that never renewed a Lease never ran anything.
		lease := hostlease.Of(h.UID, of[h.Name])
		if hosteligibility.Lost(h) || lease != nil && !r.leases.Renewed(lease, now) {
			lost++
		}
	}
	if !massLoss(lost, len(hosts.Items)) {
		return "", nil
	}
	return fmt.Sprintf("%d of the cell's %d hosts are lost or do not renew their Leases: no recovery starts until at least half of the hosts work. "+
		"If hosts do not come back, a cell admin can delete their Host objects", lost, len(hosts.Items)), nil
}

// massLoss: more than one host is lost, and more than half of all.
func massLoss(lost, hosts int) bool { return lost > 1 && 2*lost > hosts }
