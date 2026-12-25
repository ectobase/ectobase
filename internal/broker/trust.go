// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"maps"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// DefaultTrustPatience is how long the cell waits for a host to take a new bundle of CAs.
// Then it goes on without that host, which is not Ready until it has the bundle.
const DefaultTrustPatience = 10 * time.Minute

// Trust decides which bundle of CAs the cell counts on: the newest one that every host
// has that can migrate live. A new CA is used elsewhere only once every cell counts on a
// bundle with it, so that no live migration meets a certificate that it cannot check.
type Trust struct {
	// Cell reads and writes the cell-apiserver, uncached.
	Cell client.Client
	// Now is the time, time.Now if nil.
	Now func() time.Time
	// Patience is zero for DefaultTrustPatience.
	Patience time.Duration

	// written is when this broker first found each bundle in the cell that is newer than
	// the one the cell counts on. A broker that starts waits anew.
	written map[int64]time.Time
}

// Confirm is called with the number of the bundle that the cell has now, and returns the
// number that central may be told, which never goes back there. It is called again while
// that is not number: hosts take the bundle in their own time.
//
// The cell knows first. A host compares itself with CellIdentity status.trustConfirmed at
// every heartbeat, and says that it is not Ready, and does not migrate live, if it is
// behind. Only when no host behind it says otherwise does central get the number: the
// cell then places nothing on such a host, and none of its VMs leaves live.
func (t *Trust) Confirm(ctx context.Context, number int64) (int64, error) {
	now := time.Now()
	if t.Now != nil {
		now = t.Now()
	}
	id := &runtimev1alpha1.CellIdentity{}
	if err := t.Cell.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		return 0, fmt.Errorf("reading which CAs the cell counts on: %w", err)
	}
	confirmed := id.Status.TrustConfirmed
	if t.written == nil {
		t.written = map[int64]time.Time{}
	}
	if _, known := t.written[number]; !known && number > confirmed {
		t.written[number] = now
	}
	lowest, err := t.lowest(ctx, number)
	if err != nil {
		return 0, err
	}
	patience := t.Patience
	if patience <= 0 {
		patience = DefaultTrustPatience
	}
	next := confirmed
	for n, at := range t.written {
		if n > next && (n <= lowest || now.Sub(at) >= patience) {
			next = n
		}
	}
	if next > confirmed {
		id.Status.TrustConfirmed = next
		if err := t.Cell.Status().Update(ctx, id); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return min(confirmed, lowest), nil // the next call decides anew
			}
			return 0, fmt.Errorf("writing which CAs the cell counts on: %w", err)
		}
		if lowest < next {
			ctrl.LoggerFrom(ctx).Info("a host does not take the CAs for live migration, and is not Ready until it does", "bundle", next, "itsBundle", lowest)
		}
		// Read again: a host may have come since.
		if lowest, err = t.lowest(ctx, number); err != nil {
			return 0, err
		}
	}
	maps.DeleteFunc(t.written, func(n int64, _ time.Time) bool { return n <= next })
	return min(next, lowest), nil
}

// lowest is the lowest number that a host of the cell has which says that it can migrate
// live, or number if there is none. A lost host counts for nothing: it compares itself
// again before it returns.
func (t *Trust) lowest(ctx context.Context, number int64) (int64, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := t.Cell.List(ctx, hosts); err != nil {
		return 0, fmt.Errorf("listing the hosts and the CAs that they have: %w", err)
	}
	for i := range hosts.Items {
		h := &hosts.Items[i]
		if h.Labels[runtimev1alpha1.LabelLiveMigration] == "true" && !hosteligibility.Lost(h) {
			number = min(number, h.Status.TrustNumber)
		}
	}
	return number, nil
}
