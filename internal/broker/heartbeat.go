// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"math"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// DefaultHeartbeatDuration is the duration of the cell's heartbeat Lease,
// unless configured otherwise (--heartbeat-duration).
const DefaultHeartbeatDuration = 40 * time.Second

// Heartbeat renews the cell's Lease ectobase-cells/cell-<cell> in central's
// Kubernetes API with holder = its CellIdentity UID (spec §3.3), every
// Duration/4, while the cell's registration was confirmed (Holder). It
// needs nothing of central's ectobase API: it runs during a central API
// outage (§3.5, RegisteredUnconfirmed). Connectivity only: central's
// CellReconciler derives Connected from it. The Lease and the Role that
// lets the principal get, update and patch it (nothing else) are the
// CellReconciler's; the heartbeat only patches its spec.
type Heartbeat struct {
	// Kube is central's kube-apiserver, as the cell's principal.
	Kube client.Client
	// Cell is the ComputeCell this cell is.
	Cell string
	// Duration is the Lease's duration, rounded up to whole seconds; zero
	// means DefaultHeartbeatDuration.
	Duration time.Duration
	// Holder returns the CellIdentity UID once its registration was
	// confirmed, and false before.
	Holder func() (types.UID, bool)
	// Authority, when set, records the cell's execution authority from
	// each renewal central accepted, with the Lease central returned and
	// the time taken just before the renewal was sent (M2).
	Authority *Authority
}

// Start renews the Lease at once, then every Duration/4, until ctx is
// done. A failed renewal is logged and tried again on the next tick.
func (h *Heartbeat) Start(ctx context.Context) error {
	ticker := time.NewTicker(h.interval())
	defer ticker.Stop()
	for {
		h.renew(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: a broker that does not lead does not serve.
func (h *Heartbeat) NeedLeaderElection() bool { return true }

// renew renews the Lease once, bounded by the renewal interval, so a stuck
// renewal holds up no later one.
func (h *Heartbeat) renew(ctx context.Context) {
	holder, ok := h.Holder()
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, h.interval())
	defer cancel()
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(h.Cell)}}
	// The authority a renewal grants runs from before it was sent: central
	// cannot have seen it any earlier.
	sent := time.Now()
	seconds := durationSeconds(h.duration())
	patch := fmt.Sprintf(`{"spec":{"holderIdentity":%q,"leaseDurationSeconds":%d,"renewTime":%q}}`,
		holder, seconds, metav1.NewMicroTime(sent).Format(metav1.RFC3339Micro))
	if err := h.Kube.Patch(ctx, lease, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "renewing the cell's heartbeat Lease", "cell", h.Cell)
		return
	}
	if h.Authority == nil {
		return
	}
	// The Lease as central returned it: its loss marker or readmission
	// decides, not the request's success alone.
	if err := h.Authority.Renewed(ctx, holder, sent, time.Duration(seconds)*time.Second, lease); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "recording the cell's execution authority", "cell", h.Cell)
	}
}

func (h *Heartbeat) duration() time.Duration {
	if h.Duration > 0 {
		return h.Duration
	}
	return DefaultHeartbeatDuration
}

// interval is how often the Lease is renewed, a quarter of its duration,
// and how long one renewal may take.
func (h *Heartbeat) interval() time.Duration {
	return max(h.duration()/4, time.Millisecond)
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
