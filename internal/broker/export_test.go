// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	coordinationv1 "k8s.io/api/coordination/v1"
)

// DeliveryRefusedCounter is ectobase_broker_delivery_refused_total.
func DeliveryRefusedCounter() prometheus.Counter { return deliveryRefused }

// Renew renews the heartbeat Lease once, as each tick of Start does.
func (h *Heartbeat) Renew(ctx context.Context) { h.renew(ctx) }

// Pass runs one pass of the central synchronization check.
func (s *SyncCheck) Pass(ctx context.Context) { s.pass(ctx) }

// MarkLost marks every reflected report lost, as each failing probe does.
func (r *ReportReflector) MarkLost(ctx context.Context) error {
	r.lost.Store(true)
	return r.markLost(ctx)
}

// LeaseChanged notes an event of a provider Lease, as its watch does.
func (r *ReportReflector) LeaseChanged(lease *coordinationv1.Lease, gone bool) bool {
	return r.leaseChanged(lease, gone)
}
