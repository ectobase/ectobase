// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
)

// DeliveryRefusedCounter is ectobase_broker_delivery_refused_total.
func DeliveryRefusedCounter() prometheus.Counter { return deliveryRefused }

// Renew renews the heartbeat Lease once, as each tick of Start does.
func (h *Heartbeat) Renew(ctx context.Context) { h.renew(ctx) }

// Pass runs one pass of the central synchronization check.
func (s *SyncCheck) Pass(ctx context.Context) { s.pass(ctx) }
