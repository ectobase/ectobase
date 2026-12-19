// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import "github.com/prometheus/client_golang/prometheus"

// DeliveryRefusedCounter is ectobase_broker_delivery_refused_total.
func DeliveryRefusedCounter() prometheus.Counter { return deliveryRefused }
