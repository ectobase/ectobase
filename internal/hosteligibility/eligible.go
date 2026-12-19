// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hosteligibility is the cell's one host-eligibility predicate
// (cell-controllers spec §4): the host scheduler, the capacity reporter,
// the health report's schedulable count and SchedulingReady all decide
// with it, and with the cell's CellConfiguration.
package hosteligibility

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Eligible reports whether h may take new work at now: its Lease is live
// (by the caller's local observation, live: a Lease's renewTime is another
// process's clock; a Lease that is missing is not live) and h is not Lost,
// not in its lost-host quarantine, not draining, and Ready. A Ready
// condition never compensates for an expired Lease: the computelet that
// wrote it may be gone.
func Eligible(h *runtimev1alpha1.Host, lease *coordinationv1.Lease, live func(*coordinationv1.Lease) bool, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) bool {
	return lease != nil && live(lease) &&
		!Lost(h) &&
		!Quarantined(h, now, cfg) &&
		!h.Spec.Drain &&
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)
}

// Lost reports whether the hostwatch declared h lost (Lost=True). A Lost
// host stays out until an operator clears its condition, even once its
// Lease is live again: its instances may have moved on.
func Lost(h *runtimev1alpha1.Host) bool {
	return meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost)
}

// Quarantined reports whether h is in quarantine at now: the hostwatch
// declared it Lost (status.lostAt) less than cfg.LostHostQuarantine ago. A
// host in quarantine binds nothing, even once an operator cleared Lost and
// it is Ready again: fencing its storage addresses (a lost host's Fence) may
// have blocklisted them for that long, and unfencing does not lift that.
func Quarantined(h *runtimev1alpha1.Host, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) bool {
	return h.Status.LostAt != nil && now.Before(h.Status.LostAt.Add(cfg.LostHostQuarantine.Duration))
}

// NextQuarantineEnd returns how long after now the first of hosts in
// quarantine leaves it, so a controller can look again then without any
// event; 0 when none is in quarantine.
func NextQuarantineEnd(hosts []runtimev1alpha1.Host, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) time.Duration {
	var next time.Duration
	for i := range hosts {
		if h := &hosts[i]; Quarantined(h, now, cfg) {
			if left := h.Status.LostAt.Add(cfg.LostHostQuarantine.Duration).Sub(now); next == 0 || left < next {
				next = left
			}
		}
	}
	return next
}
