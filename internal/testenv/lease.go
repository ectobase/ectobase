// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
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
