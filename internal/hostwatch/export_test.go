// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// SetLost is setLost, for the specs.
func (r *Reconciler) SetLost(ctx context.Context, host *runtimev1alpha1.Host, lease *coordinationv1.Lease, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) (bool, error) {
	return r.setLost(ctx, host, lease, now, cfg)
}
