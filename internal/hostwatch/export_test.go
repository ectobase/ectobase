// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch

import "time"

// StartWatching marks r as watching since at, as its leader-election
// runnable does, for specs that drive Reconcile by hand.
func StartWatching(r *Reconciler, at time.Time) { r.watching.Store(at.UnixNano()) }
