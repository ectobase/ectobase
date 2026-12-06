// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import "time"

// StartWatching marks r as watching since at, as its leader-election
// runnable does, for specs that drive Reconcile by hand.
func StartWatching(r *PoolReconciler, at time.Time) { r.watching.Store(at.UnixNano()) }
