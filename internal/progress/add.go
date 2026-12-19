// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// syncWait bounds how long Synced waits for the caches at one renewal.
const syncWait = time.Second

// Add adds r to mgr, a cell controller process's manager, and its Check as
// the readiness check "progress". Unless set, r reads and writes its Lease
// through the manager's client (whose cache must hold Leases of
// r.Namespace), reports the manager's caches synced, and gets a Tracker of
// its own: wrap the process's reconcilers with r.Tracker (Wrap).
func Add(mgr manager.Manager, r *Renewer) error {
	if r.Client == nil {
		r.Client = mgr.GetClient()
	}
	if r.Tracker == nil {
		r.Tracker = &Tracker{}
	}
	if r.Synced == nil {
		c := mgr.GetCache()
		r.Synced = func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), syncWait)
			defer cancel()
			return c.WaitForCacheSync(ctx)
		}
	}
	if err := mgr.Add(r); err != nil {
		return err
	}
	return mgr.AddReadyzCheck("progress", r.Check)
}
