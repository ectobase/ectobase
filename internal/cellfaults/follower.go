// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellfaults

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// The follower hold (cell allocation and fencing design §7 #36, B7.4c.2):
// one cell-apiserver's revocation watch held per source, in its faults
// directory: while <dir>/hold-follower-<resource> exists, the replica
// applies no event of that source; at the first it holds, it writes
// <dir>/follower-held-<resource>.

// HoldFollower returns the fence's HoldSource hook of the cellfaults build
// of a cell-apiserver whose faults directory is dir: it holds an event of
// a source while the source's hold file exists, for at most timeout
// (DefaultPauseTimeout if 0), or until ctx ends, so a spec that never
// releases fails instead of hanging. nil for an empty dir.
func HoldFollower(dir string, timeout time.Duration) func(ctx context.Context, resource string) {
	if dir == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = DefaultPauseTimeout
	}
	return func(ctx context.Context, resource string) {
		hold := filepath.Join(dir, "hold-follower-"+resource)
		if _, err := os.Stat(hold); err != nil {
			return
		}
		_ = os.WriteFile(filepath.Join(dir, "follower-held-"+resource), nil, 0o600)
		deadline := time.NewTimer(timeout)
		defer deadline.Stop()
		tick := time.NewTicker(pollInterval)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-deadline.C:
				return
			case <-tick.C:
			}
			if _, err := os.Stat(hold); err != nil {
				return
			}
		}
	}
}

// ArmFollowerHold holds the source resource ("hosts",
// "revokedhostcredentials") of the replica whose faults directory is dir,
// from its next event on, until ReleaseFollowerHold.
func ArmFollowerHold(dir, resource string) error {
	_ = os.Remove(filepath.Join(dir, "follower-held-"+resource))
	return os.WriteFile(filepath.Join(dir, "hold-follower-"+resource), nil, 0o600)
}

// FollowerHeld reports whether the hold of resource in dir holds (or
// held) an event.
func FollowerHeld(dir, resource string) bool {
	_, err := os.Stat(filepath.Join(dir, "follower-held-"+resource))
	return err == nil
}

// ReleaseFollowerHold lets the source resource in dir apply its events
// again.
func ReleaseFollowerHold(dir, resource string) error {
	err := os.Remove(filepath.Join(dir, "hold-follower-"+resource))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
