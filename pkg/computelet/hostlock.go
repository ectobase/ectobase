// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
)

// DefaultHostLockFile is the host lock's file: under /run/ectobase, the host
// directory the ERI sockets use, so every computelet of a host sees it.
const DefaultHostLockFile = "/run/ectobase/computelet.lock"

// hostLockPoll is how often a waiting computelet tries the lock again.
const hostLockPoll = 250 * time.Millisecond

// HostLock makes a computelet the only one of its host (cell-apiserver spec
// §5): an exclusive flock, taken before the computelet reconciles anything
// and held for its lifetime. A replacement started while its predecessor
// still terminates waits for it. The kernel drops the lock when the holder
// exits, however it exits.
type HostLock struct{ f *os.File }

// LockHost takes the lock at path, waiting until it is free or ctx is done.
// It creates the file and its directory.
func LockHost(ctx context.Context, path string) (*HostLock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("the host lock's directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("the host lock: %w", err)
	}
	for waited := false; ; waited = true {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			if waited {
				ctrl.LoggerFrom(ctx).Info("took the host lock", "path", path)
			}
			return &HostLock{f: f}, nil
		case !errors.Is(err, syscall.EWOULDBLOCK):
			_ = f.Close()
			return nil, fmt.Errorf("taking the host lock: %w", err)
		case !waited:
			ctrl.LoggerFrom(ctx).Info("waiting for the host lock: another computelet of this host still runs", "path", path)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(hostLockPoll):
		}
	}
}

// Release drops the lock.
func (l *HostLock) Release() error { return l.f.Close() }

// TryLockHost takes the lock at path at once, or refuses: a computelet of
// the host runs. It is for commands that need the host to themselves, such
// as `journal resolve`.
func TryLockHost(path string) (*HostLock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("the host lock's directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("the host lock: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.New("the host lock is held: a computelet of this host is running; stop it first")
		}
		return nil, fmt.Errorf("taking the host lock: %w", err)
	}
	return &HostLock{f: f}, nil
}
