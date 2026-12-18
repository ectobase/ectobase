// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestHostLockIsExclusive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run", "computelet.lock")
	first, err := LockHost(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := LockHost(ctx, path); err == nil {
		t.Fatal("a second computelet took the host lock while the first held it")
	}
	got := make(chan error, 1)
	go func() {
		l, err := LockHost(context.Background(), path)
		if err == nil {
			defer func() { _ = l.Release() }()
		}
		got <- err
	}()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-got:
		t.Fatalf("the waiting computelet took the lock before its predecessor released it (%v)", err)
	default:
	}
	if err := first.Release(); err != nil {
		t.Fatal(err)
	}
	if err := <-got; err != nil {
		t.Fatalf("the waiting computelet: %v", err)
	}
}
