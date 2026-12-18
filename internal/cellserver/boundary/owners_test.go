// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// blockingRead is an owner read that counts its calls and returns once
// released.
type blockingRead struct {
	calls   atomic.Int32
	release chan struct{}
}

func (b *blockingRead) read(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
	b.calls.Add(1)
	<-b.release
	return instance("web.e1", "u1", "a"), nil
}

// An event shares a read in flight only if that read started once progress
// had reached the event's revision; otherwise it reads on its own.
func TestOwnerReadsShareOnlyReadsStartedAfterTheEvent(t *testing.T) {
	var o ownerReads
	r := &blockingRead{release: make(chan struct{})}
	progress := atomic.Uint64{}
	progress.Store(20)

	var wg sync.WaitGroup
	get := func(rv uint64) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if inst, err := o.get(context.Background(), "ns", "web.e1", rv, progress.Load, r.read); err != nil || inst == nil {
				t.Errorf("rv %d: %v %v", rv, inst, err)
			}
		}()
	}
	get(20) // starts a read at progress 20
	waitFor(t, "the first read", func() bool { return r.calls.Load() == 1 })
	get(15) // at or below 20: shares it
	get(20)
	time.Sleep(100 * time.Millisecond)
	if n := r.calls.Load(); n != 1 {
		t.Fatalf("%d reads for events at or below the read's start", n)
	}
	progress.Store(30)
	get(25) // after 20: the read in flight may predate it, so a read of its own
	waitFor(t, "a second read", func() bool { return r.calls.Load() == 2 })
	close(r.release)
	wg.Wait()

	// A finished read is never reused.
	r2 := &blockingRead{release: make(chan struct{})}
	close(r2.release)
	if _, err := o.get(context.Background(), "ns", "web.e1", 10, progress.Load, r2.read); err != nil || r2.calls.Load() != 1 {
		t.Fatalf("after the reads finished: %v, %d reads", err, r2.calls.Load())
	}
}

// A read that panics fails the events that share it, and does not stay in
// flight.
func TestOwnerReadPanicFailsItsSharers(t *testing.T) {
	var o ownerReads
	started, release := make(chan struct{}), make(chan struct{})
	panics := func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		close(started)
		<-release
		panic("a bug")
	}
	progress := func() uint64 { return 20 }
	go func() {
		defer func() { _ = recover() }()
		_, _ = o.get(context.Background(), "ns", "web.e1", 20, progress, panics)
	}()
	<-started
	done := make(chan error, 1)
	go func() {
		_, err := o.get(context.Background(), "ns", "web.e1", 20, progress, panics)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	close(release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a sharer of a panicked read got no error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a sharer of a panicked read never returned")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.flights) != 0 {
		t.Fatal("the panicked read stayed in flight")
	}
}
