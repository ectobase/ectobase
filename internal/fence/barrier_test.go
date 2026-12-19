// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBarrier (B7.4b.15 Step 4; cell allocation and fencing design §4.20):
// the barrier reads etcd's current revision once for the callers that wait
// together, a caller that arrives while a read is in flight waits for the
// next read, so no caller is served by a read older than its arrival, and
// then waits for progress to reach the revision read.
func TestBarrier(t *testing.T) {
	tab := newTestTable()
	var reads atomic.Int64
	release := make(chan struct{})
	started := make(chan int64, 16)
	current := func(context.Context) (uint64, error) {
		n := reads.Add(1)
		started <- n
		<-release
		return uint64(100 * n), nil
	}
	tab.Advance(1000)

	type answer struct {
		rev uint64
		err error
	}
	first := make(chan answer, 1)
	go func() { rev, err := tab.Barrier(context.Background(), current, time.Second); first <- answer{rev, err} }()
	if n := <-started; n != 1 {
		t.Fatalf("read %d started first", n)
	}
	// Arriving while read 1 is in flight: served by read 2, which starts
	// only after read 1, so after their arrival.
	var wg sync.WaitGroup
	later := make(chan answer, 16)
	for range 16 {
		wg.Go(func() {
			rev, err := tab.Barrier(context.Background(), current, time.Second)
			later <- answer{rev, err}
		})
	}
	time.Sleep(50 * time.Millisecond) // the 16 have joined the next read
	close(release)
	if a := <-first; a.err != nil || a.rev != 100 {
		t.Errorf("the first caller: %+v", a)
	}
	wg.Wait()
	close(later)
	for a := range later {
		if a.err != nil || a.rev != 200 {
			t.Errorf("a caller that arrived during read 1: %+v, want read 2's revision 200", a)
		}
	}
	if n := reads.Load(); n != 2 {
		t.Errorf("%d reads for 17 callers, want 2 (coalesced)", n)
	}

	// Progress behind the revision read: the barrier waits for it, and
	// fails closed when it does not come in time.
	tab2 := newTestTable()
	tab2.Advance(10)
	if _, err := tab2.Barrier(context.Background(), func(context.Context) (uint64, error) { return 20, nil }, 100*time.Millisecond); err == nil {
		t.Error("progress 10 passed a barrier at 20")
	}
	go func() { time.Sleep(50 * time.Millisecond); tab2.Advance(20) }()
	if rev, err := tab2.Barrier(context.Background(), func(context.Context) (uint64, error) { return 20, nil }, time.Second); err != nil || rev != 20 {
		t.Errorf("progress reaching 20: %d, %v", rev, err)
	}
	// A failed read is every waiting caller's failure.
	boom := errors.New("etcd down")
	if _, err := tab2.Barrier(context.Background(), func(context.Context) (uint64, error) { return 0, boom }, time.Second); !errors.Is(err, boom) {
		t.Errorf("a failed read: %v", err)
	}
}
