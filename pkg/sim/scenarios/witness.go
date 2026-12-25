//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// A host is declared lost after ten seconds without a renewal of its Lease, and on a
// machine that is too slow nobody needs to cut it off for that. The product then does what
// it should, and the scenario fails for something that did not happen. So every loss that
// no fault explains is held against a witness: work of the size of a heartbeat, done beside
// the environment with none of the product's code. If the machine kept the witness waiting
// for as long as a Lease lasts, the scenario is INCONCLUSIVE. If it did not, the loss is
// the product's, and a FAIL.

const (
	// roundEvery is how often the witness works: as often as a host renews its Lease.
	roundEvery = 2 * time.Second
	// roundCPU is the processor time of a round. On two processors shared with 128 busy
	// loops a round takes 2.6 s with it, and a heartbeat took between 1.5 s and 3.5 s.
	roundCPU = 40 * time.Millisecond
	// roundWrites are the writes of a round, one after the other, each of which has to
	// reach the disk. A heartbeat waits for the same disk as the journal of its host.
	roundWrites = 5
)

// witness knows when the machine let its rounds through.
type witness struct {
	mu sync.Mutex
	// done is when each round ended, in order.
	done []time.Time
	// err is the last round's, if it could not write.
	err error
}

// work writes its rounds to f, which it removes when ctx ends.
func (w *witness) work(ctx context.Context, f *os.File) {
	defer func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}()
	tick := time.NewTicker(roundEvery)
	defer tick.Stop()
	for {
		err := round(f)
		w.mu.Lock()
		if w.err = err; err == nil {
			w.done = append(w.done, time.Now())
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func round(f *os.File) error {
	if err := burn(roundCPU); err != nil {
		return err
	}
	for range roundWrites {
		if _, err := f.Write(make([]byte, 512)); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// burn uses d of processor time, however long the machine takes to give it.
func burn(d time.Duration) error {
	// The clock is the thread's.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	used := func() (time.Duration, error) {
		t := unix.Timespec{}
		err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &t)
		return time.Duration(t.Nano()), err
	}
	start, err := used()
	block := make([]byte, 4096)
	for now := start; err == nil && now-start < d; now, err = used() {
		sum := sha256.Sum256(block)
		copy(block, sum[:])
	}
	return err
}

// silence is the longest time between from and to in which no round ended.
func (w *witness) silence(from, to time.Time) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	var longest time.Duration
	last := from
	for _, t := range append(slices.Clone(w.done), to) {
		if t.Before(from) || t.After(to) {
			continue
		}
		longest = max(longest, t.Sub(last))
		last = t
	}
	return longest
}

// loss is a host or a cell that was declared lost.
type loss struct {
	what, name string
	// since is its last renewal, or its return from the loss before; at is when the
	// declaration was seen.
	since, at time.Time
	// lease is how long a renewal holds.
	lease time.Duration
}

func (l loss) String() string {
	return fmt.Sprintf("the %s %s was declared lost at %s, %.1f s after it was last heard",
		l.what, l.name, l.at.Format("15:04:05.000"), l.at.Sub(l.since).Seconds())
}

// ordered reports whether a fault explains l.
func (l loss) ordered(silences []sim.Silence) bool {
	return slices.ContainsFunc(silences, func(s sim.Silence) bool {
		return (s.Name == l.name || s.Name == "" && l.what == "cell") && !s.From.After(l.at) && (s.Until.IsZero() || !s.Until.Before(l.since))
	})
}

// lease is what is known of one Lease.
type lease struct {
	heard time.Time
	// lasts is how long the last renewal holds.
	lasts time.Duration
	lost  bool
}

// losses are those that the Leases showed.
type losses struct {
	mu   sync.Mutex
	seen []loss
}

// watch follows the Leases in namespace until ctx ends. marker is the annotation of those
// whose holder is lost, and prefix what a Lease's name has before the holder's. A loss
// that the first look at a Lease shows is an earlier one. Central empties the Lease of a
// cell when it marks it, so what the Lease no longer says is as it was last seen.
func (l *losses) watch(ctx context.Context, api client.WithWatch, namespace, marker, what, prefix string) {
	leases := map[string]lease{}
	for ; ctx.Err() == nil; time.Sleep(200 * time.Millisecond) {
		// The watch ends with the API server, which a scenario may stop.
		events, err := api.Watch(ctx, &coordinationv1.LeaseList{}, client.InNamespace(namespace))
		if err != nil {
			continue
		}
		for e := range events.ResultChan() {
			o, ok := e.Object.(*coordinationv1.Lease)
			if !ok {
				continue
			}
			known, before := leases[o.Name]
			now := time.Now()
			lost := o.Annotations[marker] != ""
			if !before && !lost && (o.Spec.RenewTime == nil || o.Spec.LeaseDurationSeconds == nil) {
				continue // nobody has renewed it yet
			}
			if o.Spec.RenewTime != nil {
				known.heard = later(known.heard, o.Spec.RenewTime.Time)
			}
			if o.Spec.LeaseDurationSeconds != nil {
				known.lasts = time.Duration(*o.Spec.LeaseDurationSeconds) * time.Second
			}
			switch {
			case lost && !known.lost && before:
				l.mu.Lock()
				l.seen = append(l.seen, loss{what: what, name: strings.TrimPrefix(o.Name, prefix), since: known.heard, at: now, lease: known.lasts})
				l.mu.Unlock()
			case !lost && known.lost:
				known.heard = later(known.heard, now)
			}
			known.lost = lost
			leases[o.Name] = known
		}
		events.Stop()
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// watchLosses begins the watch of a scenario. The verdict on its result, once it ended,
// ends the watch.
func watchLosses(ctx context.Context, env *sim.Env) (verdict func(Result) Result, err error) {
	scheme, err := newScheme()
	if err != nil {
		return nil, err
	}
	central, err := client.NewWithWatch(env.Central().Config(), client.Options{Scheme: scheme})
	if err != nil {
		return nil, err
	}
	cells := []client.WithWatch{}
	for _, c := range env.Cells() {
		api, err := client.NewWithWatch(c.Config(), client.Options{Scheme: scheme})
		if err != nil {
			return nil, err
		}
		cells = append(cells, api)
	}
	// In the environment's directory, so on the disk that the environment uses.
	f, err := os.CreateTemp(env.Dir(), "witness-")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: %w", errEnded, err)
	}
	if err != nil {
		return nil, err
	}
	// It goes on while the scenario is cleaned up, also after an interrupt.
	ctx = context.WithoutCancel(ctx)
	watching, stop := context.WithCancel(ctx)
	w, l, began := &witness{}, &losses{}, time.Now()
	var parts sync.WaitGroup
	parts.Go(func() { w.work(watching, f) })
	parts.Go(func() {
		l.watch(watching, central, computev1alpha1.CellNamespace, computev1alpha1.AnnotationCellLost, "cell", computev1alpha1.CellLeaseName(""))
	})
	for _, api := range cells {
		parts.Go(func() {
			l.watch(watching, api, runtimev1alpha1.DefaultHostLeaseNamespace, runtimev1alpha1.AnnotationLost, "host", "")
		})
	}
	return func(r Result) Result {
		ended := time.Now()
		stop()
		parts.Wait()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		silences, err := env.Silences(ctx)
		if err != nil {
			// The environment ended, and the scenario says so.
			if r.Outcome != Fail {
				r.Outcome, r.Reason = Fail, err.Error()
			}
			return r
		}
		return w.judge(r, l.seen, silences, began, ended)
	}, nil
}

// judge is r with what the losses seen between began and ended make of it.
func (w *witness) judge(r Result, seen []loss, silences []sim.Silence, began, ended time.Time) Result {
	var slow, unexplained []string
	for _, l := range seen {
		if l.ordered(silences) {
			continue
		}
		waited := w.silence(l.since, l.at)
		line := fmt.Sprintf("%s, and no fault explains it. In that time the machine kept the simulator's own work waiting for %.1f s at most; the Lease lasts %.0f s",
			l, waited.Seconds(), l.lease.Seconds())
		if w.err != nil {
			line += "; the last of that work failed: " + w.err.Error()
		}
		if waited >= l.lease {
			slow = append(slow, line)
		} else {
			unexplained = append(unexplained, line)
		}
	}
	waited := w.silence(began, ended)
	switch {
	case len(unexplained) > 0:
		r.Outcome = Fail
		r.Reason = join(append(unexplained, slow...), r.Reason)
	case len(slow) > 0:
		r.Outcome = Inconclusive
		r.Reason = join(append([]string{"the machine was too slow, so this counts as not run"}, slow...), r.Reason)
	case r.Outcome == Fail && waited > 2*roundEvery:
		r.Reason = join([]string{r.Reason}, fmt.Sprintf("the machine was slow meanwhile: it kept the simulator's own work waiting for up to %.1f s, though no host or cell was lost because of it", waited.Seconds()))
	}
	return r
}

func join(lines []string, last string) string {
	if last != "" {
		lines = append(lines, last)
	}
	return strings.Join(lines, "\n")
}
