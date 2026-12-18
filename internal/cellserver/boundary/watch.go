// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
)

const (
	// fenceTimeout bounds how long a watch waits for the revocation watch
	// to reach an event's revision; a watch that waits longer ends as an
	// ordinary disconnect (the client resumes, and a lagging replica answers
	// its resume with a retryable 503).
	fenceTimeout = 10 * time.Second
	// watchBuffer and slowConsumer bound a slow client: once watchBuffer
	// events wait for it for slowConsumer, its watch ends as an ordinary
	// disconnect.
	watchBuffer  = 100
	slowConsumer = 10 * time.Second
)

// Verdict is the boundary's decision on a watch event's object for a host.
type Verdict int

const (
	// Show: the host may see it.
	Show Verdict = iota
	// Skip: the object's owner (or the object itself) is gone; nothing
	// changes for the host until the deletion, which is forwarded.
	Skip
	// Withhold: the host may not see it; the watch ends. By the binding
	// invariant this follows a revocation of the host (plan B, Deviations,
	// Phase 4), so the client's resume is refused.
	Withhold
)

// judge decides on an event's object for the watch's host; an error fails
// closed (Withhold).
type judge func(context.Context, watch.EventType, runtime.Object) (Verdict, error)

// boundedWatch is a hypervisor's watch (cell-apiserver spec §4.5, §10a.2):
//   - it delivers an event or bookmark at revision x only once the
//     revocation watch has reached x (the fence), and only while its host
//     has no revocation after the watch's start; otherwise it ends;
//   - it forwards what judge shows, skips what it skips (an ADDED event
//     that is not shown never reached the client's cache: skipped too), and
//     ends instead of sending what it withholds.
type boundedWatch struct {
	host    string
	start   uint64 // the revision the client's view starts from
	in      watch.Interface
	out     chan watch.Event
	done    chan struct{}
	once    sync.Once
	reg     *Watches
	judge   judge
	relist  func() // gives back the relist slot of a watch-list; nil otherwise
	relOnce sync.Once
}

func newBoundedWatch(ctx context.Context, host string, start uint64, in watch.Interface, reg *Watches, j judge, relist func()) watch.Interface {
	w := &boundedWatch{host: host, start: start, in: in, out: make(chan watch.Event, watchBuffer), done: make(chan struct{}), reg: reg,
		judge: j, relist: relist}
	reg.add(host, w)
	// A revocation between the caller's check and the registration found
	// no watch to end: end it now.
	if reg.RevokedSince(host, start) {
		w.end(closeRevocation)
	}
	go w.run(ctx)
	return w
}

func (w *boundedWatch) ResultChan() <-chan watch.Event { return w.out }

// Stop is the client's stop: an ordinary disconnect.
func (w *boundedWatch) Stop() { w.end(closeOrdinary) }

// stop is a revocation's (Watches.Revoke, RevokeAll).
func (w *boundedWatch) stop() { w.end(closeRevocation) }

// end ends the watch once, counting why.
func (w *boundedWatch) end(reason string) {
	w.once.Do(func() {
		watchEnds.WithLabelValues(reason).Inc()
		close(w.done)
		w.in.Stop()
	})
}

func (w *boundedWatch) releaseRelist() {
	if w.relist != nil {
		w.relOnce.Do(w.relist)
	}
}

func (w *boundedWatch) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-w.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	defer close(w.out)
	defer w.reg.remove(w.host, w)
	defer w.releaseRelist()
	reason := closeOrdinary
	defer func() { w.end(reason) }()
	for {
		select {
		case <-w.done:
			return
		case ev, ok := <-w.in.ResultChan():
			if !ok {
				return
			}
			if ev.Type == watch.Error {
				w.send(ev)
				return
			}
			rv := rvOf(ev.Object)
			// The fence: every revocation at or before rv is known first.
			if err := w.reg.WaitProgress(ctx, rv, fenceTimeout); err != nil {
				if ctx.Err() == nil {
					reason = closeProgressTimeout
				}
				return
			}
			if w.reg.RevokedSince(w.host, w.start) {
				reason = closeRevocation
				return
			}
			if ev.Type == watch.Bookmark {
				if !w.send(ev) {
					return
				}
				if initialEventsEnd(ev.Object) {
					w.releaseRelist()
				}
				continue
			}
			switch v, err := w.judge(ctx, ev.Type, ev.Object); {
			case err == nil && v == Show:
				if !w.send(ev) {
					return
				}
			case err == nil && (v == Skip || ev.Type == watch.Added):
				// Nothing the client's cache must lose.
			default:
				reason = closeRevocation
				return
			}
		}
	}
}

// send hands ev to the client; a client that leaves watchBuffer events
// unread for slowConsumer is disconnected.
func (w *boundedWatch) send(ev watch.Event) bool {
	if !w.reg.registered(w.host, w) {
		return false
	}
	// A stopped watch sends nothing, even to a ready reader: select picks
	// at random among ready cases.
	select {
	case <-w.done:
		return false
	default:
	}
	select {
	case w.out <- ev:
		return true
	case <-w.done:
		return false
	case <-time.After(slowConsumer):
		return false
	}
}

func initialEventsEnd(o runtime.Object) bool {
	m, err := meta.Accessor(o)
	return err == nil && m.GetAnnotations()[metav1.InitialEventsAnnotationKey] == "true"
}
