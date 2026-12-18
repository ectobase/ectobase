// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
)

// fenceTimeout bounds how long a watch waits for the revocation watch to
// reach an event's revision; a watch that waits longer ends (fail closed),
// and its client resumes.
const fenceTimeout = 10 * time.Second

// predicate decides on an event's object for the watch's host; an error
// fails closed.
type predicate func(context.Context, runtime.Object) (bool, error)

// boundedWatch is a hypervisor's watch (cell-apiserver spec §4.5, §10a.2):
//   - it delivers an event or bookmark at revision x only once the
//     revocation watch has reached x, and only while its host has no
//     revocation after the watch's start; otherwise it ends;
//   - it forwards an ADDED or MODIFIED event that passes the predicate, and
//     a DELETED event whose object's final state passes it and that is a
//     genuine deletion, not the cacher's selector exit;
//   - it withholds anything else: a withheld event is a revocation of its
//     host at that revision, and the watch ends. (An ADDED event that fails
//     the predicate never reached the client's cache: it is skipped.)
type boundedWatch struct {
	host    string
	start   uint64 // the revision the client's view starts from
	in      watch.Interface
	out     chan watch.Event
	done    chan struct{}
	once    sync.Once
	reg     *Watches
	visible predicate
	deleted predicate
}

func newBoundedWatch(ctx context.Context, host string, start uint64, in watch.Interface, reg *Watches, visible, deleted predicate) watch.Interface {
	w := &boundedWatch{host: host, start: start, in: in, out: make(chan watch.Event), done: make(chan struct{}), reg: reg,
		visible: visible, deleted: deleted}
	reg.add(host, w)
	// A revocation between the caller's check and the registration found
	// no watch to end: end it now.
	if reg.RevokedSince(host, start) {
		w.stop()
	}
	go w.run(ctx)
	return w
}

func (w *boundedWatch) ResultChan() <-chan watch.Event { return w.out }

// Stop is the client's (or the server's) stop.
func (w *boundedWatch) Stop() { w.stop() }

func (w *boundedWatch) stop() { w.once.Do(func() { close(w.done); w.in.Stop() }) }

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
	defer w.stop()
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
				return
			}
			if w.reg.RevokedSince(w.host, w.start) {
				return
			}
			if ev.Type == watch.Bookmark {
				if !w.send(ev) {
					return
				}
				continue
			}
			pass := w.visible
			if ev.Type == watch.Deleted {
				pass = w.deleted
			}
			switch ok, err := pass(ctx, ev.Object); {
			case err == nil && ok:
				if !w.send(ev) {
					return
				}
			case err == nil && ev.Type == watch.Added:
				// Never in the client's cache: skipped.
			default:
				// Withheld, or the owner could not be read (fail closed):
				// a revocation. A resume from before it is answered 410.
				w.reg.Revoke(w.host, rv)
				return
			}
		}
	}
}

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
	}
}
