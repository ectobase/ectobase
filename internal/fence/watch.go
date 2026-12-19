// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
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

// legacyRelistHold bounds how long a relist whose initial events end with no
// bookmark (a watch from resourceVersion "" or "0", or a watch-list without
// bookmarks; client-go's reflector always asks for them) holds its relist
// slot: it gives the slot back at its first bookmark, its first event past
// its start, or after this long.
var legacyRelistHold = 10 * time.Second

// Verdict is a Judge's decision on a watch event's object for the watch's
// subject.
type Verdict int

const (
	// Show: the subject may see it.
	Show Verdict = iota
	// Skip: the object's owner (or the object itself) is gone; nothing
	// changes for the subject until the deletion, which is forwarded.
	Skip
	// Withhold: the subject may not see it; the watch ends. By the binding
	// invariant this follows a revocation of the subject (plan B, Deviations,
	// Phase 4), so the client's resume is refused; without one (an object
	// that breaks the invariant) the watch ends with an in-stream 410.
	Withhold
	// Forbid: the object breaks the subject's assignment (central's pool
	// label and poolRef disagree): the watch ends, with an in-stream 403
	// unless its subject was revoked since its start. It is never filtered:
	// a disagreement fails closed and is reported.
	Forbid
)

// Judge decides on an event's object for the watch's subject; an error fails
// closed.
type Judge func(context.Context, watch.EventType, runtime.Object) (Verdict, error)

// WatchOpts are what a fenced watch gives back when it ends, and how it
// reads etcd's current revision.
type WatchOpts struct {
	// Relist gives back the relist slot of a watch-list, or of a watch from
	// resourceVersion "" or "0"; nil if it holds none.
	Relist func()
	// Legacy: the relist slot is a watch's whose initial events end with no
	// bookmark (a watch from "" or "0", or a watch-list without bookmarks;
	// see legacyRelistHold).
	Legacy bool
	// Release gives back the subject's per-resource watch slot; nil if none.
	Release func()
	// Current reads etcd's current revision linearizably (the resume
	// barrier's read); nil leaves the barrier out of failClosed.
	Current func(context.Context) (uint64, error)
}

// fencedWatch is a subject's watch (cell-apiserver spec §4.5, §10a.2):
//   - it delivers an event or bookmark at revision x only once the
//     revocation watch has reached x (the fence), and only while its subject
//     has no revocation after the watch's start; otherwise it ends;
//   - it forwards what judge shows, skips what it skips (an ADDED event
//     that is not shown never reached the client's cache: skipped too), and
//     ends instead of sending what it withholds. Without a revocation of
//     its subject since its start a resume would replay the same event into
//     the same end, so it then ends with an in-stream error the client
//     does not resume from: 410 for a withheld object (the client relists,
//     and its list leaves the object out), 500 for a failed decision (the
//     client backs off).
type fencedWatch struct {
	subject string
	start   uint64 // the revision the client's view starts from
	in      watch.Interface
	out     chan watch.Event
	done    chan struct{}
	once    sync.Once
	table   *Table
	judge   Judge
	opts    WatchOpts
	relOnce sync.Once
}

// NewWatch is subject's watch in on t, from revision start (the revision
// the client's view starts from), decided by j; o holds what it gives back
// when it ends. The caller has checked that subject has no revocation
// since start.
func NewWatch(ctx context.Context, subject string, start uint64, in watch.Interface, t *Table, j Judge, o WatchOpts) watch.Interface {
	w := &fencedWatch{subject: subject, start: start, in: in, out: make(chan watch.Event, watchBuffer), done: make(chan struct{}), table: t,
		judge: j, opts: o}
	t.add(subject, w)
	// A revocation between the caller's check and the registration found
	// no watch to end: end it now.
	if t.RevokedSince(subject, start) {
		w.end(closeRevocation)
	}
	go w.run(ctx)
	return w
}

func (w *fencedWatch) ResultChan() <-chan watch.Event { return w.out }

// Stop is the client's stop: an ordinary disconnect.
func (w *fencedWatch) Stop() { w.end(closeOrdinary) }

// stop is the table's (Table.Revoke, RevokeAll, SetDegraded).
func (w *fencedWatch) stop(reason string) { w.end(reason) }

// from is the revision the client's view starts from.
func (w *fencedWatch) from() uint64 { return w.start }

// end ends the watch once, counting why.
func (w *fencedWatch) end(reason string) {
	w.once.Do(func() {
		w.table.m.watchEnds.WithLabelValues(reason).Inc()
		close(w.done)
		w.in.Stop()
	})
}

func (w *fencedWatch) releaseRelist() {
	if w.opts.Relist != nil {
		w.relOnce.Do(w.opts.Relist)
	}
}

// expired is the in-stream end of a watch that was about to deliver a
// withheld object while its subject had no revocation since its start: the
// client relists (410), and the list leaves the object out.
func expired() *metav1.Status {
	return &apierrors.NewResourceExpired("this watch cannot continue: list afresh").ErrStatus
}

// forbidden is the in-stream end of a watch that was about to deliver an
// object the subject may not see while it had no revocation since the
// watch's start (Forbid): the client's relist is refused too.
func forbidden() *metav1.Status {
	return &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusForbidden,
		Reason: metav1.StatusReasonForbidden, Message: "this watch reaches an object outside its subject's scope"}
}

// internalError is the in-stream end of a watch whose decision on an event
// failed: the client backs off before it relists. The cause stays in the
// server's log.
func internalError() *metav1.Status {
	return &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusInternalServerError,
		Reason: metav1.StatusReasonInternalError, Message: "the cell could not decide on an event: retry later"}
}

func (w *fencedWatch) run(ctx context.Context) {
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
	defer w.table.remove(w.subject, w)
	defer func() {
		if w.opts.Release != nil {
			w.opts.Release()
		}
	}()
	defer w.releaseRelist()
	reason := closeOrdinary
	defer func() { w.end(reason) }()
	// A panic on an event ends this watch, never the server: it runs
	// first among the deferred calls, while the watch is still open.
	defer func() {
		if p := recover(); p != nil {
			utilruntime.HandleError(fmt.Errorf("the fence panicked on a watch of %s: %v", w.subject, p))
			reason = closePanic
			w.send(watch.Event{Type: watch.Error, Object: internalError()})
		}
	}()
	var hold <-chan time.Time
	if w.opts.Relist != nil && w.opts.Legacy {
		t := time.NewTimer(legacyRelistHold)
		defer t.Stop()
		hold = t.C
	}
	// failClosed ends the watch on what it must not deliver: silently on a
	// revocation since its start (the client's resume is refused), with an
	// in-stream status otherwise. The decision may have read an owner
	// unbound at a revision the revocation watch has not reached yet: it
	// first waits for etcd's current revision (the resume barrier), and
	// ends silently if it cannot (the client's resume waits for it again).
	failClosed := func(why string, status *metav1.Status) {
		if w.opts.Current != nil {
			cur, err := w.opts.Current(ctx)
			if err == nil {
				err = w.table.WaitProgress(ctx, cur, fenceTimeout)
			}
			if err != nil {
				if ctx.Err() == nil {
					reason = closeProgressTimeout
				}
				return
			}
		}
		if w.table.RevokedSince(w.subject, w.start) {
			reason = closeRevocation
			return
		}
		reason = why
		w.send(watch.Event{Type: watch.Error, Object: status})
	}
	for {
		var ev watch.Event
		var ok bool
		select {
		case <-w.done:
			return
		case <-hold:
			hold = nil
			w.releaseRelist()
			continue
		case ev, ok = <-w.in.ResultChan():
		}
		if !ok {
			return
		}
		if ev.Type == watch.Error {
			w.send(ev)
			return
		}
		rv := ResourceVersion(ev.Object)
		if rv == 0 {
			// Without a revision there is no fence: fail closed.
			utilruntime.HandleError(fmt.Errorf("a %s event without a resourceVersion on a watch of %s", ev.Type, w.subject))
			failClosed(closeJudgeError, internalError())
			return
		}
		// The fence: every revocation at or before rv is known first.
		if err := w.table.WaitProgress(ctx, rv, fenceTimeout); err != nil {
			if ctx.Err() == nil {
				reason = closeProgressTimeout
			}
			return
		}
		if w.table.RevokedSince(w.subject, w.start) {
			reason = closeRevocation
			return
		}
		if w.opts.Legacy && rv > w.start {
			// Past the initial events of a watch from "" or "0".
			w.releaseRelist()
		}
		if ev.Type == watch.Bookmark {
			if !w.send(ev) {
				return
			}
			if w.opts.Legacy || initialEventsEnd(ev.Object) {
				w.releaseRelist()
			}
			continue
		}
		switch v, err := w.decide(ctx, ev); {
		case err == nil && v == Show:
			if !w.send(ev) {
				return
			}
		case err == nil && v == Forbid:
			failClosed(closeWithheld, forbidden())
			return
		case err == nil && (v == Skip || ev.Type == watch.Added):
			// Nothing the client's cache must lose.
		case err != nil:
			utilruntime.HandleError(fmt.Errorf("deciding on a %s event at revision %d for %s: %w", ev.Type, rv, w.subject, err))
			why := closeJudgeError
			if errors.As(err, new(*panicked)) {
				why = closePanic
			}
			failClosed(why, internalError())
			return
		default:
			failClosed(closeWithheld, expired())
			return
		}
	}
}

// panicked is a judge's panic, as an error.
type panicked struct{ v any }

func (p *panicked) Error() string { return fmt.Sprintf("the boundary panicked: %v", p.v) }

// decide is judge, with a panic turned into an error.
func (w *fencedWatch) decide(ctx context.Context, ev watch.Event) (v Verdict, err error) {
	defer func() {
		if p := recover(); p != nil {
			v, err = Withhold, &panicked{p}
		}
	}()
	return w.judge(ctx, ev.Type, ev.Object)
}

// send hands ev to the client; a client that leaves watchBuffer events
// unread for slowConsumer is disconnected.
func (w *fencedWatch) send(ev watch.Event) bool {
	if !w.table.registered(w.subject, w) {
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

// ResourceVersion is obj's resourceVersion, 0 if it has none or it does not
// parse.
func ResourceVersion(obj runtime.Object) uint64 {
	m, err := meta.Accessor(obj)
	if err != nil {
		return 0
	}
	rv, _ := storage.APIObjectVersioner{}.ParseResourceVersion(m.GetResourceVersion())
	return rv
}
