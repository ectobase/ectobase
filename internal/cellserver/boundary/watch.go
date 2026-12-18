// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

// boundedWatch is a hypervisor's watch: it forwards only what the current
// predicate allows, and ends instead of sending what it withholds.
type boundedWatch struct {
	host    string
	in      watch.Interface
	out     chan watch.Event
	done    chan struct{}
	once    sync.Once
	rev     *Revocations
	visible func(context.Context, runtime.Object) (bool, error)
}

// newBoundedWatch registers and starts the wrapped watch; resumeRV is the
// requested resourceVersion of a resume (nil otherwise).
func newBoundedWatch(ctx context.Context, host string, in watch.Interface, resumeRV *uint64, rev *Revocations,
	visible func(context.Context, runtime.Object) (bool, error)) (watch.Interface, error) {
	w := &boundedWatch{host: host, in: in, out: make(chan watch.Event), done: make(chan struct{}), rev: rev, visible: visible}
	if err := rev.open(host, resumeRV, w); err != nil {
		in.Stop()
		return nil, err
	}
	go w.run(ctx)
	return w, nil
}

func (w *boundedWatch) ResultChan() <-chan watch.Event { return w.out }

// Stop is the client's (or the server's) stop.
func (w *boundedWatch) Stop() { w.stop() }

func (w *boundedWatch) stop() { w.once.Do(func() { close(w.done); w.in.Stop() }) }

func (w *boundedWatch) run(ctx context.Context) {
	defer close(w.out)
	defer w.rev.close(w.host, w)
	for {
		select {
		case <-w.done:
			return
		case ev, ok := <-w.in.ResultChan():
			if !ok {
				return
			}
			switch ev.Type {
			case watch.Bookmark:
				if !w.send(ev) {
					return
				}
			case watch.Error:
				w.send(ev)
				return
			case watch.Added, watch.Modified:
				ok, err := w.visible(ctx, ev.Object)
				switch {
				case err == nil && ok:
					if !w.send(ev) {
						return
					}
				case err == nil && ev.Type == watch.Added:
					// Not in the client's cache: skip without a revocation.
				default:
					w.rev.Revoke(w.host, rvOf(ev.Object))
					return
				}
			default: // Deleted: never sent; the client learns it by relisting.
				w.rev.Revoke(w.host, rvOf(ev.Object))
				return
			}
		}
	}
}

func (w *boundedWatch) send(ev watch.Event) bool {
	if !w.rev.deliver(w.host, w, rvOf(ev.Object)) {
		return false
	}
	select {
	case w.out <- ev:
		return true
	case <-w.done:
		return false
	}
}

// rvOf is obj's resourceVersion, 0 if it has none or it does not parse.
func rvOf(obj runtime.Object) uint64 {
	m, err := meta.Accessor(obj)
	if err != nil {
		return 0
	}
	rv, _ := storage.APIObjectVersioner{}.ParseResourceVersion(m.GetResourceVersion())
	return rv
}
