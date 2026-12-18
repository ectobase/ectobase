// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
)

// boundedWatch is a hypervisor's watch: it forwards only what the current
// predicate allows, never a deletion, and ends instead of sending what it
// withholds. Ending it is enough: the client relists, and its informer
// emits the deletion from its own cache. A revocation of its host ends it
// too (Watches.Revoke).
type boundedWatch struct {
	host    string
	in      watch.Interface
	out     chan watch.Event
	done    chan struct{}
	once    sync.Once
	reg     *Watches
	visible func(context.Context, runtime.Object) (bool, error)
}

func newBoundedWatch(ctx context.Context, host string, in watch.Interface, reg *Watches,
	visible func(context.Context, runtime.Object) (bool, error)) watch.Interface {
	w := &boundedWatch{host: host, in: in, out: make(chan watch.Event), done: make(chan struct{}), reg: reg, visible: visible}
	reg.add(host, w)
	go w.run(ctx)
	return w
}

func (w *boundedWatch) ResultChan() <-chan watch.Event { return w.out }

// Stop is the client's (or the server's) stop.
func (w *boundedWatch) Stop() { w.stop() }

func (w *boundedWatch) stop() { w.once.Do(func() { close(w.done); w.in.Stop() }) }

func (w *boundedWatch) run(ctx context.Context) {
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
					// Never in the client's cache: skipped.
				default:
					// Withheld, or the owner could not be read (fail
					// closed): this watch ends, the client relists.
					return
				}
			default:
				// DELETED, genuine or the cacher's selector exit (which
				// carries the previous object): never sent.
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
