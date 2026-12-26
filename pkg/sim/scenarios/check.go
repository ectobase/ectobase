//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

// The check after every scenario: nothing of its Machines is left in the APIs
// (nothingLeft), on the hosts and at the providers, and nobody was cut off unless
// the scenario lost a host or a cell.

// books is what the check compares the end with.
type books struct {
	// before are the providers' holdings when the scenario began, by part.
	before map[string]sim.Holdings

	mu sync.Mutex
	// fences are the Fences that appeared, one line for each. They go with
	// their Machines, so a look at the end would not show them.
	fences map[types.UID]string
	// decided are those by which central had a disk's backend decide who has a Machine
	// (decidedOnce). They cut off nobody that works.
	decided map[types.UID]bool
	// closing: the watches end now because the scenario does.
	closing bool
	// blind says for each API whose Fences are not known at the moment why.
	blind map[string]error
	// stop ends the watches; nil without any.
	stop func()
}

// open begins the check. ctx is the environment's, not the scenario's: the watch
// goes on while the scenario is cleaned up.
func (w *world) open(ctx context.Context) error {
	now, err := w.holdings(ctx)
	if err != nil {
		return err
	}
	b := &books{before: map[string]sim.Holdings{}, fences: map[types.UID]string{}, decided: map[types.UID]bool{}, blind: map[string]error{}}
	for _, h := range now {
		b.before[h.Part] = h
	}
	if !w.loss {
		ctx, stop := context.WithCancel(ctx)
		b.stop = func() {
			b.mu.Lock()
			b.closing = true
			b.mu.Unlock()
			stop()
		}
		if err := w.watchFences(ctx, b, "central", w.central); err != nil {
			b.stop()
			return err
		}
		for _, c := range w.cells {
			if err := w.watchFences(ctx, b, c.Name(), c.api); err != nil {
				b.stop()
				return err
			}
		}
	}
	w.books = b
	return nil
}

// watchFences notes every Fence that appears in api.
func (w *world) watchFences(ctx context.Context, b *books, where string, api client.WithWatch) error {
	note := func(o client.Object) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if f := o.(*runtimev1alpha1.Fence); b.fences[f.UID] == "" {
			b.fences[f.UID] = where + ": " + line(f)
		}
	}
	look := func(why error) (closing bool) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if delete(b.blind, where); why != nil {
			b.blind[where] = fmt.Errorf("the Fences in %s are not known: %w", where, why)
		}
		return b.closing
	}
	return w.follow(ctx, api, func() client.ObjectList { return &runtimev1alpha1.FenceList{} }, note, look)
}

// follow calls note for each object of a list in the scenario's namespace, and again for
// each change of one. A scenario may stop central, which ends the watch: it goes on from
// where it was. An API server that started anew may not know that place any more. Then the
// objects that are there count, and only one that came and went within the moment around the
// start is missed. look is told why nothing is seen at the moment, or nil once it is again,
// and whether to go on.
func (w *world) follow(ctx context.Context, api client.WithWatch, list func() client.ObjectList, note func(client.Object), look func(why error) (closing bool)) error {
	at := ""
	watching := func() (watch.Interface, error) {
		if at == "" {
			now := list()
			if err := api.List(ctx, now, client.InNamespace(w.ns)); err != nil {
				return nil, err
			}
			if err := meta.EachListItem(now, func(o runtime.Object) error { note(o.(client.Object)); return nil }); err != nil {
				return nil, err
			}
			at = now.GetResourceVersion()
		}
		return api.Watch(ctx, list(), client.InNamespace(w.ns),
			&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: at, AllowWatchBookmarks: true}})
	}
	events, err := watching()
	if err != nil {
		return err
	}
	go func() {
		for {
			why := errors.New("the watch ended")
			for e := range events.ResultChan() {
				o, ok := e.Object.(client.Object)
				if !ok {
					why = apierrors.FromObject(e.Object)
					break
				}
				at = o.GetResourceVersion()
				if e.Type != watch.Bookmark {
					note(o)
				}
			}
			events.Stop()
			for {
				if apierrors.IsResourceExpired(why) || apierrors.IsGone(why) {
					at = ""
				}
				if look(why) {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(200 * time.Millisecond):
				}
				if events, why = watching(); why == nil {
					break
				}
			}
			look(nil)
		}
	}()
	return nil
}

// holdings are those of the simulated parts and of the Fixture's.
func (w *world) holdings(ctx context.Context) ([]sim.Holdings, error) {
	all, err := w.env.Holdings(ctx)
	if err != nil {
		return nil, err
	}
	if w.fixture.Holdings != nil {
		more, err := w.fixture.Holdings(ctx, w.env)
		if err != nil {
			return nil, fmt.Errorf("the fixture's holdings: %w", err)
		}
		all = append(all, more...)
	}
	return all, nil
}

// holdingsWith are the holdings once each attachment that the plugins of h hold is at its
// backend too: a network's backend gets it only after its host attached it (Commit), and the
// VM may run by then. A provider of the fixture may not say what its backend holds.
func (w *world) holdingsWith(ctx context.Context, h *sim.Host) (all []sim.Holdings, err error) {
	err = w.await(ctx, "the backends have what the host "+h.Name()+" holds", func() error {
		if all, err = w.holdings(ctx); err != nil || w.fixture.Network != nil || w.fixture.Volume != nil {
			return err
		}
		var wrong []error
		for _, part := range all {
			if !strings.Contains(part.Part, "plugin of ") || !strings.HasSuffix(part.Part, h.Name()) {
				continue
			}
			for _, id := range part.Attachments {
				if backends, _ := holders(all, id); len(backends) == 0 {
					wrong = append(wrong, fmt.Errorf("no backend has %s of the %s", id, part.Part))
				}
			}
		}
		return errors.Join(wrong...)
	})
	return all, err
}

// settled is the end of the check, once the APIs have nothing of the scenario left.
func (w *world) settled(ctx context.Context) error {
	since := time.Now()
	for _, c := range w.cells {
		for _, h := range c.Hosts() {
			if err := w.inventory(ctx, c, h.Name(), "the host "+h.Name()+" has no machine, no open attachment, and no operation of which nobody knows how it ended", since,
				func(i *runtimev1alpha1.HostInventory) bool {
					return i.Machines == 0 && len(i.ForeignAttachments) == 0 && len(i.UnresolvedOperations) == 0
				}); err != nil {
				return err
			}
		}
	}

	if w.fixture.external() && w.fixture.Holdings == nil {
		leaveOut(ctx, "not checked: what the fixture's provider still holds or blocks, as it does not say so (Fixture.Holdings)")
	}
	var now []sim.Holdings
	if err := w.await(ctx, "no provider holds an attachment of the scenario any more, at its backend or on a host, and no backend a delegation", func() (err error) {
		if now, err = w.holdings(ctx); err != nil {
			return err
		}
		return w.books.held(now)
	}); err != nil {
		return err
	}
	blocks, blocked := w.books.blocks(now)
	if w.loss {
		keep(ctx, blocks)
		return nil
	}
	return w.books.nobodyCutOff(blocks, blocked, w)
}

// held is an error that names the attachments and the delegations of now that were not there
// before.
func (b *books) held(now []sim.Holdings) error {
	var left []string
	for _, h := range now {
		if more := added(b.before[h.Part].Attachments, h.Attachments); len(more) > 0 {
			left = append(left, fmt.Sprintf("%s holds %v", h.Part, more))
		}
		if more := added(b.before[h.Part].Delegations, h.Delegations); len(more) > 0 {
			left = append(left, fmt.Sprintf("%s still delegates %q", h.Part, more))
		}
	}
	if len(left) > 0 {
		return errors.New(strings.Join(left, "; "))
	}
	return nil
}

// blocks are those of now that were not there before, and how many were made since.
func (b *books) blocks(now []sim.Holdings) (kept []string, made int) {
	for _, h := range now {
		for _, block := range added(b.before[h.Part].Blocks, h.Blocks) {
			kept = append(kept, h.Part+": "+block)
		}
		made += h.Blocked - b.before[h.Part].Blocked
	}
	return kept, made
}

func added(before, now []string) []string {
	return slices.DeleteFunc(slices.Clone(now), func(s string) bool { return slices.Contains(before, s) })
}

// nobodyCutOff: the scenario lost no host and no cell, so there was no Fence and no
// block, not even for a moment. A Fence that decided may have blocked who had the disk
// until that let go of it.
func (b *books) nobodyCutOff(blocks []string, blocked int, w *world) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var seen []string
	var fences []string
	for uid, f := range b.fences {
		if !b.decided[uid] {
			fences = append(fences, f)
		}
	}
	if len(fences) > 0 {
		slices.Sort(fences)
		seen = append(seen, fmt.Sprintf("%d Fences: %s", len(fences), strings.Join(fences, "; ")))
	}
	if len(blocks) > 0 || blocked > 0 && len(b.decided) == 0 {
		seen = append(seen, fmt.Sprintf("the providers made %d blocks, and keep %q", blocked, blocks))
	}
	for _, why := range b.blind {
		seen = append(seen, why.Error())
	}
	if len(seen) == 0 {
		return nil
	}
	return w.unexpected("nobody is fenced or blocked in this scenario, as it loses no host and no cell", errors.New(strings.Join(seen, "; ")), 0)
}
