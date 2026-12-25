//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	fences []string
	// closing: the watches end now because the scenario does.
	closing bool
	// blind says why the Fences of central or of a cell are not known, by its name.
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
	b := &books{before: map[string]sim.Holdings{}, blind: map[string]error{}}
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

// watchFences follows the Fences in api until ctx ends. A scenario may stop central: then it
// looks at those that are there once the API is back, and goes on.
func (w *world) watchFences(ctx context.Context, b *books, where string, api client.WithWatch) error {
	seen := map[types.UID]bool{}
	appeared := func(f *runtimev1alpha1.Fence) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if !seen[f.UID] {
			seen[f.UID] = true
			b.fences = append(b.fences, where+": "+line(f))
		}
	}
	follow := func() (watch.Interface, error) {
		now := &runtimev1alpha1.FenceList{}
		if err := api.List(ctx, now, client.InNamespace(w.ns)); err != nil {
			return nil, err
		}
		for i := range now.Items {
			appeared(&now.Items[i])
		}
		return api.Watch(ctx, &runtimev1alpha1.FenceList{}, client.InNamespace(w.ns),
			&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: now.ResourceVersion}})
	}
	blind := func(why error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if !b.closing {
			b.blind[where] = why
		}
	}
	events, err := follow()
	if err != nil {
		return err
	}
	go func() {
		for {
			for e := range events.ResultChan() {
				if f, ok := e.Object.(*runtimev1alpha1.Fence); ok {
					appeared(f)
				}
			}
			events.Stop()
			err := errors.New("the watch of the Fences in " + where + " ended")
			for err != nil {
				blind(err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(poll):
				}
				events, err = follow()
			}
			blind(nil)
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
	if err := w.await(ctx, "no provider holds an attachment of the scenario any more, at its backend or on a host", func() (err error) {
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

// held is an error that names the attachments of now that were not there before.
func (b *books) held(now []sim.Holdings) error {
	var left []string
	for _, h := range now {
		if more := added(b.before[h.Part].Attachments, h.Attachments); len(more) > 0 {
			left = append(left, fmt.Sprintf("%s holds %v", h.Part, more))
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
// block, not even for a moment.
func (b *books) nobodyCutOff(blocks []string, blocked int, w *world) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var seen []string
	if len(b.fences) > 0 {
		seen = append(seen, fmt.Sprintf("%d Fences: %s", len(b.fences), strings.Join(b.fences, "; ")))
	}
	if len(blocks) > 0 || blocked > 0 {
		seen = append(seen, fmt.Sprintf("the providers made %d blocks, and keep %q", blocked, blocks))
	}
	if err := errors.Join(slices.Collect(maps.Values(b.blind))...); err != nil {
		seen = append(seen, err.Error())
	}
	if len(seen) == 0 {
		return nil
	}
	return w.unexpected("nobody is fenced or blocked in this scenario, as it loses no host and no cell", errors.New(strings.Join(seen, "; ")), 0)
}
