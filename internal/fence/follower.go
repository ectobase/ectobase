// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
)

// restartDelay spaces the revocation watch's relists after an error;
// rewatchDelay its re-watches (a transient failure: an etcd leader change,
// a cancelled watch).
var (
	restartDelay = time.Second
	rewatchDelay = 100 * time.Millisecond
)

// Revocation is a subject's loss of authority at an etcd revision.
type Revocation struct {
	Subject  string
	Revision uint64
}

// Source is one resource a Follower follows in etcd, and how its changes
// revoke subjects. The cell's boundary has one (MachineInstances: an
// instance leaving a host revokes the host); central's cell boundary two.
type Source struct {
	// GroupResource and New name the resource for the server's storage
	// configuration; New and NewList make its objects and lists.
	GroupResource schema.GroupResource
	New, NewList  func() runtime.Object
	// Prefix is the resource's etcd key prefix, as its installed store keys
	// it.
	Prefix string
	// Reset starts the source over from list, a list of every object at
	// one revision: what happened before it is unknown (the follower ends
	// every open watch and raises the floor to the list's revision).
	Reset func(list runtime.Object) error
	// Apply returns the revocations one ADDED, MODIFIED or DELETED event
	// causes. An error fails the source's watch, which lists again.
	Apply func(watch.Event) ([]Revocation, error)
}

// Follower is the revocation watch (cell-apiserver spec §10a.2): one watch
// on etcd itself (not the watch cache) per Source, with progress
// notifications. It applies each event's revocations to its Table before
// it advances the table's progress, which is the least revision every
// source has applied; a relist of any source raises the table's floor to
// the list's revision. It asks etcd for a progress notification whenever a
// watch waits for one (Table.WaitProgress), so progress keeps up with etcd
// while nothing changes. The table is synced once every source's first
// list is applied, and running while every source's watch is.
type Follower struct {
	table *Table
	hooks Hooks

	mu       sync.Mutex
	progress []uint64 // per source: the revision it has applied
	synced   []bool
	running  []bool
}

// NewFollower returns a follower that keeps t, with hooks (the zero Hooks
// in production).
func NewFollower(t *Table, hooks Hooks) *Follower { return &Follower{table: t, hooks: hooks} }

// Start opens the sources' raw storage with opts and runs the follower
// until ctx ends.
func (f *Follower) Start(ctx context.Context, opts generic.RESTOptionsGetter, sources ...Source) error {
	if len(sources) == 0 {
		return errors.New("the revocation watch has no source")
	}
	raws := make([]storage.Interface, len(sources))
	var destroys []func()
	destroyAll := func() {
		for _, d := range destroys {
			d()
		}
	}
	configs := make([]generic.RESTOptions, len(sources))
	for i, src := range sources {
		o, err := opts.GetRESTOptions(src.GroupResource, src.New())
		if err != nil {
			return fmt.Errorf("the revocation watch's storage: %w", err)
		}
		configs[i] = o
	}
	// Progress is one etcd's revision (the least the sources applied, the
	// highest current one): revisions of different etcds are unrelated.
	for i, o := range configs[1:] {
		if !slices.Equal(o.StorageConfig.Transport.ServerList, configs[0].StorageConfig.Transport.ServerList) {
			return fmt.Errorf("the revocation watch follows one etcd: %s is stored on %v, %s on %v", sources[i+1].GroupResource,
				o.StorageConfig.Transport.ServerList, sources[0].GroupResource, configs[0].StorageConfig.Transport.ServerList)
		}
	}
	for i, src := range sources {
		o := configs[i]
		raw, destroy, err := generic.NewRawStorage(o.StorageConfig, src.New, src.NewList, src.Prefix)
		if err != nil {
			destroyAll()
			return fmt.Errorf("the revocation watch's storage: %w", err)
		}
		raws[i] = raw
		destroys = append(destroys, destroy)
	}
	f.init(len(sources))
	go func() {
		defer destroyAll()
		if d := f.hooks.SyncDelay; d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return
			}
		}
		go f.serveProgressRequests(ctx, raws)
		go f.checkHealth(ctx, raws)
		go f.sampleLag(ctx, raws)
		var wg sync.WaitGroup
		for i, src := range sources {
			wg.Go(func() { f.run(ctx, i, raws[i], src) })
		}
		wg.Wait()
	}()
	return nil
}

// init sizes the per-source state for n sources.
func (f *Follower) init(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.progress, f.synced, f.running = make([]uint64, n), make([]bool, n), make([]bool, n)
}

// run runs source i's watch until ctx ends. It lists once, then watches;
// when the watch fails it watches again from the source's progress (the
// revision of the last event or progress notification it applied), so an
// etcd leader change or a cancelled watch costs no subject a relist. Only
// when etcd has compacted that revision away, or a watch cannot be opened,
// does it list again: that raises the floor and ends every open watch
// (history before the list is unknown).
func (f *Follower) run(ctx context.Context, i int, raw storage.Interface, src Source) {
	started := time.Now()
	interrupt := f.hooks.InterruptRevocationsAfter
	var from uint64 // 0: list first
	for ctx.Err() == nil {
		wctx, cancel := context.WithCancel(ctx)
		var t *time.Timer
		delay := 0 * time.Second
		if interrupt > 0 {
			t = time.AfterFunc(time.Until(started.Add(interrupt)), cancel)
			interrupt, delay = 0, f.hooks.InterruptFor
		}
		next, err := f.watch(wctx, i, raw, src, started, from)
		if t != nil {
			t.Stop()
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		if next == 0 {
			delay = max(delay, restartDelay)
			utilruntime.HandleError(fmt.Errorf("the revocation watch of %s (restarting from a new list): %w", src.GroupResource, err))
		} else {
			delay = max(delay, rewatchDelay)
			utilruntime.HandleError(fmt.Errorf("the revocation watch of %s (watching again from revision %d): %w", src.GroupResource, next, err))
		}
		from = next
		select {
		case <-time.After(delay):
		case <-ctx.Done():
		}
	}
}

// progressRequestInterval is the shortest time between two progress
// requests: deliveries that wait meanwhile share the next one.
const progressRequestInterval = 2 * time.Millisecond

// progressRetry is how long a progress request waits for its answer before
// the next one: etcd drops a request while the watch stream catches up.
const progressRetry = 10 * time.Millisecond

// serveProgressRequests asks etcd for a progress notification on every
// source's watch stream when a waiter kicks. One request is in flight at a
// time: the next waits for the answer (any advance) or progressRetry, and
// progressRequestInterval at least, so the request rate is bounded per
// replica, whatever the number of waiting watches; one advance releases
// them all.
func (f *Follower) serveProgressRequests(ctx context.Context, raws []storage.Interface) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-f.table.Kicks():
		}
		answered := f.table.Advanced()
		f.table.m.progressRequests.Inc()
		for _, raw := range raws {
			if err := raw.RequestWatchProgress(ctx); err != nil && ctx.Err() == nil {
				utilruntime.HandleError(fmt.Errorf("requesting the revocation watch's progress: %w", err))
			}
		}
		select {
		case <-answered:
		case <-time.After(progressRetry):
		case <-ctx.Done():
			return
		}
		select {
		case <-time.After(progressRequestInterval):
		case <-ctx.Done():
			return
		}
	}
}

// errCompacted: etcd no longer has the history the revocation watch would
// continue from.
var errCompacted = errors.New("etcd compacted the revision the revocation watch continues from")

// watch applies source i's watch until it fails. With from 0 it first
// lists every object and applies the list (the floor: what happened
// before it is unknown); otherwise it watches on from revision from, whose
// events up to it are applied. It returns the revision to watch on from
// next, or 0 if the next attempt must list: etcd compacted that history
// away, or no watch could be opened.
func (f *Follower) watch(ctx context.Context, i int, raw storage.Interface, src Source, started time.Time, from uint64) (uint64, error) {
	if from == 0 {
		list := src.NewList()
		if err := raw.GetList(ctx, src.Prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list); err != nil {
			return 0, fmt.Errorf("listing %s: %w", src.GroupResource, err)
		}
		rv, err := listRevision(list)
		if err != nil || rv == 0 {
			return 0, fmt.Errorf("listing %s: no resourceVersion", src.GroupResource)
		}
		if err := f.reset(i, src, list, rv); err != nil {
			return 0, err
		}
		from = rv
	}
	w, err := raw.Watch(ctx, src.Prefix, storage.ListOptions{
		ResourceVersion: strconv.FormatUint(from, 10), Recursive: true, Predicate: storage.Everything, ProgressNotify: true,
	})
	if err != nil {
		return 0, fmt.Errorf("watching %s: %w", src.GroupResource, err)
	}
	defer w.Stop()
	f.setRunning(i, true)
	defer f.setRunning(i, false)
	var stall <-chan time.Time
	if d := f.hooks.StallRevocationsAfter; d > 0 {
		stall = time.After(time.Until(started.Add(d)))
	}
	events := delayed(ctx, w.ResultChan(), f.hooks.RevocationDelay)
	for {
		var ev watch.Event
		var ok bool
		select {
		case ev, ok = <-events:
		case <-stall:
			<-ctx.Done() // a stalled consumer: nothing is applied any more
			return f.progressOf(i), ctx.Err()
		}
		if !ok {
			break
		}
		if hold := f.hooks.HoldSource; hold != nil {
			hold(ctx, src.GroupResource.Resource)
		}
		if ev.Type == watch.Error {
			err := apierrors.FromObject(ev.Object)
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				return 0, fmt.Errorf("%w: %w", errCompacted, err)
			}
			return f.progressOf(i), fmt.Errorf("the %s watch failed: %w", src.GroupResource, err)
		}
		if err := f.apply(i, src, ev); err != nil {
			return 0, err
		}
	}
	if ctx.Err() != nil {
		return f.progressOf(i), fmt.Errorf("the %s watch was interrupted", src.GroupResource)
	}
	return f.progressOf(i), fmt.Errorf("the %s watch ended", src.GroupResource)
}

func listRevision(list runtime.Object) (uint64, error) {
	l, err := meta.ListAccessor(list)
	if err != nil {
		return 0, err
	}
	return storage.APIObjectVersioner{}.ParseResourceVersion(l.GetResourceVersion())
}

// reset starts source i over from a list at revision rv: what happened
// before rv is unknown, so every open watch ends and nothing resumes from
// before rv. The table is synced once every source has listed.
func (f *Follower) reset(i int, src Source, list runtime.Object, rv uint64) error {
	if err := src.Reset(list); err != nil {
		return fmt.Errorf("listing %s: %w", src.GroupResource, err)
	}
	f.table.RevokeAll(rv)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.progress[i] = max(f.progress[i], rv)
	f.table.Advance(minOf(f.progress))
	f.synced[i] = true
	if all(f.synced) {
		f.table.SetSynced()
	}
	return nil
}

// apply applies one event of source i's watch: its revocations first, then
// the progress.
func (f *Follower) apply(i int, src Source, ev watch.Event) error {
	switch ev.Type {
	case watch.Error:
		return fmt.Errorf("the %s watch failed: %w", src.GroupResource, apierrors.FromObject(ev.Object))
	case watch.Bookmark:
	case watch.Added, watch.Modified, watch.Deleted:
		revs, err := src.Apply(ev)
		if err != nil {
			return err
		}
		for _, r := range revs {
			f.table.Revoke(r.Subject, r.Revision)
		}
	default:
		return fmt.Errorf("the %s watch sent a %s event", src.GroupResource, ev.Type)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.progress[i] = max(f.progress[i], ResourceVersion(ev.Object))
	f.table.Advance(minOf(f.progress))
	return nil
}

// progressOf is the revision source i has applied.
func (f *Follower) progressOf(i int) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.progress[i]
}

// setRunning records whether source i's watch runs; the table runs while
// every source's does.
func (f *Follower) setRunning(i int, running bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.running[i] = running
	f.table.SetRunning(all(f.running))
}

func minOf(s []uint64) uint64 {
	m := s[0]
	for _, v := range s[1:] {
		m = min(m, v)
	}
	return m
}

func all(s []bool) bool {
	for _, b := range s {
		if !b {
			return false
		}
	}
	return true
}

// delayed passes in's events on, each d after it arrived, in order: the
// cellfaults build's late revocation watch (Hooks.RevocationDelay).
func delayed(ctx context.Context, in <-chan watch.Event, d time.Duration) <-chan watch.Event {
	if d <= 0 {
		return in
	}
	type timed struct {
		at time.Time
		ev watch.Event
	}
	buf := make(chan timed, 10000)
	out := make(chan watch.Event)
	go func() {
		defer close(buf)
		for ev := range in {
			buf <- timed{time.Now(), ev}
		}
	}()
	go func() {
		defer close(out)
		for t := range buf {
			select {
			case <-time.After(time.Until(t.at.Add(d))):
			case <-ctx.Done():
				return
			}
			select {
			case out <- t.ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

// checkHealth reads etcd's current revision linearizably every
// defaultHealthCheck and waits for the revocation watch to reach it: the
// revocation watch is unhealthy while it does not within the lag bound, or
// while etcd has not answered for that long (Table.Healthy). A replica
// unhealthy, for whatever reason, for longer than the lag bound is
// degraded (Table.SetDegraded): it sends its subjects to another replica.
// The causes go to the server's log, never to clients.
func (f *Follower) checkHealth(ctx context.Context, raws []storage.Interface) {
	bound := f.table.limits.LagBound
	lastAnswer := time.Now()
	var unhealthySince time.Time
	var reported string
	t := time.NewTicker(defaultHealthCheck)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !f.table.Synced() {
			continue
		}
		f.checkOnce(ctx, raws, bound, &lastAnswer)
		if ctx.Err() != nil {
			return
		}
		err := f.table.Healthy()
		switch {
		case err == nil:
			unhealthySince = time.Time{}
			if reported != "" {
				utilruntime.HandleError(errors.New("the revocation watch is healthy again"))
				reported = ""
			}
		case unhealthySince.IsZero():
			unhealthySince = time.Now()
		}
		if err != nil && err.Error() != reported {
			utilruntime.HandleError(fmt.Errorf("the revocation watch is unhealthy: %w", err))
			reported = err.Error()
		}
		f.table.SetDegraded(err != nil && time.Since(unhealthySince) > bound)
	}
}

// checkOnce is one health check: etcd's current revision, read
// linearizably through every source, and the revocation watch reaching it
// within bound.
func (f *Follower) checkOnce(ctx context.Context, raws []storage.Interface, bound time.Duration, lastAnswer *time.Time) {
	current, err := currentRevision(ctx, raws)
	if err != nil {
		if time.Since(*lastAnswer) > bound {
			f.table.SetHealth(fmt.Errorf("etcd has not answered for %v: %w", time.Since(*lastAnswer).Round(time.Second), err))
		}
		return
	}
	*lastAnswer = time.Now()
	if err := f.table.WaitProgress(ctx, current, bound); err != nil {
		if ctx.Err() == nil {
			f.table.SetHealth(fmt.Errorf("the revocation watch is behind etcd: at revision %d, etcd at %d for over %v",
				f.table.Progress(), current, bound))
		}
		return
	}
	f.table.SetHealth(nil)
}

// lagGrace is how long a lag sample lets the revocation watch catch up
// with the revision it read: the time a progress notification takes, so an
// idle collection does not count as lag.
const lagGrace = 100 * time.Millisecond

// sampleLag sets progress_lag_revisions every defaultHealthCheck,
// independently of the health check (which waits up to the lag bound): etcd's
// current revision, read linearizably, minus the revocation watch's
// progress lagGrace later.
func (f *Follower) sampleLag(ctx context.Context, raws []storage.Interface) {
	t := time.NewTicker(defaultHealthCheck)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !f.table.Synced() {
			continue
		}
		current, err := currentRevision(ctx, raws)
		if err != nil {
			continue
		}
		_ = f.table.WaitProgress(ctx, current, lagGrace)
		f.table.m.progressLag.Set(float64(current - min(f.table.Progress(), current)))
	}
}

// currentRevision is the highest current revision, read linearizably,
// through every source's storage (one etcd: Start refuses sources on
// different etcds), or the first source's error.
func currentRevision(ctx context.Context, raws []storage.Interface) (uint64, error) {
	var current uint64
	for _, raw := range raws {
		rv, err := raw.GetCurrentResourceVersion(ctx)
		if err != nil {
			return 0, err
		}
		current = max(current, rv)
	}
	return current, nil
}
