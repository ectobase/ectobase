// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/storage"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// restartDelay spaces the revocation watch's relists after an error;
// rewatchDelay its re-watches (a transient failure: an etcd leader change,
// a cancelled watch).
var (
	restartDelay = time.Second
	rewatchDelay = 100 * time.Millisecond
)

// SetRESTOptionsGetter gives the boundary the server's storage
// configuration: the revocation watch reads instances from etcd with it.
func (b *Boundary) SetRESTOptionsGetter(g generic.RESTOptionsGetter) { b.optsGetter = g }

// StartRevoker is the post-start hook that runs the revocation watch: a
// watch on etcd itself (not the watch cache) of every instance, with
// progress notifications. It applies each instance event to the revocation
// table before it advances the table's progress, and asks etcd for a
// progress notification whenever a hypervisor watch waits for one
// (Watches.WaitProgress), so progress keeps up with etcd while no instance
// changes. Watches is synced once its first list is applied.
func (b *Boundary) StartRevoker(hc genericapiserver.PostStartHookContext) error {
	if b.optsGetter == nil || b.instances == nil {
		return errors.New("the boundary has no instance storage")
	}
	gr := runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances").GroupResource()
	opts, err := b.optsGetter.GetRESTOptions(gr, &runtimeapi.MachineInstance{})
	if err != nil {
		return fmt.Errorf("the revocation watch's storage: %w", err)
	}
	// The instances' key prefix, as the installed store keys them.
	prefix := b.instances.KeyRootFunc(genericapirequest.NewContext())
	raw, destroy, err := generic.NewRawStorage(opts.StorageConfig, b.instances.NewFunc, b.instances.NewListFunc, prefix)
	if err != nil {
		return fmt.Errorf("the revocation watch's storage: %w", err)
	}
	ctx := hc
	go func() {
		defer destroy()
		if d := b.hooks.SyncDelay; d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return
			}
		}
		go b.serveProgressRequests(ctx, raw)
		go b.checkHealth(ctx, raw)
		go b.sampleLag(ctx, raw)
		b.runRevocations(ctx, raw, prefix)
	}()
	return nil
}

// runRevocations runs the revocation watch until ctx ends. It lists once,
// then watches; when the watch fails it watches again from its progress (the
// revision of the last event or progress notification it applied), so an
// etcd leader change or a cancelled watch costs no host a relist. Only when
// etcd has compacted that revision away, or a watch cannot be opened, does
// it list again: that raises the floor and ends every open watch (history
// before the list is unknown).
func (b *Boundary) runRevocations(ctx context.Context, raw storage.Interface, prefix string) {
	rev := &instanceRevocations{reg: b.Watches}
	started := time.Now()
	interrupt := b.hooks.InterruptRevocationsAfter
	var from uint64 // 0: list first
	for ctx.Err() == nil {
		wctx, cancel := context.WithCancel(ctx)
		var t *time.Timer
		delay := 0 * time.Second
		if interrupt > 0 {
			t = time.AfterFunc(time.Until(started.Add(interrupt)), cancel)
			interrupt, delay = 0, b.hooks.InterruptFor
		}
		next, err := b.watchInstances(wctx, raw, prefix, rev, started, from)
		if t != nil {
			t.Stop()
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		if next == 0 {
			delay = max(delay, restartDelay)
			utilruntime.HandleError(fmt.Errorf("the boundary's revocation watch (restarting from a new list): %w", err))
		} else {
			delay = max(delay, rewatchDelay)
			utilruntime.HandleError(fmt.Errorf("the boundary's revocation watch (watching again from revision %d): %w", next, err))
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

// serveProgressRequests asks etcd for a progress notification on the
// revocation watch's stream when a waiter kicks. One request is in flight
// at a time: the next waits for the answer (any advance) or progressRetry,
// and progressRequestInterval at least, so the request rate is bounded per
// replica, whatever the number of waiting watches; one advance releases
// them all.
func (b *Boundary) serveProgressRequests(ctx context.Context, raw storage.Interface) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Watches.Kicks():
		}
		answered := b.Watches.Advanced()
		progressRequests.Inc()
		if err := raw.RequestWatchProgress(ctx); err != nil && ctx.Err() == nil {
			utilruntime.HandleError(fmt.Errorf("requesting the revocation watch's progress: %w", err))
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

// watchInstances applies the instance watch to rev until it fails. With
// from 0 it first lists every instance and applies the list (the floor:
// what happened before it is unknown); otherwise it watches on from
// revision from, whose events up to it are applied. It returns the
// revision to watch on from next, or 0 if the next attempt must list:
// etcd compacted that history away, or no watch could be opened.
func (b *Boundary) watchInstances(ctx context.Context, raw storage.Interface, prefix string, rev *instanceRevocations, started time.Time,
	from uint64) (uint64, error) {
	if from == 0 {
		list := &runtimeapi.MachineInstanceList{}
		if err := raw.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list); err != nil {
			return 0, fmt.Errorf("listing instances: %w", err)
		}
		rv, err := storage.APIObjectVersioner{}.ParseResourceVersion(list.ResourceVersion)
		if err != nil || rv == 0 {
			return 0, errors.New("listing instances: no resourceVersion")
		}
		rev.reset(list.Items, rv)
		b.Watches.SetSynced()
		from = rv
	}
	w, err := raw.Watch(ctx, prefix, storage.ListOptions{
		ResourceVersion: strconv.FormatUint(from, 10), Recursive: true, Predicate: storage.Everything, ProgressNotify: true,
	})
	if err != nil {
		return 0, fmt.Errorf("watching instances: %w", err)
	}
	defer w.Stop()
	b.Watches.SetRunning(true)
	defer b.Watches.SetRunning(false)
	var stall <-chan time.Time
	if d := b.hooks.StallRevocationsAfter; d > 0 {
		stall = time.After(time.Until(started.Add(d)))
	}
	events := delayed(ctx, w.ResultChan(), b.hooks.RevocationDelay)
	for {
		var ev watch.Event
		var ok bool
		select {
		case ev, ok = <-events:
		case <-stall:
			<-ctx.Done() // a stalled consumer: nothing is applied any more
			return b.Watches.Progress(), ctx.Err()
		}
		if !ok {
			break
		}
		if ev.Type == watch.Error {
			err := apierrors.FromObject(ev.Object)
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				return 0, fmt.Errorf("%w: %w", errCompacted, err)
			}
			return b.Watches.Progress(), fmt.Errorf("the instance watch failed: %w", err)
		}
		if err := rev.apply(ev); err != nil {
			return 0, err
		}
	}
	if ctx.Err() != nil {
		return b.Watches.Progress(), errors.New("the instance watch was interrupted")
	}
	return b.Watches.Progress(), errors.New("the instance watch ended")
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

// instanceRevocations turns instance events into revocations: an instance
// that leaves a host (its spec.hostRef moves away or is cleared) revokes
// that host at the event's revision. A deletion is no revocation: a
// deleted instance's grant copies stay host's to delete (spec §10a.2).
type instanceRevocations struct {
	reg   *Watches
	bound map[string]string // namespace/name -> host
}

// reset starts over from a list at revision rv: what happened before rv is
// unknown, so every open watch ends and nothing resumes from before rv.
func (r *instanceRevocations) reset(items []runtimeapi.MachineInstance, rv uint64) {
	r.bound = map[string]string{}
	for i := range items {
		if h := hostOf(&items[i]); h != "" {
			r.bound[items[i].Namespace+"/"+items[i].Name] = h
		}
	}
	r.reg.RevokeAll(rv)
	r.reg.Advance(rv)
}

// apply applies one event of the watch: the revocation first, then the
// progress.
func (r *instanceRevocations) apply(ev watch.Event) error {
	switch ev.Type {
	case watch.Error:
		return fmt.Errorf("the instance watch failed: %w", apierrors.FromObject(ev.Object))
	case watch.Bookmark:
	case watch.Added, watch.Modified, watch.Deleted:
		i, ok := ev.Object.(*runtimeapi.MachineInstance)
		if !ok {
			return fmt.Errorf("the instance watch sent a %T", ev.Object)
		}
		key := i.Namespace + "/" + i.Name
		old, now := r.bound[key], hostOf(i)
		if ev.Type == watch.Deleted {
			now = ""
			delete(r.bound, key)
		} else if now == "" {
			delete(r.bound, key)
		} else {
			r.bound[key] = now
		}
		if old != "" && old != now && ev.Type != watch.Deleted {
			r.reg.Revoke(old, rvOf(i))
		}
	default:
		return fmt.Errorf("the instance watch sent a %s event", ev.Type)
	}
	r.reg.Advance(rvOf(ev.Object))
	return nil
}

func hostOf(i *runtimeapi.MachineInstance) string {
	if i == nil || i.Spec.HostRef == nil {
		return ""
	}
	return i.Spec.HostRef.Name
}

// checkHealth reads etcd's current revision linearizably every
// defaultHealthCheck and waits for the revocation watch to reach it: the
// revocation watch is unhealthy while it does not within the lag bound, or
// while etcd has not answered for that long (Watches.Healthy). A replica
// unhealthy, for whatever reason, for longer than the lag bound is
// degraded (Watches.SetDegraded): it sends its hosts to another replica.
// The causes go to the server's log, never to clients.
func (b *Boundary) checkHealth(ctx context.Context, raw storage.Interface) {
	bound := b.Watches.limits.LagBound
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
		if !b.Watches.Synced() {
			continue
		}
		b.checkOnce(ctx, raw, bound, &lastAnswer)
		if ctx.Err() != nil {
			return
		}
		err := b.Watches.Healthy()
		switch {
		case err == nil:
			unhealthySince = time.Time{}
			if reported != "" {
				utilruntime.HandleError(errors.New("the cell's revocation watch is healthy again"))
				reported = ""
			}
		case unhealthySince.IsZero():
			unhealthySince = time.Now()
		}
		if err != nil && err.Error() != reported {
			utilruntime.HandleError(fmt.Errorf("the cell's revocation watch is unhealthy: %w", err))
			reported = err.Error()
		}
		b.Watches.SetDegraded(err != nil && time.Since(unhealthySince) > bound)
	}
}

// checkOnce is one health check: etcd's current revision, read
// linearizably, and the revocation watch reaching it within bound.
func (b *Boundary) checkOnce(ctx context.Context, raw storage.Interface, bound time.Duration, lastAnswer *time.Time) {
	current, err := raw.GetCurrentResourceVersion(ctx)
	if err != nil {
		if time.Since(*lastAnswer) > bound {
			b.Watches.SetHealth(fmt.Errorf("etcd has not answered for %v: %w", time.Since(*lastAnswer).Round(time.Second), err))
		}
		return
	}
	*lastAnswer = time.Now()
	if err := b.Watches.WaitProgress(ctx, current, bound); err != nil {
		if ctx.Err() == nil {
			b.Watches.SetHealth(fmt.Errorf("the cell's revocation watch is behind etcd: at revision %d, etcd at %d for over %v",
				b.Watches.Progress(), current, bound))
		}
		return
	}
	b.Watches.SetHealth(nil)
}

// lagGrace is how long a lag sample lets the revocation watch catch up
// with the revision it read: the time a progress notification takes, so an
// idle instance collection does not count as lag.
const lagGrace = 100 * time.Millisecond

// sampleLag sets progress_lag_revisions every defaultHealthCheck,
// independently of the health check (which waits up to the lag bound): etcd's
// current revision, read linearizably, minus the revocation watch's
// progress lagGrace later.
func (b *Boundary) sampleLag(ctx context.Context, raw storage.Interface) {
	t := time.NewTicker(defaultHealthCheck)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !b.Watches.Synced() {
			continue
		}
		current, err := raw.GetCurrentResourceVersion(ctx)
		if err != nil {
			continue
		}
		_ = b.Watches.WaitProgress(ctx, current, lagGrace)
		progressLag.Set(float64(current - min(b.Watches.Progress(), current)))
	}
}
