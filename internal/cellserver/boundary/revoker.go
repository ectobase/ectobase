// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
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

// restartDelay spaces the revocation watch's restarts after an error.
const restartDelay = time.Second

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
		rev := &instanceRevocations{reg: b.Watches}
		for ctx.Err() == nil {
			if err := b.watchInstances(ctx, raw, prefix, rev); err != nil && ctx.Err() == nil {
				utilruntime.HandleError(fmt.Errorf("the boundary's revocation watch (restarting): %w", err))
			}
			select {
			case <-time.After(restartDelay):
			case <-ctx.Done():
			}
		}
	}()
	return nil
}

// serveProgressRequests asks etcd for a progress notification on the
// revocation watch's stream for every kick.
func (b *Boundary) serveProgressRequests(ctx context.Context, raw storage.Interface) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.Watches.Kicks():
			if err := raw.RequestWatchProgress(ctx); err != nil && ctx.Err() == nil {
				utilruntime.HandleError(fmt.Errorf("requesting the revocation watch's progress: %w", err))
			}
		}
	}
}

// watchInstances lists every instance, applies the list (the floor: what
// happened before it is unknown), and applies the watch from there until it
// fails.
func (b *Boundary) watchInstances(ctx context.Context, raw storage.Interface, prefix string, rev *instanceRevocations) error {
	list := &runtimeapi.MachineInstanceList{}
	if err := raw.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list); err != nil {
		return fmt.Errorf("listing instances: %w", err)
	}
	rv, err := storage.APIObjectVersioner{}.ParseResourceVersion(list.ResourceVersion)
	if err != nil || rv == 0 {
		return errors.New("listing instances: no resourceVersion")
	}
	rev.reset(list.Items, rv)
	b.Watches.SetSynced()
	w, err := raw.Watch(ctx, prefix, storage.ListOptions{
		ResourceVersion: list.ResourceVersion, Recursive: true, Predicate: storage.Everything, ProgressNotify: true,
	})
	if err != nil {
		return fmt.Errorf("watching instances: %w", err)
	}
	defer w.Stop()
	for ev := range delayed(ctx, w.ResultChan(), b.hooks.RevocationDelay) {
		if err := rev.apply(ev); err != nil {
			return err
		}
	}
	return errors.New("the instance watch ended")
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
