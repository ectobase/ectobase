// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// Store is a runtime store with the resource boundary for hypervisor
// requests, and for a provider's reads and writes by name (provider.go). It
// embeds the concrete store, so the installer still finds every interface it
// supports; everyone else passes straight through.
type Store struct {
	*genericregistry.Store
	shortNames []string
	kind       Kind
	resource   string // the resource the kit installed it as (machineinstances, ...)
	b          *Boundary
}

// ShortNames keeps the wrapped store's short names.
func (s *Store) ShortNames() []string { return s.shortNames }

// visible decides on obj for host, whose current incarnation is uid (cell
// allocation and fencing design §4.20); lookup is the owner read (memoized
// by List).
func (s *Store) visible(ctx context.Context, host string, uid types.UID, obj runtime.Object, lookup OwnerLookup) (bool, error) {
	// The cacher sends an event to many watchers wrapped (a cachingObject):
	// decide on the object inside.
	if c, ok := obj.(runtime.CacheableObject); ok {
		obj = c.GetObject()
	}
	switch s.kind {
	case KindHost:
		return obj.(*runtimeapi.Host).Name == host, nil
	case KindMachineInstance:
		i := obj.(*runtimeapi.MachineInstance)
		cur, err := lookup(ctx, i.Namespace, i.Name)
		if err != nil || cur == nil {
			return false, err
		}
		// Both the object returned (from a continue token's snapshot, it may
		// be an earlier version) and the stored one are bound to host.
		return cur.UID == i.UID && InstanceVisible(cur, host, uid) && InstanceVisible(i, host, uid), nil
	default:
		m, err := meta.Accessor(obj)
		if err != nil {
			return false, err
		}
		return GrantVisible(ctx, m, host, uid, lookup)
	}
}

// requireSelector: a hypervisor's list or watch must select exactly its own
// objects; anything weaker is refused, not filtered (spec §4.5).
func (s *Store) requireSelector(host string, o *metainternalversion.ListOptions) error {
	if s.kind == KindHost {
		if o.FieldSelector != nil {
			if v, ok := o.FieldSelector.RequiresExactMatch("metadata.name"); ok && v == host {
				return nil
			}
		}
		return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host lists and watches only with fieldSelector metadata.name=%s", host))
	}
	if o.LabelSelector != nil {
		if v, ok := o.LabelSelector.RequiresExactMatch(runtimev1alpha1.LabelHost); ok && v == host {
			return nil
		}
	}
	return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host lists and watches only with labelSelector %s=%s", runtimev1alpha1.LabelHost, host))
}

func (s *Store) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		if p, ok := providerFrom(ctx); ok {
			return s.providerGet(ctx, p, name, opts)
		}
		return s.Store.Get(ctx, name, opts)
	}
	// Proven current for the request (§4.20, T4): the barrier, then the
	// Host table at that progress. The object's own revision is not enough:
	// the Host may have been replaced after the object last changed.
	uid, err := s.current(ctx, host)
	if err != nil {
		return nil, err
	}
	if err := revokedFenced(ctx, s.b); err != nil {
		return nil, err
	}
	fresh := *opts
	fresh.ResourceVersion = ""
	obj, err := s.Store.Get(ctx, name, &fresh)
	if err != nil {
		return nil, err
	}
	switch vis, err := s.visible(ctx, host, uid, obj, s.b.owner); {
	case err != nil:
		return nil, checkFailed(host, fmt.Errorf("checking %s's binding: %w", name, err))
	case !vis:
		return nil, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	return obj, nil
}

// checkFailed is the answer to a hypervisor request whose boundary check
// failed: a 500 that says nothing of the cause (an etcd error, a name),
// which goes to the server's log.
func checkFailed(host string, err error) error {
	utilruntime.HandleError(fmt.Errorf("host %s: %w", host, err))
	return apierrors.NewInternalError(errors.New("the cell could not check the binding: retry later"))
}

// List: a hypervisor's list must select exactly its own objects (403
// otherwise), the replica's revocation watch must be healthy (a retryable
// 503 otherwise: an unhealthy replica sends its hosts elsewhere), and it
// takes one of the host's relist slots (429 when none is free). Every item
// passes the boundary against its current stored owner.
func (s *Store) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.List(ctx, opts)
	}
	if err := s.requireSelector(host, opts); err != nil {
		return nil, err
	}
	if err := s.b.Fence.Healthy(); err != nil {
		return nil, lagging(host, err)
	}
	if err := s.b.Fence.AcquireRelist(host); err != nil {
		return nil, busy(err)
	}
	defer s.b.Fence.ReleaseRelist(host)
	barrier, err := s.barrier(ctx, host)
	if err != nil {
		return nil, err
	}
	fresh := *opts
	if fresh.Continue == "" {
		fresh.ResourceVersion, fresh.ResourceVersionMatch = "", ""
	}
	list, err := s.Store.List(ctx, &fresh)
	if err != nil {
		return nil, err
	}
	// The table at progress at least the list's revision and the barrier's
	// (§4.20, T4): fresh for the snapshot returned and for the decision.
	if at := listRevision(list); at > barrier {
		if err := s.wait(ctx, host, at); err != nil {
			return nil, err
		}
	}
	if err := revokedFenced(ctx, s.b); err != nil {
		return nil, err
	}
	uid := s.b.HostUID(host)
	items, err := meta.ExtractList(list)
	if err != nil {
		return nil, err
	}
	memo := map[string]*runtimeapi.MachineInstance{}
	lookup := func(ctx context.Context, ns, name string) (*runtimeapi.MachineInstance, error) {
		k := ns + "/" + name
		if i, ok := memo[k]; ok {
			return i, nil
		}
		i, err := s.b.owner(ctx, ns, name)
		if err == nil {
			memo[k] = i
		}
		return i, err
	}
	kept := items[:0]
	for _, it := range items {
		vis, err := s.visible(ctx, host, uid, it, lookup)
		if err != nil {
			return nil, checkFailed(host, fmt.Errorf("checking a binding: %w", err))
		}
		if vis {
			kept = append(kept, it)
		}
	}
	return list, meta.SetList(list, kept)
}

// resumeTimeout bounds how long a resume waits for the revocation watch to
// reach etcd's current revision; a replica that cannot catch up answers a
// retryable 503.
const resumeTimeout = 5 * time.Second

// retryAfter is the Retry-After of the retryable refusals, in seconds.
const retryAfter = 1

// lagging is the retryable refusal of a replica whose revocation watch is
// behind etcd or unhealthy: 503 with Retry-After, never 410, which would
// make the client relist. The cause goes to the server's log, not to the
// client.
func lagging(host string, cause error) error {
	fenceMetrics.Refused(fence.RefusedLagging)
	utilruntime.HandleError(fmt.Errorf("refusing host %s retryably: %w", host, cause))
	err := apierrors.NewServiceUnavailable("the cell is catching up: retry later")
	err.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: retryAfter}
	return err
}

// busy is the retryable refusal of a replica at one of its bounds (a
// refusal): 429 with Retry-After.
func busy(err error) error {
	r, ok := err.(*fence.Refusal)
	if !ok {
		r = fence.ErrQueueFull
	}
	fenceMetrics.Refused(r.Reason)
	return apierrors.NewTooManyRequests(r.Msg, retryAfter)
}

// Watch: a hypervisor's watch must select exactly its own objects (403
// otherwise), the replica's revocation watch must be healthy (spec §4.5,
// §10a.2), and the host may have at most MaxWatchesPerHost watches of the
// resource open, while the replica has fewer than MaxWaiters requests
// waiting for its revocation watch (429 otherwise). Answers:
//   - a resume from resourceVersion r (not a watch-list, not "" or "0"):
//     the replica reads etcd's current revision linearizably (a quorum
//     read, never a progress notification, which reflects only the member
//     it is connected to) and waits until its revocation watch has reached
//     it; then a revocation of the host after r is 410 Gone, and so is an r
//     below the replica's floor (history it does not have: a restart,
//     compaction), and so is an r after etcd's current revision (no
//     client saw it; a revocation between the two would not end a watch
//     from r); otherwise the watch resumes. A replica that cannot
//     catch up in time answers a retryable 503, too many waiting requests
//     a retryable 429;
//   - a watch-list and a watch from "" or "0" start from current state:
//     every initial event goes through the boundary, against the current
//     stored owners. Each is a relist: it takes one of the host's relist
//     slots (429 when none is free) until its initial events end (a
//     watch-list's end bookmark; for "" and "0", which mark no end, the
//     first bookmark or event past its start, or legacyRelistHold).
func (s *Store) Watch(ctx context.Context, opts *metainternalversion.ListOptions) (watch.Interface, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.Watch(ctx, opts)
	}
	if err := s.requireSelector(host, opts); err != nil {
		return nil, err
	}
	if err := s.b.Fence.Healthy(); err != nil {
		return nil, lagging(host, err)
	}
	if err := s.b.Fence.AcquireWatch(host, s.resource); err != nil {
		return nil, busy(err)
	}
	o := fence.WatchOpts{Release: func() { s.b.Fence.ReleaseWatch(host, s.resource) }, Current: s.Storage.Storage.GetCurrentResourceVersion}
	w, err := s.watch(ctx, host, opts, &o)
	if err != nil {
		if o.Relist != nil {
			o.Relist()
		}
		o.Release()
		return nil, err
	}
	return w, nil
}

// watch is Watch once the watch's slot is taken; the caller gives back
// what o holds if it fails.
func (s *Store) watch(ctx context.Context, host string, opts *metainternalversion.ListOptions, o *fence.WatchOpts) (watch.Interface, error) {
	current, err := s.Storage.Storage.GetCurrentResourceVersion(ctx)
	if err != nil {
		return nil, lagging(host, fmt.Errorf("reading etcd's current revision: %w", err))
	}
	start := current
	initial := opts.SendInitialEvents != nil && *opts.SendInitialEvents
	rv := opts.ResourceVersion
	if rv != "" && rv != "0" && !initial {
		r, err := storage.APIObjectVersioner{}.ParseResourceVersion(rv)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("resourceVersion %q: %v", rv, err))
		}
		switch err := s.b.Fence.WaitProgressBounded(ctx, current, resumeTimeout); {
		case errors.Is(err, fence.ErrQueueFull):
			return nil, busy(err)
		case err != nil:
			return nil, lagging(host, fmt.Errorf("the revocation watch did not reach revision %d in time: %w", current, err))
		}
		switch s.b.Fence.DecideResume(host, r, current) {
		case fence.Future:
			fenceMetrics.Refused(fence.RefusedFuture)
			return nil, apierrors.NewResourceExpired("this resourceVersion is after etcd's current revision: list afresh")
		case fence.Revoked:
			fenceMetrics.Refused(fence.RefusedRevoked)
			return nil, apierrors.NewResourceExpired("the host lost authority since this resourceVersion: list afresh")
		case fence.BelowFloor:
			fenceMetrics.Refused(fence.RefusedFloor)
			return nil, apierrors.NewResourceExpired("this replica's revocation history starts after this resourceVersion: list afresh")
		}
		start = r
	} else {
		// Established from current state, it too waits for the table to
		// reach etcd's current revision before it reads the incarnation
		// (§4.20, T4).
		switch err := s.b.Fence.WaitProgressBounded(ctx, current, resumeTimeout); {
		case errors.Is(err, fence.ErrQueueFull):
			return nil, busy(err)
		case err != nil:
			return nil, lagging(host, fmt.Errorf("the revocation watch did not reach revision %d in time: %w", current, err))
		}
		// A relist: a watch-list, or a watch from "" or "0" (which the
		// server defaults to a watch-list). Only a watch-list that allows
		// bookmarks gets the bookmark that ends its initial events; any
		// other gives its slot back by legacyRelistHold at the latest.
		if err := s.b.Fence.AcquireRelist(host); err != nil {
			return nil, busy(err)
		}
		o.Relist = func() { s.b.Fence.ReleaseRelist(host) }
		o.Legacy = !initial || !opts.AllowWatchBookmarks
	}
	// The incarnation the watch serves, from the table caught up to etcd's
	// current revision: a Host revocation (its deletion, recreation or a
	// retired credential) ends the watch, so it never changes under it.
	if err := revokedFenced(ctx, s.b); err != nil {
		return nil, err
	}
	uid := s.b.HostUID(host)
	in, err := s.Store.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	return fence.NewWatch(ctx, host, start, in, s.b.Fence,
		func(ctx context.Context, t watch.EventType, obj runtime.Object) (fence.Verdict, error) {
			return s.judge(ctx, host, uid, t, obj, s.b.ownerAfter(fence.ResourceVersion(obj)))
		}, *o), nil
}

// judge decides on a watch event's object for host (spec §4.5, §10a.2):
//   - a DELETED event by its payload alone: a grant copy carrying host's
//     label, an instance bound to host, host's own Host. Never by a current
//     lookup: by the binding invariant (plan B, Deviations, Phase 4) host
//     was entitled to any payload with its label, which is set only while
//     the owner is bound to host and removed before any unbind;
//   - an ADDED or MODIFIED event by the predicate on the current stored
//     owner: Skip when that owner (or, for an instance, the instance) is
//     gone, so a client resuming from before it does not replay into the
//     same end again; its deletion follows and is forwarded.
func (s *Store) judge(ctx context.Context, host string, uid types.UID, t watch.EventType, obj runtime.Object, lookup OwnerLookup) (fence.Verdict, error) {
	if c, ok := obj.(runtime.CacheableObject); ok {
		obj = c.GetObject()
	}
	verdict := func(ok bool) fence.Verdict {
		if ok {
			return fence.Show
		}
		return fence.Withhold
	}
	if t == watch.Deleted {
		switch s.kind {
		case KindHost:
			return verdict(obj.(*runtimeapi.Host).Name == host), nil
		case KindMachineInstance:
			return verdict(InstanceVisible(obj.(*runtimeapi.MachineInstance), host, uid)), nil
		default:
			m, err := meta.Accessor(obj)
			if err != nil {
				return fence.Withhold, err
			}
			return verdict(m.GetLabels()[runtimev1alpha1.LabelHost] == host && m.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] == string(uid)), nil
		}
	}
	switch s.kind {
	case KindHost:
		return verdict(obj.(*runtimeapi.Host).Name == host), nil
	case KindMachineInstance:
		i := obj.(*runtimeapi.MachineInstance)
		cur, err := lookup(ctx, i.Namespace, i.Name)
		switch {
		case err != nil:
			return fence.Withhold, err
		case cur == nil || cur.UID != i.UID:
			return fence.Skip, nil
		}
		return verdict(InstanceVisible(cur, host, uid) && InstanceVisible(i, host, uid)), nil
	default:
		m, err := meta.Accessor(obj)
		if err != nil {
			return fence.Withhold, err
		}
		lookup = once(lookup)
		gone, err := ownerGone(ctx, m, lookup)
		switch {
		case err != nil:
			return fence.Withhold, err
		case gone && m.GetLabels()[runtimev1alpha1.LabelHost] == host:
			return fence.Skip, nil
		}
		ok, err := GrantVisible(ctx, m, host, uid, lookup)
		return verdict(ok), err
	}
}

// ownerGone reports whether grant's controller owner instance is gone: no
// instance of its UID is stored.
func ownerGone(ctx context.Context, grant metav1.Object, lookup OwnerLookup) (bool, error) {
	owner := metav1.GetControllerOfNoCopy(grant)
	if owner == nil {
		return false, nil
	}
	inst, err := lookup(ctx, grant.GetNamespace(), owner.Name)
	if err != nil {
		return false, err
	}
	return inst == nil || inst.UID != owner.UID, nil
}

func (s *Store) Update(ctx context.Context, name string, objInfo rest.UpdatedObjectInfo, createValidation rest.ValidateObjectFunc,
	updateValidation rest.ValidateObjectUpdateFunc, forceAllowCreate bool, opts *metav1.UpdateOptions) (runtime.Object, bool, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		if p, ok := providerFrom(ctx); ok {
			return s.providerUpdate(ctx, p, name, objInfo, updateValidation, forceAllowCreate, opts)
		}
		return s.Store.Update(ctx, name, objInfo, createValidation, updateValidation, forceAllowCreate, opts)
	}
	// A write keeps the authoritative quorum read of the Host (§4.20, T4).
	uid, err := s.b.quorumUID(ctx, host)
	if err != nil {
		return nil, false, checkFailed(host, fmt.Errorf("reading host %s: %w", host, err))
	}
	// NotFound, as for an existing object out of scope: a create by apply must
	// not tell the host whether the name exists.
	absent := apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	guardCreate := func(ctx context.Context, obj runtime.Object) error {
		if s.kind != KindHost || obj.(*runtimeapi.Host).Name != host {
			return absent
		}
		return createValidation(ctx, obj)
	}
	guardUpdate := func(ctx context.Context, obj, old runtime.Object) error {
		// old passed guardedInfo; the new object must stay in scope. An
		// instance is judged on its own new binding: visible's lookup
		// would read the stored (old) one.
		if i, ok := obj.(*runtimeapi.MachineInstance); ok {
			if !InstanceVisible(i, host, uid) {
				return apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("the change leaves host %s's scope", host))
			}
		} else if vis, err := s.visible(ctx, host, uid, obj, s.b.owner); err != nil || !vis {
			return apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("the change leaves host %s's scope", host))
		}
		return updateValidation(ctx, obj, old)
	}
	info := &guardedInfo{UpdatedObjectInfo: objInfo, key: name, check: func(ctx context.Context, old runtime.Object) error {
		// old is the stored object inside GuaranteedUpdate: current, not cached.
		switch vis, err := s.visible(ctx, host, uid, old, s.b.owner); {
		case err != nil:
			return checkFailed(host, fmt.Errorf("checking %s's binding: %w", name, err))
		case !vis:
			return absent
		}
		return nil
	}}
	if s.kind != KindHost || name != host { // a host creates its own Host alone
		info.absent = absent
	}
	return s.Store.Update(ctx, name, info, guardCreate, guardUpdate, forceAllowCreate, opts)
}

// guardedInfo checks the stored object before anything of the request is
// applied to it. The store applies a patch, checks the request's
// preconditions and compares resourceVersions before it runs the update
// validation, and each of those answers by the content of the stored object
// (a JSON patch "test" operation, a Conflict, a UID in a precondition
// error). So the scope check runs first, in UpdatedObject, and the
// preconditions are hidden from the store and checked after it.
//
// The store also validates an object that an apply would create before it
// runs the create validation, so an invalid one would tell that the name is
// free. Where nothing is stored, absent answers before that too.
type guardedInfo struct {
	rest.UpdatedObjectInfo
	key   string
	check func(ctx context.Context, old runtime.Object) error
	// absent is the answer where nothing is stored; nil lets the create go on.
	absent error
}

// Preconditions hides the request's preconditions from the store, which
// would check them before UpdatedObject.
func (g *guardedInfo) Preconditions() *metav1.Preconditions { return nil }

func (g *guardedInfo) UpdatedObject(ctx context.Context, old runtime.Object) (runtime.Object, error) {
	if fence.ResourceVersion(old) == 0 { // a create by apply
		if g.absent != nil {
			return nil, g.absent
		}
		return g.UpdatedObjectInfo.UpdatedObject(ctx, old)
	}
	if err := g.check(ctx, old); err != nil {
		return nil, err
	}
	if p := g.UpdatedObjectInfo.Preconditions(); p != nil {
		if err := (&storage.Preconditions{UID: p.UID, ResourceVersion: p.ResourceVersion}).Check(g.key, old); err != nil {
			return nil, err
		}
	}
	return g.UpdatedObjectInfo.UpdatedObject(ctx, old)
}

func (s *Store) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc, opts *metav1.CreateOptions) (runtime.Object, error) {
	if host, ok := HostFrom(ctx); ok {
		if s.kind != KindHost || obj.(*runtimeapi.Host).Name != host {
			return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host creates only Host %s", host))
		}
	}
	return s.Store.Create(ctx, obj, createValidation, opts)
}

func (s *Store) Delete(ctx context.Context, name string, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions) (runtime.Object, bool, error) {
	if _, ok := HostFrom(ctx); ok {
		return nil, false, apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("hosts delete nothing"))
	}
	return s.Store.Delete(ctx, name, v, opts)
}

func (s *Store) DeleteCollection(ctx context.Context, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions, lo *metainternalversion.ListOptions) (runtime.Object, error) {
	if _, ok := HostFrom(ctx); ok {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("hosts delete nothing"))
	}
	return s.Store.DeleteCollection(ctx, v, opts, lo)
}

// GetCorruptObjDeleter keeps the unsafe deletion of a corrupt object (which
// bypasses Delete) away from hypervisors.
func (s *Store) GetCorruptObjDeleter() rest.GracefulDeleter {
	d := s.Store.GetCorruptObjDeleter()
	if d == nil {
		return nil
	}
	return hypervisorsDeleteNothing{GracefulDeleter: d, resource: s.DefaultQualifiedResource}
}

type hypervisorsDeleteNothing struct {
	rest.GracefulDeleter
	resource schema.GroupResource
}

func (h hypervisorsDeleteNothing) Delete(ctx context.Context, name string, v rest.ValidateObjectFunc, o *metav1.DeleteOptions) (runtime.Object, bool, error) {
	if _, ok := HostFrom(ctx); ok {
		return nil, false, apierrors.NewForbidden(h.resource, name, errors.New("hosts delete nothing"))
	}
	return h.GracefulDeleter.Delete(ctx, name, v, o)
}

// once memoizes lookup's first answer.
func once(lookup OwnerLookup) OwnerLookup {
	var (
		done bool
		inst *runtimeapi.MachineInstance
		err  error
	)
	return func(ctx context.Context, ns, name string) (*runtimeapi.MachineInstance, error) {
		if !done {
			inst, err = lookup(ctx, ns, name)
			done = true
		}
		return inst, err
	}
}
