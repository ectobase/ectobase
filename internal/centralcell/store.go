// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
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
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// kind is a resource the boundary covers.
type kind int

const (
	kindCell kind = iota
	kindPool
	kindClass
	kindInstance
	kindNetwork
	kindVolume
	// kindReport: a HostProviderStatus central made for the cell's hosts,
	// labelled with its pool; read only (design §4.26).
	kindReport
)

// kinds are the covered resources, by group. Any other resource of these
// groups passes through: the authorizer denies a cell principal every
// resource not listed here.
var kinds = map[string]map[string]kind{
	computev1alpha1.SchemeGroupVersion.Group: {"computecells": kindCell, "machinepools": kindPool, "machineclasses": kindClass},
	runtimev1alpha1.SchemeGroupVersion.Group: {"machineinstances": kindInstance, "networkattachments": kindNetwork, "volumeattachments": kindVolume,
		"hostproviderstatuses": kindReport},
}

// judged reports whether k's objects are judged by their assignment (Judge).
func (k kind) judged() bool { return k == kindInstance || k == kindNetwork || k == kindVolume }

// subsystem is the central boundary's metrics subsystem.
const subsystem = "ectobase_central_cell_boundary"

// fenceMetrics are the central fence's metrics.
var fenceMetrics = fence.NewMetrics(subsystem)

// disagreements counts objects denied because their pool label and
// poolRef (or a grant's instance) disagree: data to reconcile (§3.4).
var disagreements = metrics.NewCounterVec(&metrics.CounterOpts{
	Subsystem: subsystem, Name: "assignment_disagreements_total", StabilityLevel: metrics.ALPHA,
	Help: "Objects denied to a cell principal because their pool label and spec.poolRef disagree, or a grant's instance (by UID) is on another pool; by resource.",
}, []string{"resource"})

func init() { legacyregistry.MustRegister(disagreements) }

// barrierTimeout bounds the barrier's wait for the fence; a replica that
// cannot catch up answers a retryable 503.
const barrierTimeout = 5 * time.Second

// retryAfter is the Retry-After of the retryable refusals, in seconds.
const retryAfter = 1

// Boundary is central's storage boundary for cell principals: its storage
// decorator, the fence's table, the classification, and the barrier.
type Boundary struct {
	table   *fence.Table
	index   *Index
	reads   *fence.Reads
	current func(ctx context.Context) (uint64, error) // etcd's current revision, read linearizably

	// The undecorated stores: instance reads for grants, and the stores
	// the follower lists and watches.
	instances, cells, pools *genericregistry.Store
}

// NewBoundary returns a boundary on t; SetIndex gives it its
// classification.
func NewBoundary(t *fence.Table) *Boundary {
	return &Boundary{table: t, reads: fence.NewReads(fenceMetrics)}
}

// SetIndex sets the classification the boundary decides on.
func (b *Boundary) SetIndex(x *Index) { b.index = x }

// SetLinearizable sets the barrier's read of etcd's current revision (a
// quorum read; the default reads it through the ComputeCell store).
func (b *Boundary) SetLinearizable(f func(context.Context) (uint64, error)) { b.current = f }

// Barrier reads etcd's current revision linearizably (a quorum read, never
// a progress notification, which reflects only the member it is connected
// to) and waits, bounded, until the fence has applied it: a decision after
// it is on state at least as new as the request. It returns that revision.
// An unhealthy or lagging replica answers a retryable 503, one with too
// many waiting requests a retryable 429.
func (b *Boundary) Barrier(ctx context.Context) (uint64, error) {
	if err := b.table.Healthy(); err != nil {
		return 0, lagging(err)
	}
	if b.current == nil {
		return 0, lagging(errors.New("the boundary cannot read etcd's current revision"))
	}
	cur, err := b.current(ctx)
	if err != nil {
		return 0, lagging(fmt.Errorf("reading etcd's current revision: %w", err))
	}
	switch err := b.table.WaitProgressBounded(ctx, cur, barrierTimeout); {
	case errors.Is(err, fence.ErrQueueFull):
		return 0, busy(err)
	case err != nil:
		return 0, lagging(fmt.Errorf("the fence did not reach revision %d in time: %w", cur, err))
	}
	return cur, nil
}

// Decorate is the kit's StorageDecorator: it wraps every path (main and
// subresources) of the covered resources.
func (b *Boundary) Decorate(group, path string, s rest.Storage) (rest.Storage, error) {
	resource, sub, _ := strings.Cut(path, "/")
	k, ok := kinds[group][resource]
	if !ok {
		return s, nil
	}
	store := kitrest.Unwrap(s)
	if sub == "" {
		switch k {
		case kindInstance:
			b.instances = store
		case kindCell:
			b.cells = store
			if b.current == nil {
				b.current = store.Storage.Storage.GetCurrentResourceVersion
			}
		case kindPool:
			b.pools = store
		}
	}
	var short []string
	if p, ok := s.(rest.ShortNamesProvider); ok {
		short = p.ShortNames()
	}
	return &Store{Store: store, shortNames: short, kind: k, resource: resource, sub: sub, b: b}, nil
}

// instanceNow reads an instance as stored now, from etcd (a Get without a
// resourceVersion bypasses the watch cache): the lookup of a request's
// decision. atLeast holds: the read is linearizable.
func (b *Boundary) instanceNow(ctx context.Context, namespace, name string, _ uint64) (*runtimeapi.MachineInstance, error) {
	if b.instances == nil {
		return nil, errors.New("the instance storage is not installed")
	}
	obj, err := b.instances.Get(genericapirequest.WithNamespace(ctx, namespace), name, &metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return obj.(*runtimeapi.MachineInstance), nil
}

// instanceAfter is the lookup of a watch event: instanceNow, coalesced with
// the reads of other events (fence.Reads: shared only by events at or
// before the progress at the read's start).
func (b *Boundary) instanceAfter(ctx context.Context, namespace, name string, atLeast uint64) (*runtimeapi.MachineInstance, error) {
	obj, err := b.reads.Get(ctx, namespace, name, atLeast, b.table.Progress, func(ctx context.Context, namespace, name string) (runtime.Object, error) {
		i, err := b.instanceNow(ctx, namespace, name, atLeast)
		if i == nil {
			return nil, err
		}
		return i, err
	})
	if obj == nil {
		return nil, err
	}
	return obj.(*runtimeapi.MachineInstance), err
}

// WithConnectionClose wraps the API handler (inside authentication): while
// the replica is degraded (fence.Table.Degraded), every cell principal's
// response carries "Connection: close", so its client reconnects, through
// the Service, to a healthy replica instead of retrying on this one.
func (b *Boundary) WithConnectionClose(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.table.Degraded() {
			if _, _, ok := principalFrom(r.Context()); ok {
				w.Header().Set("Connection", "close")
			}
		}
		h.ServeHTTP(w, r)
	})
}

// lagging is the retryable refusal of a replica whose fence is behind etcd
// or unhealthy: 503 with Retry-After, never 410 (which makes a client
// relist) nor 403. The cause goes to the server's log.
func lagging(cause error) error {
	fenceMetrics.Refused(fence.RefusedLagging)
	utilruntime.HandleError(fmt.Errorf("refusing a cell principal retryably: %w", cause))
	err := apierrors.NewServiceUnavailable("central is catching up on the cells' authorization state: retry later")
	err.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: retryAfter}
	return err
}

// Unavailable is the retryable refusal (503 with Retry-After) of a cell
// principal whose classification cannot be decided yet (ErrNotSynced):
// the admission plugin answers as the boundary does, never 403.
func Unavailable(cause error) error { return lagging(cause) }

// busy is the retryable refusal of a replica at one of its bounds: 429.
func busy(err error) error {
	r, ok := err.(*fence.Refusal)
	if !ok {
		r = fence.ErrQueueFull
	}
	fenceMetrics.Refused(r.Reason)
	return apierrors.NewTooManyRequests(r.Msg, retryAfter)
}

// unchangedSince refuses, retryably, a get, a list or a write decided at
// the barrier's revision rv but served or committed later, when the fence
// has applied a revocation of cell since rv: its retry is decided afresh
// (403 for a cell that lost its scope, served for one that kept it). A
// revocation the fence has not applied yet is not seen: the window left
// is the fence's lag at that moment.
func (s *Store) unchangedSince(cell string, rv uint64) error {
	if !s.b.table.RevokedSince(cell, rv) {
		return nil
	}
	fenceMetrics.Refused(fence.RefusedRevoked)
	err := apierrors.NewServiceUnavailable("the cell's authorization changed during the request: retry")
	err.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: retryAfter}
	return err
}

// listedUnchanged: a list is at its own resourceVersion, after the
// barrier's revision at: it is served only once the fence has applied that
// resourceVersion and knows no revocation of cell since at. So a list is
// linearized at its read, as if decided there.
func (s *Store) listedUnchanged(ctx context.Context, cell string, at uint64, list runtime.Object) error {
	if l, err := meta.ListAccessor(list); err == nil {
		if rv, err := (storage.APIObjectVersioner{}).ParseResourceVersion(l.GetResourceVersion()); err == nil {
			switch err := s.b.table.WaitProgressBounded(ctx, rv, barrierTimeout); {
			case errors.Is(err, fence.ErrQueueFull):
				return busy(err)
			case err != nil:
				return lagging(fmt.Errorf("the fence did not reach the list's revision %d in time: %w", rv, err))
			}
		}
	}
	return s.unchangedSince(cell, at)
}

// checkFailed is the answer to a request whose decision failed (an
// instance read): a 500 that says nothing of the cause, which is logged.
func checkFailed(cell string, err error) error {
	utilruntime.HandleError(fmt.Errorf("cell %s: %w", cell, err))
	return apierrors.NewInternalError(errors.New("central could not check the assignment: retry later"))
}

// Store is a store of a covered resource with the boundary for cell
// principals. It embeds the concrete store, so the installer still finds
// every interface it supports; everyone but a cell principal passes
// straight through.
type Store struct {
	*genericregistry.Store
	shortNames []string
	kind       kind
	resource   string // the resource the kit installed it as
	sub        string // its subresource, "" for the main resource
	b          *Boundary
}

// ShortNames keeps the wrapped store's short names.
func (s *Store) ShortNames() []string { return s.shortNames }

// scope classifies the request's principal after the barrier (fenced
// state at least as new as the request) and applies the rules that depend
// on the classification alone. It returns the scope and the barrier's
// revision.
func (s *Store) scope(ctx context.Context, cell string, uid types.UID) (Scope, uint64, error) {
	scope, rv, err := s.b.index.ClassifyAt(ctx, cell, uid)
	switch {
	case errors.Is(err, ErrNotSynced):
		return Scope{}, 0, lagging(err)
	case err != nil:
		if _, ok := err.(apierrors.APIStatus); ok {
			return Scope{}, 0, err
		}
		return Scope{}, 0, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s: %w", cell, err))
	case s.kind != kindCell && !scope.Registered:
		return Scope{}, 0, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s is not registered", cell))
	}
	return scope, rv, nil
}

// ownName is the one object of kindCell (the cell) and kindPool (its pool)
// a principal reaches, by name; "" for the other kinds.
func (s *Store) ownName(scope Scope) string {
	switch s.kind {
	case kindCell:
		return scope.Cell
	case kindPool:
		return scope.Pool
	}
	return ""
}

// own reports whether obj, of kindCell or kindPool, is the principal's own
// cell or pool: by name and by the UID the classification knows. A cell or
// pool recreated since is not.
func (s *Store) own(scope Scope, obj runtime.Object) bool {
	m, err := meta.Accessor(obj)
	if err != nil {
		return false
	}
	switch s.kind {
	case kindCell:
		return m.GetName() == scope.Cell && m.GetUID() == scope.CellUID
	case kindPool:
		return m.GetName() == scope.Pool && m.GetUID() == scope.PoolUID
	case kindReport:
		// Central labels a report with the pool of the cell whose host it
		// is; the label is central's (no cell writes a report).
		return m.GetLabels()[runtimev1alpha1.LabelPool] == scope.Pool
	}
	return true
}

// judge decides on obj for scope: own cell or pool, any class, and an
// instance or grant by Judge.
func (s *Store) judge(ctx context.Context, scope Scope, obj runtime.Object, lookup InstanceLookup) (Verdict, error) {
	if c, ok := obj.(runtime.CacheableObject); ok {
		obj = c.GetObject()
	}
	if !s.kind.judged() {
		if s.own(scope, obj) {
			return InScope, nil
		}
		return OutOfScope, nil
	}
	return Judge(ctx, scope, obj, fence.ResourceVersion(obj), lookup)
}

// disagreement counts and answers a Disagrees verdict.
func (s *Store) disagreement(name string) error {
	disagreements.WithLabelValues(s.resource).Inc()
	return apierrors.NewForbidden(s.DefaultQualifiedResource, name,
		errors.New("the object's pool label and spec.poolRef (or its instance's) disagree: central must reconcile it"))
}

// readable reports whether the principal may read this subresource: the
// main resource, and status except of a VolumeAttachment or a
// MachineClass, which have no status path in the scope table. This
// withholds nothing: the main resource carries the status, and a
// VolumeAttachment's status.context (the ERI VolumeConnection, which may
// carry credentials) is what the cell's broker reads and copies to its
// pool, by design. Isolation keeps it to the cell of its pool.
func (s *Store) readable() bool {
	return s.sub == "" || (s.sub == "status" && s.kind != kindVolume && s.kind != kindClass && s.kind != kindReport)
}

func (s *Store) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	cell, uid, ok := principalFrom(ctx)
	if !ok {
		return s.Store.Get(ctx, name, opts)
	}
	scope, at, err := s.scope(ctx, cell, uid)
	if err != nil {
		return nil, err
	}
	if !s.readable() {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("cell %s may not read %s/%s", cell, s.resource, s.sub))
	}
	if own := s.ownName(scope); own != "" && name != own {
		return nil, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	fresh := *opts
	fresh.ResourceVersion = "" // from etcd, never the watch cache
	obj, err := s.Store.Get(ctx, name, &fresh)
	if err != nil {
		return nil, err
	}
	switch v, err := s.judge(ctx, scope, obj, s.b.instanceNow); {
	case err != nil:
		return nil, checkFailed(cell, fmt.Errorf("checking %s %s: %w", s.resource, name, err))
	case v == OutOfScope:
		return nil, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	case v == Disagrees:
		return nil, s.disagreement(name)
	}
	if err := s.unchangedSince(cell, at); err != nil {
		return nil, err
	}
	return obj, nil
}

// requireSelector: a principal's list or watch selects exactly its own
// objects (refused, not filtered, otherwise): its cell or pool by
// metadata.name, the runtime objects by its pool's label. Classes are
// listed whole.
func (s *Store) requireSelector(cell string, scope Scope, o *metainternalversion.ListOptions) error {
	switch s.kind {
	case kindClass:
		return nil
	case kindCell, kindPool:
		own := s.ownName(scope)
		if o != nil && o.FieldSelector != nil {
			if v, ok := o.FieldSelector.RequiresExactMatch("metadata.name"); ok && v == own {
				return nil
			}
		}
		return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s lists and watches only with fieldSelector metadata.name=%s", cell, own))
	}
	if o != nil && o.LabelSelector != nil {
		if v, ok := o.LabelSelector.RequiresExactMatch(runtimev1alpha1.LabelPool); ok && v == scope.Pool {
			return nil
		}
	}
	return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s lists and watches only with labelSelector %s=%s", cell, runtimev1alpha1.LabelPool, scope.Pool))
}

// List: classified after the barrier, selecting exactly the principal's
// objects, one of the cell's relist slots (429 when none is free); every
// item is judged as read from etcd: out of scope is left out, a
// disagreement refuses the whole list.
func (s *Store) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	cell, uid, ok := principalFrom(ctx)
	if !ok {
		return s.Store.List(ctx, opts)
	}
	scope, at, err := s.scope(ctx, cell, uid)
	if err != nil {
		return nil, err
	}
	if s.sub != "" {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s may not list %s/%s", cell, s.resource, s.sub))
	}
	if err := s.requireSelector(cell, scope, opts); err != nil {
		return nil, err
	}
	if err := s.b.table.AcquireRelist(cell); err != nil {
		return nil, busy(err)
	}
	defer s.b.table.ReleaseRelist(cell)
	fresh := *opts
	if fresh.Continue == "" {
		fresh.ResourceVersion, fresh.ResourceVersionMatch = "", ""
	}
	list, err := s.Store.List(ctx, &fresh)
	if err != nil {
		return nil, err
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return nil, err
	}
	memo := map[string]*runtimeapi.MachineInstance{}
	lookup := func(ctx context.Context, ns, name string, atLeast uint64) (*runtimeapi.MachineInstance, error) {
		k := ns + "/" + name
		if i, ok := memo[k]; ok {
			return i, nil
		}
		i, err := s.b.instanceNow(ctx, ns, name, atLeast)
		if err == nil {
			memo[k] = i
		}
		return i, err
	}
	kept := items[:0]
	for _, it := range items {
		switch v, err := s.judge(ctx, scope, it, lookup); {
		case err != nil:
			return nil, checkFailed(cell, fmt.Errorf("checking a %s: %w", s.resource, err))
		case v == Disagrees:
			// Named nowhere: the list's refusal tells no object's name.
			return nil, s.disagreement("")
		case v == InScope:
			kept = append(kept, it)
		}
	}
	if err := s.listedUnchanged(ctx, cell, at, list); err != nil {
		return nil, err
	}
	return list, meta.SetList(list, kept)
}

// Watch: classified after the barrier (state at least as new as the
// request; the barrier's revision is the watch's start), selecting exactly
// the principal's objects, within the cell's per-resource watch slots and
// the replica's waiters (429 otherwise). Answers:
//   - a resume from resourceVersion r (not a watch-list, not "" or "0"):
//     the barrier has applied etcd's current revision, so a revocation of
//     the cell after r is known: 410 Gone, and so is an r below the
//     fence's floor (a restart, a relist after compaction), and an r after
//     the barrier's revision (no client saw it; a revocation between the
//     two would be neither in the classification nor end a watch from r);
//     otherwise it resumes from r;
//   - a watch-list and a watch from "" or "0" start from current state,
//     at the barrier's revision, each a relist holding one of the cell's
//     relist slots until its initial events end.
//
// The fence delivers an event or bookmark at revision x only once it has
// applied x, and ends the watch on a revocation of the cell after its
// start.
func (s *Store) Watch(ctx context.Context, opts *metainternalversion.ListOptions) (watch.Interface, error) {
	cell, uid, ok := principalFrom(ctx)
	if !ok {
		return s.Store.Watch(ctx, opts)
	}
	scope, current, err := s.scope(ctx, cell, uid)
	if err != nil {
		return nil, err
	}
	if s.sub != "" {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s may not watch %s/%s", cell, s.resource, s.sub))
	}
	if err := s.requireSelector(cell, scope, opts); err != nil {
		return nil, err
	}
	if err := s.b.table.AcquireWatch(cell, s.resource); err != nil {
		return nil, busy(err)
	}
	o := fence.WatchOpts{Release: func() { s.b.table.ReleaseWatch(cell, s.resource) }, Current: s.b.current}
	w, err := s.watch(ctx, cell, scope, current, opts, &o)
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
func (s *Store) watch(ctx context.Context, cell string, scope Scope, current uint64, opts *metainternalversion.ListOptions, o *fence.WatchOpts) (watch.Interface, error) {
	start := current
	initial := opts.SendInitialEvents != nil && *opts.SendInitialEvents
	if rv := opts.ResourceVersion; rv != "" && rv != "0" && !initial {
		r, err := storage.APIObjectVersioner{}.ParseResourceVersion(rv)
		if err != nil {
			return nil, apierrors.NewBadRequest(fmt.Sprintf("resourceVersion %q: %v", rv, err))
		}
		switch s.b.table.DecideResume(cell, r, current) {
		case fence.Future:
			fenceMetrics.Refused(fence.RefusedFuture)
			return nil, apierrors.NewResourceExpired("this resourceVersion is after etcd's current revision: list afresh")
		case fence.Revoked:
			fenceMetrics.Refused(fence.RefusedRevoked)
			return nil, apierrors.NewResourceExpired("the cell's authorization changed since this resourceVersion: list afresh")
		case fence.BelowFloor:
			fenceMetrics.Refused(fence.RefusedFloor)
			return nil, apierrors.NewResourceExpired("this replica's authorization history starts after this resourceVersion: list afresh")
		}
		start = r
	} else {
		if err := s.b.table.AcquireRelist(cell); err != nil {
			return nil, busy(err)
		}
		o.Relist = func() { s.b.table.ReleaseRelist(cell) }
		o.Legacy = !initial || !opts.AllowWatchBookmarks
	}
	in, err := s.Store.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	return fence.NewWatch(ctx, cell, start, in, s.b.table, func(ctx context.Context, t watch.EventType, obj runtime.Object) (fence.Verdict, error) {
		return s.judgeEvent(ctx, scope, t, obj)
	}, *o), nil
}

// judgeEvent decides on a watch event for scope: a deletion by its payload
// alone (a grant's instance may be gone), anything else as a read would.
// Out of scope is withheld (an ADDED is dropped; anything else ends the
// watch); a disagreement ends it with an in-stream 403.
func (s *Store) judgeEvent(ctx context.Context, scope Scope, t watch.EventType, obj runtime.Object) (fence.Verdict, error) {
	return s.judgeEventWith(ctx, scope, t, obj, s.b.instanceAfter)
}

// judgeEventWith is judgeEvent with lookup for the instances.
func (s *Store) judgeEventWith(ctx context.Context, scope Scope, t watch.EventType, obj runtime.Object, lookup InstanceLookup) (fence.Verdict, error) {
	if t == watch.Deleted {
		lookup = nil
	}
	v, err := s.judge(ctx, scope, obj, lookup)
	switch {
	case err != nil:
		return fence.Withhold, err
	case v == InScope:
		return fence.Show, nil
	case v == Disagrees:
		disagreements.WithLabelValues(s.resource).Inc()
		return fence.Forbid, nil
	}
	return fence.Withhold, nil
}

// writable reports whether a principal may write this path: its cell's and
// its pool's status, and the instances and grants (main: the broker's
// finalizer; status: what it reflects), but not a VolumeAttachment's
// status.
func (s *Store) writable() bool {
	switch s.kind {
	case kindCell, kindPool:
		return s.sub == "status"
	case kindInstance, kindNetwork:
		return s.sub == "" || s.sub == "status"
	case kindVolume:
		return s.sub == ""
	}
	return false
}

// Update: classified after the barrier; the stored object is judged inside
// GuaranteedUpdate before any patch, precondition or resourceVersion
// comparison (guardedInfo), so an object out of scope answers NotFound
// whatever the request carries; the new object must stay in scope. A
// principal writes its ComputeCell's status only by compare-and-swap: an
// update (not a patch) carrying the resourceVersion it read.
//
// Linearization: a write is decided at the barrier's revision R and
// commits at a later revision R' (etcd's compare-and-swap of the stored
// object). Its last check, in GuaranteedUpdate just before that
// compare-and-swap (and again on each of its retries), refuses it
// retryably when the fence has applied a revocation of the cell since R;
// a revocation committed in etcd after R but not yet applied by then is
// not seen, and once the write commits it cannot be taken back. So a write
// takes effect on its decision at R as the fence still upheld it at that
// last check: the window it may outrun a revocation by is the fence's lag
// behind etcd at that moment, not the request's duration. The inputs bound to the
// written object itself are checked on the stored object at the
// compare-and-swap: the own cell and pool by name and UID (a pool's
// cellRef is set once, so a rebinding is a new pool UID), an instance or
// grant by its spec.poolRef (set once).
func (s *Store) Update(ctx context.Context, name string, objInfo rest.UpdatedObjectInfo, createValidation rest.ValidateObjectFunc,
	updateValidation rest.ValidateObjectUpdateFunc, forceAllowCreate bool, opts *metav1.UpdateOptions) (runtime.Object, bool, error) {
	cell, uid, ok := principalFrom(ctx)
	if !ok {
		return s.Store.Update(ctx, name, objInfo, createValidation, updateValidation, forceAllowCreate, opts)
	}
	scope, at, err := s.scope(ctx, cell, uid)
	if err != nil {
		return nil, false, err
	}
	if !s.writable() {
		return nil, false, apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("cell %s may not write %s", cell, s.path()))
	}
	if own := s.ownName(scope); own != "" && name != own {
		return nil, false, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	cas := s.kind == kindCell
	if cas {
		if ri, ok := genericapirequest.RequestInfoFrom(ctx); !ok || ri.Verb != "update" {
			return nil, false, apierrors.NewForbidden(s.DefaultQualifiedResource, name,
				fmt.Errorf("cell %s writes its ComputeCell's status by update with the resourceVersion it read (compare-and-swap), never by patch", cell))
		}
	}
	guardCreate := func(context.Context, runtime.Object) error {
		// NotFound, as for an existing object out of scope: a create by
		// update must not tell the principal whether the name exists.
		return apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	guardUpdate := func(ctx context.Context, obj, old runtime.Object) error {
		// old passed guardedInfo; the new object must stay in scope, judged
		// on itself (its pool and label as written).
		switch v, err := s.judge(ctx, scope, obj, s.b.instanceNow); {
		case err != nil:
			return checkFailed(cell, fmt.Errorf("checking %s %s: %w", s.resource, name, err))
		case v != InScope:
			return apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("the change leaves cell %s's scope", cell))
		}
		return updateValidation(ctx, obj, old)
	}
	info := &guardedInfo{UpdatedObjectInfo: objInfo, key: name, cas: cas, resource: s.DefaultQualifiedResource,
		check: func(ctx context.Context, old runtime.Object) error {
			// old is the stored object inside GuaranteedUpdate.
			switch v, err := s.judge(ctx, scope, old, s.b.instanceNow); {
			case err != nil:
				return checkFailed(cell, fmt.Errorf("checking %s %s: %w", s.resource, name, err))
			case v == OutOfScope:
				return apierrors.NewNotFound(s.DefaultQualifiedResource, name)
			case v == Disagrees:
				return s.disagreement(name)
			}
			// The linearization point: see Update.
			return s.unchangedSince(cell, at)
		}}
	return s.Store.Update(ctx, name, info, guardCreate, guardUpdate, false, opts)
}

func (s *Store) path() string {
	if s.sub == "" {
		return s.resource
	}
	return s.resource + "/" + s.sub
}

// guardedInfo checks the stored object before anything of the request is
// applied to it. The store applies a patch, checks the request's
// preconditions and compares resourceVersions before it runs the update
// validation, and each of those answers by the content of the stored
// object (a JSON patch "test" operation, a Conflict, a UID in a
// precondition error). So the scope check runs first, in UpdatedObject,
// and the preconditions are hidden from the store and checked after it.
type guardedInfo struct {
	rest.UpdatedObjectInfo
	key      string
	cas      bool // the new object must carry a resourceVersion
	resource schema.GroupResource
	check    func(ctx context.Context, old runtime.Object) error
}

// Preconditions hides the request's preconditions from the store, which
// would check them before UpdatedObject.
func (g *guardedInfo) Preconditions() *metav1.Preconditions { return nil }

func (g *guardedInfo) UpdatedObject(ctx context.Context, old runtime.Object) (runtime.Object, error) {
	if fence.ResourceVersion(old) == 0 { // a create by update: guardCreate refuses it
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
	obj, err := g.UpdatedObjectInfo.UpdatedObject(ctx, old)
	if err != nil {
		return nil, err
	}
	if g.cas {
		if m, err := meta.Accessor(obj); err != nil || m.GetResourceVersion() == "" {
			return nil, apierrors.NewConflict(g.resource, g.key,
				errors.New("a cell principal writes by compare-and-swap: send the resourceVersion it read"))
		}
	}
	return obj, nil
}

func (s *Store) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc, opts *metav1.CreateOptions) (runtime.Object, error) {
	if cell, _, ok := principalFrom(ctx); ok {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s creates nothing in central", cell))
	}
	return s.Store.Create(ctx, obj, createValidation, opts)
}

func (s *Store) Delete(ctx context.Context, name string, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions) (runtime.Object, bool, error) {
	if cell, _, ok := principalFrom(ctx); ok {
		return nil, false, apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("cell %s deletes nothing in central", cell))
	}
	return s.Store.Delete(ctx, name, v, opts)
}

func (s *Store) DeleteCollection(ctx context.Context, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions, lo *metainternalversion.ListOptions) (runtime.Object, error) {
	if cell, _, ok := principalFrom(ctx); ok {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("cell %s deletes nothing in central", cell))
	}
	return s.Store.DeleteCollection(ctx, v, opts, lo)
}

// GetCorruptObjDeleter keeps the unsafe deletion of a corrupt object (which
// bypasses Delete) away from cell principals.
func (s *Store) GetCorruptObjDeleter() rest.GracefulDeleter {
	d := s.Store.GetCorruptObjDeleter()
	if d == nil {
		return nil
	}
	return principalsDeleteNothing{GracefulDeleter: d, resource: s.DefaultQualifiedResource}
}

type principalsDeleteNothing struct {
	rest.GracefulDeleter
	resource schema.GroupResource
}

func (p principalsDeleteNothing) Delete(ctx context.Context, name string, v rest.ValidateObjectFunc, o *metav1.DeleteOptions) (runtime.Object, bool, error) {
	if _, _, ok := principalFrom(ctx); ok {
		return nil, false, apierrors.NewForbidden(p.resource, name, errors.New("cell principals delete nothing in central"))
	}
	return p.GracefulDeleter.Delete(ctx, name, v, o)
}
