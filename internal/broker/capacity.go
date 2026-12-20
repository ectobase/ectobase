// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/liveness"
)

// CapacityReporter writes, for the pool the broker serves, what the pool's
// live hosts offer per machine class to central's MachinePool.status.classes,
// and the deduplicated network profiles of its live hosts
// (status.networkProfiles). It runs in the pool cluster's manager, like the
// broker.
type CapacityReporter struct {
	// Central reads MachinePools and MachineClasses from central's cache and
	// writes MachinePool status.
	Central client.Client
	// Pool reads the pool cluster's Hosts, Leases and instance copies.
	Pool client.Client
	// PoolName is the pool this broker serves, its cell's.
	PoolName string
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Config reads the cell's configuration (cellconfig.Reader.Get): a host
	// counts only while hosteligibility.Eligible. While the cell has none
	// (cellconfig.ErrMissing) no host counts: the pool is reported with no
	// room, so central places nothing the cell would not bind, and looked
	// at again every cellconfig.Retry.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)

	// leases times the hosts' Lease renewals by the local clock.
	leases liveness.Observer
}

// Reconcile reports the capacity of the pool named by req.
func (r *CapacityReporter) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	name := req.Name
	if name != r.PoolName {
		return ctrl.Result{}, nil
	}
	mp := &computev1alpha1.MachinePool{}
	if err := r.Central.Get(ctx, client.ObjectKey{Name: name}, mp); err != nil {
		// A pool central does not have gets nothing; its creation re-enqueues it.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if r.Config == nil {
		return ctrl.Result{}, errors.New("the capacity reporter has no configuration reader")
	}
	cfg, err := r.Config(ctx)
	configured := err == nil
	if err != nil && !errors.Is(err, cellconfig.ErrMissing) {
		return ctrl.Result{}, err
	}
	classes, err := r.classes(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.Pool.List(ctx, instances); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing instance copies: %w", err)
	}
	var onPool []runtimev1alpha1.MachineInstance
	for _, inst := range instances.Items {
		if inst.Spec.PoolRef == nil || inst.Spec.PoolRef.Name != name {
			continue
		}
		onPool = append(onPool, inst)
		// A class no MachineClass describes any more is still reported,
		// with the resources its instances were resolved with.
		if _, ok := classes[inst.Spec.Class.Name]; !ok {
			classes[inst.Spec.Class.Name] = inst.Spec.Class.Resources
		}
	}

	hosts := &runtimev1alpha1.HostList{}
	if err := r.Pool.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelPool: name}); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing hosts: %w", err)
	}
	leases := &coordinationv1.LeaseList{}
	if err := r.Pool.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing host leases: %w", err)
	}
	now := r.now()
	r.leases.Retain(r.LeaseNamespace, leases.Items)
	// A host counts once a renewal of its Lease was seen: a renewTime only
	// found (at a start) may have been written by a computelet long gone.
	// Without a configuration the cell binds nothing, so no host counts.
	var live, roomy []hostscheduler.HostInfo
	var records map[string]*runtimev1alpha1.HostAllocation
	if configured {
		// The room is the records' (cell allocation and fencing design
		// §4.13): a host offers its record's capacity less what it holds, and
		// nothing without a cleared record of its incarnation, quarantined,
		// behind the restore barrier, Overcommitted or full.
		records, err = r.records(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		isLive := func(lease *coordinationv1.Lease) bool { return r.leases.Renewed(lease, now) }
		live = hostscheduler.LiveRecordedHosts(name, hosts.Items, leases.Items, records, nil, isLive, now, cfg)
		roomy, _ = hostscheduler.FromRecords(live, records, "")
	}
	report := hostscheduler.Capacity(roomy, onPool, classes)
	profiles := NetworkProfiles(live)

	// A host going stale, or leaving quarantine, makes no event; look again
	// when the next live Lease expires or the next quarantine ends. Without
	// a configuration, look for one again every cellconfig.Retry.
	result := ctrl.Result{RequeueAfter: r.nextExpiry(hosts.Items, leases.Items, now)}
	if !configured {
		result.RequeueAfter = cellconfig.Retry
	} else if end := hosteligibility.Sooner(hosteligibility.NextQuarantineEnd(hosts.Items, now, cfg), hosteligibility.NextRecordQuarantineEnd(records, now)); end > 0 && (result.RequeueAfter == 0 || end < result.RequeueAfter) {
		result.RequeueAfter = end
	}
	if sameCapacity(mp.Status.Classes, report) && apiequality.Semantic.DeepEqual(mp.Status.NetworkProfiles, profiles) {
		return result, nil
	}
	// The report replaces the whole list, so a class nothing names any more
	// is dropped; the profiles are replaced the same way. The update carries
	// the pool's UID and resourceVersion, so it fails rather than overwrite
	// a pool that was replaced or changed since it was read. The status it
	// sends is the one it read, so the lifecycle controller's Lost
	// condition, the only other part of MachinePool status, is never
	// overwritten: a change to it since the read is a conflict.
	mp.Status.Classes = make([]computev1alpha1.MachinePoolClassStatus, 0, len(report))
	for _, c := range report {
		mp.Status.Classes = append(mp.Status.Classes, computev1alpha1.MachinePoolClassStatus{
			Name: c.Name, Allocatable: c.Allocatable, Allocated: c.Allocated,
		})
	}
	mp.Status.NetworkProfiles = profiles
	if err := r.Central.Status().Update(ctx, mp, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			// The pool is gone or changed; its deletion or change re-enqueues it.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reporting the capacity of pool %s: %w", name, err)
	}
	return result, nil
}

// classes returns every central MachineClass's resources, by name.
func (r *CapacityReporter) classes(ctx context.Context) (map[string]corev1.ResourceList, error) {
	list := &computev1alpha1.MachineClassList{}
	if err := r.Central.List(ctx, list); err != nil {
		return nil, fmt.Errorf("listing machine classes: %w", err)
	}
	classes := make(map[string]corev1.ResourceList, len(list.Items))
	for _, c := range list.Items {
		classes[c.Name] = c.Spec.Resources
	}
	return classes, nil
}

func (r *CapacityReporter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// nextExpiry returns how long until the first of the hosts' live Leases
// expires by the local clock (see liveness.Observer), or 0 if none is live.
func (r *CapacityReporter) nextExpiry(hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, now time.Time) time.Duration {
	isHost := sets.New[string]()
	for _, h := range hosts {
		isHost.Insert(h.Name)
	}
	var next time.Duration
	for i := range leases {
		if !isHost.Has(leases[i].Name) {
			continue
		}
		expiry, ok := r.leases.Expiry(&leases[i], now)
		if !ok || !expiry.After(now) {
			continue
		}
		if d := expiry.Sub(now); next == 0 || d < next {
			next = d
		}
	}
	return next
}

// sameCapacity reports whether central already shows exactly the report.
func sameCapacity(have []computev1alpha1.MachinePoolClassStatus, want []hostscheduler.ClassCapacity) bool {
	if len(have) != len(want) {
		return false
	}
	byName := make(map[string]computev1alpha1.MachinePoolClassStatus, len(have))
	for _, c := range have {
		byName[c.Name] = c
	}
	for _, c := range want {
		h, ok := byName[c.Name]
		if !ok || h.Allocatable != c.Allocatable || h.Allocated != c.Allocated {
			return false
		}
	}
	return true
}

// SetupWithManager registers the reporter with the pool cluster's manager. It
// watches central's MachinePools and MachineClasses through centralCluster,
// and the pool cluster's Hosts, Leases and instance copies.
func (r *CapacityReporter) SetupWithManager(mgr ctrl.Manager, centralCluster cluster.Cluster) error {
	allPools := func() []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: r.PoolName}}}
	}
	served := func(pool string) []reconcile.Request {
		if pool != r.PoolName {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: pool}}}
	}

	byPool := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, mp *computev1alpha1.MachinePool) []reconcile.Request {
		return served(mp.Name)
	})
	byClass := handler.TypedEnqueueRequestsFromMapFunc(func(context.Context, *computev1alpha1.MachineClass) []reconcile.Request {
		return allPools()
	})
	byHost := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, h *runtimev1alpha1.Host) []reconcile.Request {
		return served(h.Labels[runtimev1alpha1.LabelPool])
	})
	byLease := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, l *coordinationv1.Lease) []reconcile.Request {
		if l.Namespace != r.LeaseNamespace {
			return nil
		}
		return allPools()
	})
	// Every renewal is looked at as it arrives, so two renewals that one
	// pass would see as one are each seen (liveness.Observer.Renewed).
	observe := predicate.TypedFuncs[*coordinationv1.Lease]{
		CreateFunc: func(e event.TypedCreateEvent[*coordinationv1.Lease]) bool {
			r.leases.Expiry(e.Object, r.now())
			return true
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*coordinationv1.Lease]) bool {
			r.leases.Expiry(e.ObjectNew, r.now())
			return true
		},
	}
	// A change of the cell's configuration (a quarantine changed, the
	// configuration created or deleted) is reported at once.
	byConfiguration := handler.TypedEnqueueRequestsFromMapFunc(func(context.Context, *runtimev1alpha1.CellConfiguration) []reconcile.Request {
		return allPools()
	})
	byInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, inst *runtimev1alpha1.MachineInstance) []reconcile.Request {
		if inst.Spec.PoolRef == nil {
			return nil
		}
		return served(inst.Spec.PoolRef.Name)
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("capacity-reporter").
		WatchesRawSource(source.Kind(centralCluster.GetCache(), &computev1alpha1.MachinePool{}, byPool)).
		WatchesRawSource(source.Kind(centralCluster.GetCache(), &computev1alpha1.MachineClass{}, byClass)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.Host{}, byHost)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &coordinationv1.Lease{}, byLease, observe)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.MachineInstance{}, byInstance)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.CellConfiguration{}, byConfiguration)).
		// A record changing (cleared, its capacity, an entry) changes the room.
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.HostAllocation{}, handler.TypedEnqueueRequestsFromMapFunc(
			func(context.Context, *runtimev1alpha1.HostAllocation) []reconcile.Request { return allPools() }))).
		Complete(r)
}

// records are the cell's allocation records, by host name.
func (r *CapacityReporter) records(ctx context.Context) (map[string]*runtimev1alpha1.HostAllocation, error) {
	list := &runtimev1alpha1.HostAllocationList{}
	if err := r.Pool.List(ctx, list); err != nil {
		return nil, fmt.Errorf("listing allocation records: %w", err)
	}
	out := make(map[string]*runtimev1alpha1.HostAllocation, len(list.Items))
	for i := range list.Items {
		out[list.Items[i].Name] = &list.Items[i]
	}
	return out, nil
}
