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

// CapacityReporter writes, for the cell the broker serves, what the cell's
// live hosts offer per machine class to its ComputeCell's status.classes,
// and the deduplicated network profiles of its live hosts
// (status.networkProfiles). It runs in the cell's manager, like the broker.
type CapacityReporter struct {
	// Central reads the ComputeCell and MachineClasses from central's cache
	// and writes the ComputeCell's status.
	Central client.Client
	// Pool reads the cell's Hosts, Leases and instance copies.
	Pool client.Client
	// CellName is the ComputeCell this broker serves.
	CellName string
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Config reads the cell's configuration (cellconfig.Reader.Get): a host
	// counts only while hosteligibility.Eligible. While the cell has none
	// (cellconfig.ErrMissing) no host counts: the cell is reported with no
	// room, so central places nothing the cell would not bind, and looked
	// at again every cellconfig.Retry.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)

	// leases times the hosts' Lease renewals by the local clock.
	leases liveness.Observer
}

// Reconcile reports the capacity of the cell named by req.
func (r *CapacityReporter) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	name := req.Name
	if name != r.CellName {
		return ctrl.Result{}, nil
	}
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Central.Get(ctx, client.ObjectKey{Name: name}, cc); err != nil {
		// A cell central does not have gets nothing; its creation re-enqueues it.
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
	var onCell []runtimev1alpha1.MachineInstance
	for _, inst := range instances.Items {
		if inst.Spec.CellRef == nil || inst.Spec.CellRef.Name != name {
			continue
		}
		onCell = append(onCell, inst)
		// A class no MachineClass describes any more is still reported,
		// with the resources its instances were resolved with.
		if _, ok := classes[inst.Spec.Class.Name]; !ok {
			classes[inst.Spec.Class.Name] = inst.Spec.Class.Resources
		}
	}

	hosts := &runtimev1alpha1.HostList{}
	if err := r.Pool.List(ctx, hosts); err != nil {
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
		live = hostscheduler.LiveRecordedHosts(hosts.Items, leases.Items, records, nil, isLive, now, cfg)
		roomy, _ = hostscheduler.FromRecords(live, records, "")
	}
	report := hostscheduler.Capacity(roomy, onCell, classes)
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
	if sameCapacity(cc.Status.Classes, report) && apiequality.Semantic.DeepEqual(cc.Status.NetworkProfiles, profiles) {
		return result, nil
	}
	// The report replaces the whole list, so a class nothing names any more
	// is dropped; the profiles are replaced the same way. The update carries
	// the cell's UID and resourceVersion (central admits a cell's write of
	// its ComputeCell only as a compare-and-swap), so it fails rather than
	// overwrite a cell that was replaced or changed since it was read. The
	// status it sends is the one it read, so central's conditions and
	// providers are never overwritten: a change to them since the read is
	// a conflict.
	cc.Status.Classes = make([]computev1alpha1.CellClassStatus, 0, len(report))
	for _, c := range report {
		cc.Status.Classes = append(cc.Status.Classes, computev1alpha1.CellClassStatus{
			Name: c.Name, Allocatable: c.Allocatable, Allocated: c.Allocated,
		})
	}
	cc.Status.NetworkProfiles = profiles
	if err := r.Central.Status().Update(ctx, cc, client.FieldOwner(FieldManager)); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			// The cell is gone or changed; its deletion or change re-enqueues it.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reporting the capacity of cell %s: %w", name, err)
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
func sameCapacity(have []computev1alpha1.CellClassStatus, want []hostscheduler.ClassCapacity) bool {
	if len(have) != len(want) {
		return false
	}
	byName := make(map[string]computev1alpha1.CellClassStatus, len(have))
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

// SetupWithManager registers the reporter with the cell's manager. It
// watches its ComputeCell and central's MachineClasses through
// centralCluster, and the cell's Hosts, Leases and instance copies.
func (r *CapacityReporter) SetupWithManager(mgr ctrl.Manager, centralCluster cluster.Cluster) error {
	self := func() []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: r.CellName}}}
	}
	served := func(cell string) []reconcile.Request {
		if cell != r.CellName {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: cell}}}
	}

	byCell := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, cc *computev1alpha1.ComputeCell) []reconcile.Request {
		return served(cc.Name)
	})
	byClass := handler.TypedEnqueueRequestsFromMapFunc(func(context.Context, *computev1alpha1.MachineClass) []reconcile.Request {
		return self()
	})
	byHost := handler.TypedEnqueueRequestsFromMapFunc(func(context.Context, *runtimev1alpha1.Host) []reconcile.Request {
		return self()
	})
	byLease := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, l *coordinationv1.Lease) []reconcile.Request {
		if l.Namespace != r.LeaseNamespace {
			return nil
		}
		return self()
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
		return self()
	})
	byInstance := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, inst *runtimev1alpha1.MachineInstance) []reconcile.Request {
		if inst.Spec.CellRef == nil {
			return nil
		}
		return served(inst.Spec.CellRef.Name)
	})

	return ctrl.NewControllerManagedBy(mgr).
		Named("capacity-reporter").
		WatchesRawSource(source.Kind(centralCluster.GetCache(), &computev1alpha1.ComputeCell{}, byCell)).
		WatchesRawSource(source.Kind(centralCluster.GetCache(), &computev1alpha1.MachineClass{}, byClass)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.Host{}, byHost)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &coordinationv1.Lease{}, byLease, observe)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.MachineInstance{}, byInstance)).
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.CellConfiguration{}, byConfiguration)).
		// A record changing (cleared, its capacity, an entry) changes the room.
		WatchesRawSource(source.Kind(mgr.GetCache(), &runtimev1alpha1.HostAllocation{}, handler.TypedEnqueueRequestsFromMapFunc(
			func(context.Context, *runtimev1alpha1.HostAllocation) []reconcile.Request { return self() }))).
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
