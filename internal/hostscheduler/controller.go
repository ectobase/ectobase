// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellauthority"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/internal/progress"
)

// FieldManager is the server-side-apply field manager of the host scheduler.
const FieldManager = runtimev1alpha1.FieldManagerHostScheduler

// BindingFieldManager is the field manager of the binding controller
// (cell-apiserver spec §4.4): it owns the host label of an instance's grant
// copies. The host scheduler plays that role in 2b; it moves with the
// scheduler in 2c.
const BindingFieldManager = "ectobase-host-binding"

// NICFieldManager is the field manager under which the host scheduler
// reports InterfacesReserved: an apply of HostScheduled under FieldManager,
// which leaves it out, must not remove it.
const NICFieldManager = "ectobase-host-scheduler-nics"

// Reconciler binds the instances delivered to the cell to its live Hosts.
// It runs a single worker, so two bindings never race for one
// host's last room.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache; nil means Client. The takeback reads
	// the instance and its grant copies through it (see takeBack).
	APIReader client.Reader
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Config reads the cell's configuration (cellconfig.Reader.Get); every
	// placement reads it anew. While the cell has none
	// (cellconfig.ErrMissing) nothing is placed: the instance is looked at
	// again every cellconfig.Retry.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	// Tracker, when set, records every Reconcile in flight, by the local
	// wall clock, for the process's progress Lease (progress.Renewer).
	Tracker *progress.Tracker
	// Classified, when set, says whether the allocation sweep's first
	// classification of this tenure has completed (Sweep.Classified):
	// until then nothing is placed (design §4.17).
	Classified func() bool
	// Records, when set, serializes this process's writes of a host's record
	// with the AllocationReconciler's (RecordLocks).
	Records *RecordLocks
	// AfterWrite, when set, is called after each reservation (StepReserve)
	// and each binding (StepBind) the cell answered 2xx: a test seam for
	// the cellfaults build's crash hook; nil in production.
	AfterWrite func(step string)
	// Authority checks the cell's execution authority, past every cache,
	// before every reservation and before every binding (M2). Its zero
	// value reads through APIReader with the default clock skew.
	Authority cellauthority.Gate

	// leases times the hosts' Lease renewals by the local clock.
	leases liveness.Observer
}

// placeAttempts bounds the hosts one reconcile tries in turn: a host whose
// record refused the reservation is left out for the pass.
const placeAttempts = 8

// settleWait is how soon an execution is looked at again that found no place while a
// record is about to change (see unsettled).
const settleWait = time.Second

// classifyWait is how soon an instance is looked at again while the
// allocation sweep has not classified the cell yet.
const classifyWait = time.Second

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	err := r.Get(ctx, req.NamespacedName, inst)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	if err := r.letGoOrphans(ctx, req.NamespacedName, inst.UID); err != nil {
		return ctrl.Result{}, err
	}
	if err != nil { // gone
		return ctrl.Result{}, nil
	}
	if !inst.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.letGoPlace(ctx, inst)
	}
	if Rejected(inst) {
		// The binding is leaving; takeBack moves it to Unbound once it is
		// Released, and the unbind's event brings the instance back to be placed.
		return ctrl.Result{}, r.takeBack(ctx, req.NamespacedName)
	}

	// Binding is sticky: a set hostRef is never changed. A lost host label
	// is applied again; a Reserved entry of the binding is confirmed. The
	// one exception, a copy its host rejected for want of room, is taken
	// back above (see takeBack).
	if inst.Spec.HostRef != nil {
		return r.bound(ctx, inst, *inst.Spec.HostRef)
	}
	if inst.Spec.CellRef == nil {
		return ctrl.Result{}, nil
	}
	if r.Classified != nil && !r.Classified() {
		return ctrl.Result{RequeueAfter: classifyWait}, nil
	}

	nets, vols, err := r.grants(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !Bindable(inst, nets, vols) {
		// Grant copy changes re-enqueue the instance.
		reason, message := unserved(inst, nets, vols)
		if reason == "" {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, reason, message)
	}
	if m := inst.Labels[runtimev1alpha1.LabelMachineUID]; m == "" || m != string(inst.Spec.MachineRef.UID) {
		// A reservation keys sibling exclusion on it (design §4.1): the
		// broker sets it on every copy it delivers.
		return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit,
			fmt.Sprintf("the copy carries no %s label equal to its spec.machineRef.uid: it is reserved on no host", runtimev1alpha1.LabelMachineUID))
	}

	cfg, err := r.config(ctx)
	if errors.Is(err, cellconfig.ErrMissing) {
		return ctrl.Result{RequeueAfter: cellconfig.Retry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	cell := inst.Spec.CellRef.Name
	excluded := sets.New[string]()
	held, on, err := r.heldFor(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	for range placeAttempts {
		hosts, records, misfits, err := r.candidates(ctx, inst.UID, held)
		if err != nil {
			return ctrl.Result{}, err
		}
		hosts = slices.DeleteFunc(hosts, func(h HostInfo) bool { return excluded.Has(h.Name) })
		// Every NIC must fit a plugin of the host, within its capacity
		// (network-plugins spec §4.2), migration targets included. Only the
		// hosts the instance may go to otherwise are checked, so a misfit
		// message names none it could never take. This decides a new
		// binding only: a bound instance stays where it is whatever its
		// host's plugins do later, as its computelet keeps its interfaces.
		siblings := RecordSiblings(records, inst.Labels[runtimev1alpha1.LabelMachineUID], inst.UID, held)
		fit, unfit := NetworkFit(Eligible(hosts, inst, siblings), NICs(inst, nets), PluginUsageOf(records, held))
		// Every volume's driver must be served by one ready volume plugin.
		fit, volumeMisfits := VolumeFit(fit, VolumeNeeds(inst, vols))
		unfit = append(unfit, volumeMisfits...)
		// Every provider the placement needs, the host's machine runtime
		// included, must be eligible on the host, read uncached (design
		// §4.26).
		reports, err := r.providerReports(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		ready, providerMisfits := ProviderFit(inst.Spec.CellRef.UID, fit, nets, vols, reports)
		name, ok := Place(ready, inst, siblings)
		// The place that a move holds for it comes before any other. A
		// reservation of an earlier pass is bound against, not
		// duplicated (design §4.6 step 3, Adopt).
		for _, first := range []string{on, reservedOn(records, inst)} {
			if first != "" && slices.ContainsFunc(ready, func(h HostInfo) bool { return h.Name == first }) {
				name, ok = first, true
			}
		}
		if !ok {
			if inst.Spec.AssignmentRef != nil && restoring(cfg, records) {
				// Said in place of what the backup says; the end of the restore
				// enqueues it again.
				return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, runtimev1alpha1.ReasonAllocationQuarantined,
					"no host takes it yet: the cell's etcd was restored, and the restore procedure is not over (CellConfiguration spec.restore, HostAllocation spec.restorePending)")
			}
			if wait, err := r.unsettled(ctx, inst, hosts, records, excluded.Len() > 0); err != nil || wait > 0 {
				return ctrl.Result{RequeueAfter: wait}, err
			}
			// Host and record changes, a Lease going live, instance
			// deletions in the cell and configuration changes re-enqueue its
			// bindable unbound instances.
			reason := runtimev1alpha1.ReasonNoFit
			unfit = append(unfit, misfits...)
			if _, fits := Place(fit, inst, siblings); fits {
				// A host takes it but for the readiness of a provider: only
				// those hosts' reasons are told, and each names its provider.
				reason, unfit = runtimev1alpha1.ReasonProviderIneligible, providerMisfits
			}
			if RejectedHosts(inst).Len() > 0 {
				// Hosts that rejected it never take it at this epoch: the
				// operator is told (see UnplacedMessage), and central shows it.
				reason = runtimev1alpha1.ReasonRejected
			}
			msg := UnplacedMessage(inst, cell, unfit)
			// A live target no host can receive at all is told which host
			// lacks what (design §4.24), its own host aside.
			if live := LiveTargetMessage(slices.DeleteFunc(slices.Clone(hosts), func(h HostInfo) bool { return siblings.Has(h.Name) }), inst); live != "" {
				msg = live
				if hint := RejectedHint(inst, cell); hint != "" {
					msg += "; " + hint
				}
			}
			return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, reason, msg)
		}
		placed, err := r.place(ctx, inst, name, nets, held)
		if refused, ok := errors.AsType[*placementRefusal](err); ok {
			// Nothing is rejected or released: it is tried again.
			return ctrl.Result{RequeueAfter: refused.retry}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse,
				refused.reason, "no host is reserved or bound: "+refused.why)
		}
		switch {
		case err != nil:
			return ctrl.Result{}, err
		case placed:
			return ctrl.Result{}, nil
		}
		excluded.Insert(name)
	}
	// Every host tried refused: the records' changes enqueue it again.
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

// bound keeps inst's binding to host: its host label (bind, applied again
// only when the cache shows it lost), its entry confirmed (Reserved to
// Bound, design §4.4 step 7), a NIC slot for every interface it gained
// while bound (growNICs, §4.16), its grant copies labelled where they hold
// a slot (step 8) and HostScheduled True. While a slot is wanted and none
// is free it is looked at again after nicRetry, as well as on the
// record's and the grants' events.
func (r *Reconciler) bound(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) (ctrl.Result, error) {
	if inst.Labels[runtimev1alpha1.LabelHost] != host.Name {
		if err := r.bind(ctx, inst, host); err != nil {
			return ctrl.Result{}, ignoreGone(err)
		}
	}
	if err := r.confirm(ctx, inst, host); err != nil {
		return ctrl.Result{}, err
	}
	slots, nofit, err := r.growNICs(ctx, inst, host)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.setInterfacesReserved(ctx, inst, nofit); err != nil {
		return ctrl.Result{}, err
	}
	// The binding is persisted: its grant copies follow it (spec §4.4
	// sequencing, step 3), each once it holds its slot.
	if err := r.labelGrants(ctx, inst, host, slots); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.setHostScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host "+host.Name); err != nil {
		return ctrl.Result{}, err
	}
	if nofit != "" {
		return ctrl.Result{RequeueAfter: nicRetry}, nil
	}
	return ctrl.Result{}, nil
}

// nicRetry is how soon a bound instance whose interface found no NIC slot
// is looked at again without an event.
const nicRetry = 10 * time.Second

// growNICs is the NIC delta of design §4.16 step 2 for inst, bound to
// host: every interface inst lists whose network grant copy inst controls
// gets a slot on the grant's plugin in inst's Bound entry (a NIC grow; a
// NIC replace when the slot names another plugin or attachment), in an
// update of host's record conditional on its revision. The cache proposes
// (nothing is read past it while every slot is there); the record is then
// read uncached, and the cell admits the write again (capacity on the
// plugin, the grant owned, the plugin matching). It returns the grant
// copies holding a slot now, and why the others hold none ("" if none is
// missing): the host lets go of something first (lettingGo), the plugin is full, the
// record would be over in any dimension or full, or the cell refused. A record of another
// incarnation, or an entry not yet Bound, takes no slot here: confirm
// and the sweep come first.
func (r *Reconciler) growNICs(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) (sets.Set[string], string, error) {
	grants, err := ownedGrants(ctx, r.Client, inst)
	if err != nil {
		return nil, "", err
	}
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, g := range grants {
		if na, ok := g.(*runtimev1alpha1.NetworkAttachment); ok && na.Spec.PluginName() != "" {
			nets[na.Name] = na
		}
	}
	var want []runtimev1alpha1.AllocationInterface
	for _, f := range inst.Spec.Interfaces {
		if na := nets[f.AttachmentName]; na != nil {
			want = append(want, runtimev1alpha1.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: na.Spec.PluginName()})
		}
	}
	defer r.Records.Lock(host.Name)()
	reader, uncached := client.Reader(r.Client), false
	for range placeAttempts {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := reader.Get(ctx, client.ObjectKey{Name: host.Name}, rec); err != nil {
			return nil, "", client.IgnoreNotFound(err)
		}
		i := slices.IndexFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch
		})
		if rec.Spec.HostUID != host.UID || i < 0 || rec.Spec.Entries[i].State != runtimev1alpha1.AllocationBound {
			if !uncached {
				// The cache may not show the confirm yet: decide as stored.
				reader, uncached = r.reader(), true
				continue
			}
			return sets.New[string](), "", nil
		}
		e := &rec.Spec.Entries[i]
		held, missing := sets.New[string](), []runtimev1alpha1.AllocationInterface(nil)
		for _, f := range want {
			if slices.Contains(e.Interfaces, f) {
				held.Insert(f.Attachment)
			} else {
				missing = append(missing, f)
			}
		}
		if len(missing) == 0 {
			return held, "", nil
		}
		if !uncached {
			// The cache shows a slot missing: decide on the record as stored.
			reader, uncached = r.reader(), true
			continue
		}
		h := &runtimev1alpha1.Host{}
		if err := r.reader().Get(ctx, client.ObjectKey{Name: host.Name}, h); err != nil {
			return nil, "", client.IgnoreNotFound(err)
		}
		if why, err := lettingGo(ctx, r.reader(), h); err != nil {
			return nil, "", err
		} else if why != "" {
			return held, fmt.Sprintf("no further interface on host %s yet: %s", host.Name, why), nil
		}
		for _, f := range missing {
			e.Interfaces = slices.DeleteFunc(e.Interfaces, func(o runtimev1alpha1.AllocationInterface) bool { return o.Name == f.Name })
			e.Interfaces = append(e.Interfaces, f)
		}
		names := make([]string, 0, len(missing))
		for _, f := range missing {
			names = append(names, f.Name+" ("+f.Plugin+")")
		}
		if fits(rec) != nil {
			return held, fmt.Sprintf("no NIC slot on host %s for %s: the plugin is full, or the record would be over its capacity or full",
				host.Name, strings.Join(names, ", ")), nil
		}
		err := r.Update(ctx, rec, client.FieldOwner(FieldManager))
		switch {
		case err == nil:
			for _, f := range missing {
				held.Insert(f.Attachment)
			}
			return held, "", nil
		case apierrors.IsConflict(err):
			continue
		case apierrors.IsForbidden(err):
			return held, fmt.Sprintf("the cell refused a NIC slot on host %s for %s: %v", host.Name, strings.Join(names, ", "), err), nil
		default:
			return nil, "", fmt.Errorf("growing the NIC slots of %s on host %s: %w", inst.Name, host.Name, err)
		}
	}
	return nil, "", fmt.Errorf("growing the NIC slots of %s on host %s: the record kept changing", inst.Name, host.Name)
}

// setInterfacesReserved reports on inst whether every interface holds a
// NIC slot (design §4.16): False/NoFit with why, while one does not; True
// once a False is resolved. An instance that never missed a slot carries
// no such condition.
func (r *Reconciler) setInterfacesReserved(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nofit string) error {
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionInterfacesReserved)
	status, reason, message := metav1.ConditionTrue, runtimev1alpha1.ConditionInterfacesReserved, "every interface holds a NIC slot"
	if nofit != "" {
		status, reason, message = metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, nofit
	}
	transition := metav1.Now()
	switch {
	case c == nil && nofit == "":
		return nil
	case c != nil && c.Status == status:
		if c.Reason == reason && c.Message == message && c.ObservedGeneration == inst.Generation {
			return nil
		}
		transition = c.LastTransitionTime
	}
	condition := metav1ac.Condition().WithType(runtimev1alpha1.ConditionInterfacesReserved).WithStatus(status).WithReason(reason).
		WithMessage(message).WithObservedGeneration(inst.Generation).WithLastTransitionTime(transition)
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(NICFieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionInterfacesReserved, err))
	}
	return nil
}

// place reserves inst on host's record and binds it there (design §4.4
// steps 3 to 8), each of the two on what it runs on, read past the cache: the
// cell's execution authority, or an execution's assignment and grants
// (checkExecution). A reservation runs on nothing. It reports false when host is to be left out for the
// pass: its record or Host, read uncached, do not take the reservation, or
// the cell refused it (403). A changed instance, or a bind the cell
// refused for its revision (409), ends the pass without an error: the
// instance is enqueued again by its change, and its entry stays Reserved
// for the next pass to refresh or the record's reconcile to release.
func (r *Reconciler) place(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host string, nets map[string]*runtimev1alpha1.NetworkAttachment, held types.UID) (bool, error) {
	// The authority is read before the instance: a copy the broker deleted
	// before it renewed the authority reads as deleted below.
	execution, runs := inst.Spec.AssignmentRef != nil, inst.Spec.Role != runtimev1alpha1.RoleReservation
	if !execution && runs {
		if err := r.checkAuthority(ctx); err != nil {
			return true, err
		}
	}
	fresh := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(inst), fresh); err != nil {
		return true, client.IgnoreNotFound(err)
	}
	if fresh.UID != inst.UID || fresh.Spec.HostRef != nil || !fresh.DeletionTimestamp.IsZero() {
		return true, nil // gone, or bound: the sticky path takes it from here
	}
	if execution {
		if err := r.checkExecution(ctx, fresh); err != nil {
			return true, err
		}
	}
	entry, ok := r.entryOf(fresh, nets)
	if !ok {
		return true, nil // its grants changed: their events enqueue it again
	}
	ref, err := r.reserve(ctx, host, entry, held)
	switch {
	case apierrors.IsForbidden(err):
		now := &runtimev1alpha1.MachineInstance{}
		if gerr := r.reader().Get(ctx, client.ObjectKeyFromObject(inst), now); gerr == nil && now.ResourceVersion != fresh.ResourceVersion {
			// The instance changed since it was read: its event enqueues it
			// again, and that pass reserves it as it is then.
			return true, nil
		}
		// An execution frozen or revoked since is refused by the check above
		// for the next host, or in the pass that the change enqueues.
		logf.FromContext(ctx).Info("the cell refused the reservation; leaving the host out for this pass", "host", host, "reason", err.Error())
		return false, nil
	case err != nil:
		return false, err
	case ref == nil:
		return false, nil
	}
	// Bound, the copy may start: the authority is checked again. A
	// refused binding leaves the entry Reserved, for the next pass to
	// refresh or the record's reconcile to release.
	check := func() error {
		switch {
		case execution:
			return r.checkExecution(ctx, fresh)
		case runs:
			return r.checkAuthority(ctx)
		}
		return nil
	}
	if err := check(); err != nil {
		return true, err
	}
	if err := r.bind(ctx, fresh, *ref); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return true, nil // the entry stays Reserved; the change enqueues inst again
		}
		if execution && apierrors.IsForbidden(err) {
			// The cell asks the same evidence again: frozen or revoked
			// between the check and the binding.
			if refused := r.checkExecution(ctx, fresh); refused != nil {
				return true, refused
			}
		}
		return true, err
	}
	r.afterWrite(StepBind)
	if fresh.Labels == nil {
		fresh.Labels = map[string]string{}
	}
	fresh.Labels[runtimev1alpha1.LabelHost], fresh.Spec.HostRef = ref.Name, ref
	_, err = r.bound(ctx, fresh, *ref)
	return true, err
}

// authorityRetry is how soon an instance whose placement the cell's
// execution authority refused is looked at again.
const authorityRetry = 5 * time.Second

// placementRefusal is a reservation or binding that what the instance runs on
// refused: the cell's execution authority (M2), or, for an execution, its
// assignment and grants (checkExecution). reason and why are for its
// HostScheduled condition; retry is how soon it is looked at again, 0 when an
// event says that it may have changed.
type placementRefusal struct {
	reason, why string
	retry       time.Duration
}

func (p *placementRefusal) Error() string { return p.why }

// checkAuthority returns a *placementRefusal unless the cell holds valid
// execution authority now, read past every cache.
func (r *Reconciler) checkAuthority(ctx context.Context) error {
	gate := r.Authority
	if gate.Reader == nil {
		gate.Reader = r.reader()
	}
	if gate.Now == nil {
		gate.Now = r.now
	}
	why, err := gate.Check(ctx)
	if err != nil {
		return err
	}
	if why != "" {
		return &placementRefusal{reason: runtimev1alpha1.ReasonAuthorityUnavailable, why: why, retry: authorityRetry}
	}
	return nil
}

// entryOf is inst's Reserved entry as read now: its demand, its
// interfaces on its grant copies' plugins. ok is false if a grant copy is
// missing.
func (r *Reconciler) entryOf(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment) (runtimev1alpha1.AllocationEntry, bool) {
	e := runtimev1alpha1.AllocationEntry{InstanceUID: inst.UID, Epoch: inst.Spec.Epoch,
		Instance:   runtimev1alpha1.AllocationInstance{Namespace: inst.Namespace, Name: inst.Name},
		MachineUID: types.UID(inst.Labels[runtimev1alpha1.LabelMachineUID]), Resources: inst.Spec.Class.Resources.DeepCopy(),
		State: runtimev1alpha1.AllocationReserved, InstanceResourceVersion: inst.ResourceVersion, ReservedAt: new(metav1.NewTime(r.now()))}
	for _, f := range inst.Spec.Interfaces {
		na, ok := nets[f.AttachmentName]
		if !ok {
			return e, false
		}
		e.Interfaces = append(e.Interfaces, runtimev1alpha1.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: na.Spec.PluginName()})
	}
	return e, true
}

// reserve writes entry into host's record (design §4.4 steps 4 and 5),
// read uncached, conditional on its revision, and returns the Host
// incarnation it reserved on; nil if the record or the Host do not take
// it. An entry of the instance already there is refreshed (Re-reserve) if
// it holds the same demand, else released first (N3). A conflict reads
// the record again. The entry of the instance held, which holds the place for this one,
// goes in the same write: its room is counted once, and nobody else gets it.
func (r *Reconciler) reserve(ctx context.Context, host string, entry runtimev1alpha1.AllocationEntry, held types.UID) (*runtimev1alpha1.HostReference, error) {
	defer r.Records.Lock(host)()
	for range placeAttempts {
		h := &runtimev1alpha1.Host{}
		if err := r.reader().Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		rec := &runtimev1alpha1.HostAllocation{}
		if err := r.reader().Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		ref := hosteligibility.Reference(h)
		if ref == nil || unplaceable(h.UID, rec) != "" {
			return nil, nil
		}
		if why, err := lettingGo(ctx, r.reader(), h); err != nil || why != "" {
			return nil, err
		}
		i := slices.IndexFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == entry.InstanceUID && e.Epoch == entry.Epoch
		})
		switch {
		case i < 0:
			rec.Spec.Entries = append(slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
				return held != "" && e.InstanceUID == held
			}), entry)
		case rec.Spec.Entries[i].State != runtimev1alpha1.AllocationReserved:
			return nil, nil // bound there already: the sticky path confirms it
		case sameDemand(rec.Spec.Entries[i], entry):
			if rec.Spec.Entries[i].InstanceResourceVersion == entry.InstanceResourceVersion {
				return ref, nil
			}
			rec.Spec.Entries[i].InstanceResourceVersion = entry.InstanceResourceVersion
		default:
			// A changed demand is a release, then a fresh, checked
			// reservation (N3): the release is written first.
			rec.Spec.Entries = slices.Delete(rec.Spec.Entries, i, i+1)
			if err := r.Update(ctx, rec, client.FieldOwner(FieldManager)); err != nil && !apierrors.IsConflict(err) {
				return nil, fmt.Errorf("releasing the changed reservation on host %s: %w", host, err)
			}
			continue
		}
		if fits(rec) != nil {
			return nil, nil
		}
		err := r.Update(ctx, rec, client.FieldOwner(FieldManager))
		switch {
		case err == nil:
			r.afterWrite(StepReserve)
			return ref, nil
		case apierrors.IsConflict(err):
			continue
		default:
			return nil, fmt.Errorf("reserving on host %s: %w", host, err)
		}
	}
	return nil, nil
}

// sameDemand: a and b hold the same demand (resources, Machine,
// interfaces).
func sameDemand(a, b runtimev1alpha1.AllocationEntry) bool {
	return apiequality.Semantic.DeepEqual(a.Resources, b.Resources) && a.MachineUID == b.MachineUID &&
		apiequality.Semantic.DeepEqual(sorted(a.Interfaces), sorted(b.Interfaces))
}

func sorted(f []runtimev1alpha1.AllocationInterface) []runtimev1alpha1.AllocationInterface {
	f = slices.Clone(f)
	slices.SortFunc(f, func(a, b runtimev1alpha1.AllocationInterface) int { return strings.Compare(a.Name, b.Name) })
	return f
}

// fits: rec as it would be written is within its capacity, its entry limit
// and its size budget (the cell checks again, design §4.5 Reserve).
func fits(rec *runtimev1alpha1.HostAllocation) error {
	if len(overcommitted(rec)) > 0 || len(rec.Spec.Entries) > runtimev1alpha1.MaxAllocationEntries ||
		runtimeapi.AllocationBytes(rec) > runtimev1alpha1.MaxAllocationBytes {
		return errors.New("no room")
	}
	return nil
}

// confirm turns inst's Reserved entry on host's record Bound (design §4.4
// step 7), read uncached, conditional on the record's revision; a
// conflict reads it again. A record of another incarnation, or without the
// entry, is the sweep's (B7.4b.12).
func (r *Reconciler) confirm(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) error {
	defer r.Records.Lock(host.Name)()
	for range placeAttempts {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := r.reader().Get(ctx, client.ObjectKey{Name: host.Name}, rec); err != nil {
			return client.IgnoreNotFound(err)
		}
		i := slices.IndexFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch
		})
		if rec.Spec.HostUID != host.UID || i < 0 || rec.Spec.Entries[i].State == runtimev1alpha1.AllocationBound {
			return nil
		}
		rec.Spec.Entries[i].State = runtimev1alpha1.AllocationBound
		err := r.Update(ctx, rec, client.FieldOwner(FieldManager))
		if !apierrors.IsConflict(err) {
			return ignoreGone(err)
		}
	}
	return nil
}

// grants loads the grant copies inst names, by name. A missing copy is left out.
// For an instance that only holds a place yet they are those it will get.
func (r *Reconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (map[string]*runtimev1alpha1.NetworkAttachment, map[string]*runtimev1alpha1.VolumeAttachment, error) {
	if inst.Spec.Reservation != nil {
		return reservedGrants(inst)
	}
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading network attachment copy %s: %w", iface.AttachmentName, err)
		default:
			nets[na.Name] = na
		}
	}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading volume attachment copy %s: %w", vol.AttachmentName, err)
		default:
			vols[va.Name] = va
		}
	}
	return nets, vols, nil
}

// candidates returns what Offering does, with the hosts that are not Ready, so marked, for
// ProviderFit to refuse; the records by host name; and why the others were left out. The
// cache only proposes: each placement reads its host's record and Host again (place).
func (r *Reconciler) candidates(ctx context.Context, own ...types.UID) ([]HostInfo, map[string]*runtimev1alpha1.HostAllocation, []HostMisfit, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := r.List(ctx, hosts); err != nil {
		return nil, nil, nil, fmt.Errorf("listing hosts: %w", err)
	}
	leases := &coordinationv1.LeaseList{}
	if err := r.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return nil, nil, nil, fmt.Errorf("listing host leases: %w", err)
	}
	list := &runtimev1alpha1.HostAllocationList{}
	if err := r.List(ctx, list); err != nil {
		return nil, nil, nil, fmt.Errorf("listing allocation records: %w", err)
	}
	records := make(map[string]*runtimev1alpha1.HostAllocation, len(list.Items))
	for i := range list.Items {
		records[list.Items[i].Name] = &list.Items[i]
	}
	r.leases.Retain(r.LeaseNamespace, leases.Items)
	now := r.now()
	// A host counts once a renewal of its Lease was seen: a renewTime only
	// found (at a start) may have been written by a computelet long gone.
	live := func(lease *coordinationv1.Lease) bool { return r.leases.Renewed(lease, now) }
	infos, misfits, err := offering(ctx, r.Client, hosts.Items, leases.Items, records, live, own...)
	return infos, records, misfits, err
}

// Offering are the cell's healthy hosts, which alone take a placement: in service and Ready
// (inServiceHosts), with nothing to let go of first (lettingGo), and with an allocation record
// that takes one (FromRecords), whose capacity and usage each has. The host scheduler
// places on them, and the broker reports their room to central. What only some placements
// need, a plugin or a provider, is not looked at here.
func Offering(ctx context.Context, c client.Reader, hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, records map[string]*runtimev1alpha1.HostAllocation, renewed func(*coordinationv1.Lease) bool) ([]HostInfo, error) {
	infos, _, err := offering(ctx, c, hosts, leases, records, renewed)
	return slices.DeleteFunc(infos, func(h HostInfo) bool { return h.NotReady }), err
}

func offering(ctx context.Context, c client.Reader, hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, records map[string]*runtimev1alpha1.HostAllocation, renewed func(*coordinationv1.Lease) bool, own ...types.UID) ([]HostInfo, []HostMisfit, error) {
	inService, busy, err := withoutLettingGo(ctx, c, inServiceHosts(hosts, leases, renewed), hosts)
	if err != nil {
		return nil, nil, err
	}
	roomy, misfits := FromRecords(inService, records, own...)
	return roomy, append(misfits, busy...), nil
}

// unsettled is how long to wait before saying that no host takes the execution inst, 0 for
// not at all. Its cell gives the Machine back to central on that word, so it is not said
// while what the scheduler knows is not settled:
//   - a host's record or Host refused the place although the cache showed room (refused);
//   - one of hosts still has the room of an earlier run of the Machine that is gone;
//   - a host's Lease was found, but not seen renewed yet, as after a start: whether that
//     host is alive shows within the Lease's duration.
//
// Any other instance waits in its cell whatever is said.
func (r *Reconciler) unsettled(ctx context.Context, inst *runtimev1alpha1.MachineInstance, hosts []HostInfo, records map[string]*runtimev1alpha1.HostAllocation, refused bool) (time.Duration, error) {
	if inst.Spec.AssignmentRef == nil {
		return 0, nil
	}
	if refused {
		return settleWait, nil
	}
	for _, h := range hosts {
		for _, e := range records[h.Name].Spec.Entries {
			if e.MachineUID != inst.Spec.MachineRef.UID || e.InstanceUID == inst.UID {
				continue
			}
			of := &runtimev1alpha1.MachineInstance{}
			err := r.reader().Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, of)
			if client.IgnoreNotFound(err) != nil {
				return 0, fmt.Errorf("reading an earlier run of the machine: %w", err)
			}
			if err != nil || of.UID != e.InstanceUID {
				return settleWait, nil
			}
		}
	}
	all, leases := &runtimev1alpha1.HostList{}, &coordinationv1.LeaseList{}
	if err := r.List(ctx, all); err != nil {
		return 0, fmt.Errorf("listing hosts: %w", err)
	}
	if err := r.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return 0, fmt.Errorf("listing host leases: %w", err)
	}
	var wait time.Duration
	now := r.now()
	for i := range all.Items {
		h := &all.Items[i]
		at := slices.IndexFunc(leases.Items, func(l coordinationv1.Lease) bool { return l.Name == h.Name })
		if at < 0 || hosteligibility.Lost(h) || h.Spec.Drain {
			continue
		}
		lease := hostlease.Of(h.UID, &leases.Items[at])
		if lease == nil || r.leases.Renewed(lease, now) {
			continue
		}
		// A renewal brings the instance back at once; that there is none makes no event.
		if expiry, ok := r.leases.Expiry(lease, now); ok && expiry.After(now) {
			wait = max(wait, expiry.Sub(now))
		}
	}
	return wait, nil
}

// restoring: the cell's etcd was restored, and an admin has not ended the procedure yet
// (docs/operations.md). Until then an execution without a host may run on one all the
// same: it was bound after the backup. So its cell cannot say that it never ran, which
// giving the Machine back does.
func restoring(cfg runtimev1alpha1.CellConfigurationSpec, records map[string]*runtimev1alpha1.HostAllocation) bool {
	return cfg.Restore != nil || slices.ContainsFunc(slices.Collect(maps.Values(records)), func(rec *runtimev1alpha1.HostAllocation) bool { return rec.Spec.RestorePending })
}

// PluginUsageOf is, per host, the NIC slots its record holds per plugin:
// its entries' and its foreign usage, without the entries of the instance held.
func PluginUsageOf(records map[string]*runtimev1alpha1.HostAllocation, held types.UID) map[string]map[string]int64 {
	used := map[string]map[string]int64{}
	for name, rec := range records {
		u := map[string]int64{}
		for p, n := range rec.Spec.ForeignUsage.NICs {
			u[p] += n
		}
		for _, e := range rec.Spec.Entries {
			if held != "" && e.InstanceUID == held {
				continue
			}
			for _, f := range e.Interfaces {
				u[f.Plugin]++
			}
		}
		used[name] = u
	}
	return used
}

// bind applies inst's binding to host: spec.hostRef and the host label,
// guarded by inst's UID and the resourceVersion read, so a binding never
// replaces another one a stale read did not show: spec.hostRef changes only
// from unset to a host (bind) and from a host to unset (unbind), never from
// one host to another (the binding invariant, plan B, Deviations, Phase 4).
// The cell admits it only while the host still works under that generation.
// The same write holds inst for the host with the computelet's finalizer: a
// bound instance ends only once its host let go, also of what it never took (see
// hostLabel), and the host sees the grants through it. One that only holds a place has
// no grant: letGoPlace takes its hold off again.
// The broker's spec apply never includes hostRef (InstanceReplica clears
// it: central refuses one, and placement is this scheduler's alone), so the
// two field managers never conflict over it.
func (r *Reconciler) bind(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) error {
	binding := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host.Name}).
		WithFinalizers(runtimev1alpha1.FinalizerComputelet).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host.Name).WithUID(host.UID).WithGeneration(host.Generation)))
	if err := r.Apply(ctx, binding, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance to host %s (%s, generation %s): %w", host.Name, host.UID, host.Generation, err)
	}
	// A first binding bumps metadata.generation; stamp the condition with
	// the generation the apiserver actually assigned.
	if binding.Generation != nil {
		inst.Generation = *binding.Generation
	}
	return nil
}

// ownedGrants returns the grant copies inst controls (controller owner
// reference to its UID), as reader lists them in inst's namespace.
func ownedGrants(ctx context.Context, reader client.Reader, inst *runtimev1alpha1.MachineInstance) ([]client.Object, error) {
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := reader.List(ctx, nets, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing network attachment copies: %w", err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, vols, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing volume attachment copies: %w", err)
	}
	var owned []client.Object
	for i := range nets.Items {
		if controlledBy(&nets.Items[i], inst.UID) {
			owned = append(owned, &nets.Items[i])
		}
	}
	for i := range vols.Items {
		if controlledBy(&vols.Items[i], inst.UID) {
			owned = append(owned, &vols.Items[i])
		}
	}
	return owned, nil
}

// controlledBy: obj's controller is the MachineInstance with uid.
func controlledBy(obj metav1.Object, uid types.UID) bool {
	c := metav1.GetControllerOfNoCopy(obj)
	return c != nil && c.Kind == "MachineInstance" && c.APIVersion == runtimev1alpha1.SchemeGroupVersion.String() && c.UID == uid
}

// hostLabel is the binding controller's apply on grant g: the host label set
// to host's name and the host-uid annotation to its UID, in one write,
// guarded by g's UID. A volume grant is held for the host in the same write, with
// the computelet's finalizer: its backend may wait for that host's word that it
// let go, also if the host never staged it (M5 contracts, 13.13.4).
func hostLabel(g client.Object, host runtimev1alpha1.HostReference) runtime.ApplyConfiguration {
	labels := map[string]string{runtimev1alpha1.LabelHost: host.Name}
	annotations := map[string]string{runtimev1alpha1.AnnotationHostUID: string(host.UID)}
	switch g.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		return runtimeac.NetworkAttachment(g.GetName(), g.GetNamespace()).WithUID(g.GetUID()).WithLabels(labels).WithAnnotations(annotations)
	default:
		return runtimeac.VolumeAttachment(g.GetName(), g.GetNamespace()).WithUID(g.GetUID()).WithLabels(labels).WithAnnotations(annotations).
			WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	}
}

// removal is a merge patch that removes the host label and, for an
// instance, spec.hostRef, for a grant copy the host-uid annotation, whoever owns them (cell-apiserver spec §4.2: a
// removal by apply omission would leave a field another manager co-owns).
// It carries the object's UID and resourceVersion rv, so it conflicts with
// any change since rv, a replacement included.
func removal(uid types.UID, rv string, instance bool) client.Patch {
	body := map[string]any{"metadata": map[string]any{
		"uid": uid, "resourceVersion": rv,
		"labels": map[string]any{runtimev1alpha1.LabelHost: nil},
	}}
	if instance {
		body["spec"] = map[string]any{"hostRef": nil}
	} else {
		body["metadata"].(map[string]any)["annotations"] = map[string]any{runtimev1alpha1.AnnotationHostUID: nil}
	}
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err) // a map of strings and nils
	}
	return client.RawPatch(types.MergePatchType, raw)
}

// labelGrants labels every grant copy inst controls with host, its Bound
// binding (spec §4.4 step 3), as the cache shows them, a network grant copy
// only once it holds its NIC slot (slots, design §4.16 step 3); a copy the cache does
// not show yet enqueues inst once it does (grantToInstance). It labels only
// while inst, read past the cache, is bound to host and neither rejected nor
// being deleted: a label is set only while its owner is bound to that host
// (the binding invariant, plan B, Deviations, Phase 4). The read cannot race
// an unbind: only this reconciler unbinds, and never for the same instance
// at once.
func (r *Reconciler) labelGrants(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference, slots sets.Set[string]) error {
	fresh := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(inst), fresh); err != nil {
		return client.IgnoreNotFound(err)
	}
	if fresh.UID != inst.UID || fresh.Spec.HostRef == nil || *fresh.Spec.HostRef != host || Rejected(fresh) || !fresh.DeletionTimestamp.IsZero() {
		return nil
	}
	grants, err := ownedGrants(ctx, r.Client, inst)
	if err != nil {
		return err
	}
	for _, g := range grants {
		if g.GetLabels()[runtimev1alpha1.LabelHost] == host.Name && g.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] == string(host.UID) {
			continue
		}
		if _, ok := g.(*runtimev1alpha1.VolumeAttachment); ok && (!g.GetDeletionTimestamp().IsZero() || !namesVolume(fresh, g.GetName())) {
			// One being deleted takes no finalizer any more, and so no host.
			// One that inst does not name yet would look like one that was
			// taken from it, and its host would let go of it for good. The
			// change of inst brings the next pass.
			continue
		}
		if na, ok := g.(*runtimev1alpha1.NetworkAttachment); ok && !slots.Has(na.Name) {
			// No NIC slot yet (G-label refuses it): growNICs first.
			continue
		}
		if err := r.Apply(ctx, hostLabel(g, host), client.FieldOwner(BindingFieldManager), client.ForceOwnership); ignoreGone(err) != nil {
			return fmt.Errorf("labelling grant copy %s with host %s (%s): %w", g.GetName(), host.Name, host.UID, err)
		}
	}
	return nil
}

// namesVolume reports whether inst has a volume of the grant copy called name.
func namesVolume(inst *runtimev1alpha1.MachineInstance, name string) bool {
	return slices.ContainsFunc(inst.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.AttachmentName == name })
}

// letGoPlace drops the hold that came with the binding from inst, which is being
// deleted, if it still only holds a place. Its host never took anything for it and
// has nothing to let go of, so inst does not wait for that host, which may be Lost.
func (r *Reconciler) letGoPlace(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	if inst.Spec.Reservation == nil || !binding.Holds(inst) {
		return nil
	}
	if err := applyutil.DropFinalizer(ctx, r.Client, r.reader(), inst, runtimev1alpha1.FinalizerComputelet); err != nil {
		return fmt.Errorf("letting go of the place of %s: %w", inst.Name, err)
	}
	return nil
}

// letGoOrphans drops the hold from every volume grant copy of the instance name
// that is held for a host although its owner, another than the instance current,
// is gone. The label that puts the hold on may commit after that instance's host
// released everything it saw and let the instance go (hostLabel): the host sees
// the copy only through its instance, and never lets go of it.
//
// This says nothing to the backend: if a host was authorized for the copy, the
// backend goes on waiting for that host's statement. None was: the binding, which
// goes before the authorization, is recorded only while the instance of a held copy
// is bound (the broker's volumeBinding, celllifecycle's bindable for an execution).
func (r *Reconciler) letGoOrphans(ctx context.Context, name types.NamespacedName, current types.UID) error {
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(name.Namespace)); err != nil {
		return fmt.Errorf("listing volume attachment copies: %w", err)
	}
	for i := range vols.Items {
		va := &vols.Items[i]
		if va.Spec.InstanceName != name.Name || !binding.Holds(va) || controlledBy(va, current) {
			continue
		}
		live := &runtimev1alpha1.MachineInstance{}
		if err := r.reader().Get(ctx, name, live); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("reading the instance %s of volume grant copy %s: %w", name.Name, va.Name, err)
		} else if err == nil && controlledBy(va, live.UID) {
			continue // the cache is behind; its event brings the next pass
		}
		if err := applyutil.DropFinalizer(ctx, r.Client, r.reader(), va, runtimev1alpha1.FinalizerComputelet); err != nil {
			return fmt.Errorf("letting go of volume grant copy %s, whose instance is gone: %w", va.Name, err)
		}
		logf.FromContext(ctx).Info("let go of a volume grant copy whose instance is gone", "grant", va.Name, "host", va.Labels[runtimev1alpha1.LabelHost])
	}
	return nil
}

// takeBack moves a rejected instance's binding from Released to Unbound
// (cell-apiserver spec §4.4). It reads the instance and the grant copies it
// controls past the cache and does nothing unless the instance as read is
// rejected by its host, not being deleted, and no computelet finalizer
// remains on it or any of the copies: the release that drops the last one
// enqueues the instance again (For, grantToInstance). Then it sends every
// checked copy, labelled or not, a patch that removes its host label and
// carries the copy's resourceVersion as read (on an unlabelled copy a
// no-op that still checks it; see removal), and only then records the
// rejecting host and unbinds, both guarded by the instance's
// resourceVersion (see unbind). A hold committed after the read changes its
// object's resourceVersion, so the write conflicts and nothing is rebound
// while the hold exists: the takeback never relies on a read alone. A
// conflict ends the takeback without an error: the change behind it
// enqueues the instance again.
//
// The label only keeps a copy in its host's selected lists and watches;
// a host's access to a copy comes from the owner instance's hostRef and
// UID (spec §4.5, §10a), which the unbind takes away.
func (r *Reconciler) takeBack(ctx context.Context, key types.NamespacedName) error {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, key, inst); err != nil {
		return client.IgnoreNotFound(err)
	}
	grants, err := ownedGrants(ctx, r.reader(), inst)
	if err != nil {
		return err
	}
	held := binding.Holds(inst) || slices.ContainsFunc(grants, func(g client.Object) bool { return binding.Holds(g) })
	if f := binding.Of(inst, held); f.State() != binding.Released || !f.Rejected || f.Deleting {
		// Only a rejection is taken back; a deleting instance keeps its
		// binding until it is gone.
		return nil
	}
	for _, g := range grants {
		err := r.Patch(ctx, g, removal(g.GetUID(), g.GetResourceVersion(), false), client.FieldOwner(BindingFieldManager))
		switch {
		case apierrors.IsNotFound(err):
		case apierrors.IsConflict(err):
			logf.FromContext(ctx).V(1).Info("a checked grant copy changed before the takeback's write", "grant", g.GetName())
			return nil
		case err != nil:
			return fmt.Errorf("unlabelling grant copy %s: %w", g.GetName(), err)
		}
	}
	err = r.unbind(ctx, inst)
	if apierrors.IsConflict(err) {
		logf.FromContext(ctx).V(1).Info("the instance changed before the takeback's write", "err", err)
		return nil
	}
	return ignoreGone(err)
}

// reader reads past the cache.
func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// RejectedFieldManager is the field manager under which the host scheduler
// records the hosts that rejected an instance (AnnotationRejectedHosts). A
// manager of its own keeps a binding's apply under FieldManager, which
// leaves the annotation out, from removing it.
const RejectedFieldManager = "ectobase-hostscheduler-rejected"

// unbind takes back inst's binding to the host that rejected it for want of
// room (terminated-recovery spec §3; see Rejected). It first records that
// host in AnnotationRejectedHosts (under RejectedFieldManager, guarded by
// inst's UID and the resourceVersion read, so a copy changed since stays as
// it is), which then lists every host that rejected it, none of which binds
// it again (see Eligible); the record is durable before the binding goes.
// Then a patch removes spec.hostRef and the host label, whoever co-owns them
// (see removal), guarded by the resourceVersion the record left, and its
// entry is released from the record (release). This is the one exception to
// sticky bindings: the rejecting host never created the machine, and its
// computelet released what it acquired before it let go of the copy.
func (r *Reconciler) unbind(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	host := inst.Spec.HostRef.Name
	hosts := RejectedHosts(inst)
	hosts.Insert(host)
	record := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithAnnotations(map[string]string{runtimev1alpha1.AnnotationRejectedHosts: strings.Join(sets.List(hosts), ",")})
	if err := r.Apply(ctx, record, client.FieldOwner(RejectedFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("recording that host %s rejected the instance: %w", host, err)
	}
	if record.ResourceVersion == nil {
		return fmt.Errorf("recording that host %s rejected the instance: no resourceVersion came back", host)
	}
	if err := r.Patch(ctx, inst.DeepCopy(), removal(inst.UID, *record.ResourceVersion, true), client.FieldOwner(FieldManager)); err != nil {
		return fmt.Errorf("taking back the binding of an instance host %s rejected: %w", host, err)
	}
	// Unbound and released, its entry goes (Remove Bound, design §4.7
	// "Unbind").
	return r.release(ctx, inst, host)
}

// release removes inst's entry from host's record, read uncached,
// conditional on its revision; a conflict reads it again.
func (r *Reconciler) release(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host string) error {
	defer r.Records.Lock(host)()
	for range placeAttempts {
		rec := &runtimev1alpha1.HostAllocation{}
		if err := r.reader().Get(ctx, client.ObjectKey{Name: host}, rec); err != nil {
			return client.IgnoreNotFound(err)
		}
		n := len(rec.Spec.Entries)
		rec.Spec.Entries = slices.DeleteFunc(rec.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool {
			return e.InstanceUID == inst.UID && e.Epoch == inst.Spec.Epoch
		})
		if len(rec.Spec.Entries) == n {
			return nil
		}
		err := r.Update(ctx, rec, client.FieldOwner(FieldManager))
		if !apierrors.IsConflict(err) {
			return ignoreGone(err)
		}
	}
	return nil
}

// config reads the cell's configuration; without a Config, none.
func (r *Reconciler) config(ctx context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
	if r.Config == nil {
		return runtimev1alpha1.CellConfigurationSpec{}, errors.New("the host scheduler has no configuration reader")
	}
	return r.Config(ctx)
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// setHostScheduled applies the HostScheduled condition. It writes nothing when
// the condition, its ObservedGeneration included, is unchanged, and keeps
// lastTransitionTime unless the status flips.
func (r *Reconciler) setHostScheduled(ctx context.Context, inst *runtimev1alpha1.MachineInstance, status metav1.ConditionStatus, reason, message string) error {
	transition := metav1.Now()
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil && c.Status == status {
		if c.Reason == reason && c.Message == message && c.ObservedGeneration == inst.Generation {
			return nil
		}
		transition = c.LastTransitionTime
	}
	condition := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionHostScheduled).
		WithStatus(status).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(inst.Generation).
		WithLastTransitionTime(transition)
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionHostScheduled, err))
	}
	return nil
}

// ignoreGone drops the errors of an apply whose object was deleted after it
// was read: the UID precondition makes the apiserver answer 409 Conflict (or
// 404) instead of creating an orphan.
func ignoreGone(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

// unbound returns a request for every instance of the cell that a host
// with room could take now: placed, unbound, not terminating, and with
// every grant copy Ready (see Bindable). They are what a change that may
// make room wakes up.
func (r *Reconciler) unbound(ctx context.Context) []reconcile.Request {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range instances.Items {
		inst := &instances.Items[i]
		if inst.Spec.CellRef == nil || inst.Spec.HostRef != nil || !inst.DeletionTimestamp.IsZero() {
			continue
		}
		nets, vols, err := r.grants(ctx, inst)
		if err != nil || !Bindable(inst, nets, vols) {
			// An instance waiting for grants is woken by its grant copies.
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
	}
	return reqs
}

// SetupWithManager registers the host scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Config == nil {
		return errors.New("no configuration reader (Config)")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	grantToInstance := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		var instance string
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			instance = g.Spec.InstanceName
		case *runtimev1alpha1.VolumeAttachment:
			instance = g.Spec.InstanceName
		}
		if instance == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: instance}}}
	})

	// A change that may make room wakes the cell's instances waiting for
	// room: a Host added, changed or removed, a Lease going live, a record
	// changing, an instance deleted, a provider's report changing, or a
	// change of the cell's configuration (created at last).
	waiting := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return r.unbound(ctx)
	})

	// Only a Lease going live makes room: a renewal seen to happen after the
	// one before had expired or was only found (liveness.Observer.BecameLive).
	// A heartbeat renewing a live Lease does not, nor does a Lease only
	// found (at a start), and a Lease lapsing or removed takes room away.
	asLease := func(obj client.Object) *coordinationv1.Lease {
		lease, _ := obj.(*coordinationv1.Lease)
		return lease
	}
	leaseWentLive := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetNamespace() == r.LeaseNamespace && r.leases.BecameLive(asLease(e.Object), r.now())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectNew.GetNamespace() == r.LeaseNamespace && r.leases.BecameLive(asLease(e.ObjectNew), r.now())
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	deleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("host-scheduler").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.MachineInstance{}, handler.EnqueueRequestsFromMapFunc(placedExecutions)).
		Watches(&runtimev1alpha1.Host{}, waiting).
		Watches(&coordinationv1.Lease{}, waiting, builder.WithPredicates(leaseWentLive)).
		Watches(&runtimev1alpha1.MachineInstance{}, waiting, builder.WithPredicates(deleted)).
		Watches(&runtimev1alpha1.CellConfiguration{}, waiting).
		// A record that changes (cleared, released, its capacity) may make
		// room on its host.
		Watches(&runtimev1alpha1.HostAllocation{}, waiting).
		// A report that changes may make its host eligible again.
		Watches(&runtimev1alpha1.HostProviderStatus{}, waiting).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r.tracked())
}

// The writes AfterWrite reports.
const (
	StepReserve = "reserve"
	StepBind    = "bind"
)

// afterWrite reports a write of step the cell answered 2xx to AfterWrite.
func (r *Reconciler) afterWrite(step string) {
	if r.AfterWrite != nil {
		r.AfterWrite(step)
	}
}
