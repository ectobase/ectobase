// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/progress"
)

// AllocationReconciler keeps each Host's allocation record (cell
// allocation and fencing design §4.14, §4.15, §4.21), one host name at a
// time:
//
//   - for a Host without a record it creates one for the Host's current
//     incarnation, quarantined (InventoryPending, or MissingRecord while
//     instances are bound to the incarnation) under a fresh nonce, behind
//     the restore barrier while the cell restores, with the Host's
//     capacity and its inventory's foreign usage, and a lost-host
//     quarantine at least the cell's while an earlier incarnation of the
//     name still has bindings;
//   - for a current record it writes, in one update conditional on the
//     record's revision, the Host's capacity and foreign usage, the Host's
//     quarantine mirrored into lostQuarantineUntil (never lowered), and
//     the clear of an inventory quarantine once the evidence holds (the
//     liveness note of the review of B7.4b (1–9): one write, so a clear
//     never waits on a capacity write of its own), never on a
//     restorePending record, whose quarantine only the admin's restore
//     clear ends;
//   - for a retired record (its Host gone, or recreated) it voids the
//     Reserved entries, removes the Bound ones once their copies are
//     released, and deletes the record once it is empty and its lost-host
//     quarantine has passed; the next reconcile creates the replacement.
//
// Every read it decides on is uncached, every write carries the fencing
// token of the client it is given, and admission (allocadmission) checks
// each write again: a refusal is retried, never routed around.
type AllocationReconciler struct {
	client.Client
	// APIReader reads past the cache; nil means Client.
	APIReader client.Reader
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Config reads the cell's configuration (cellconfig.Reader.Get).
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Nonce returns a new quarantine nonce; nil means a random UUID.
	Nonce func() string
	// Tracker, when set, records every Reconcile in flight for the
	// process's progress Lease.
	Tracker *progress.Tracker
	// Records, when set, serializes its pass over a host's record with the
	// Reconciler's writes of it (RecordLocks).
	Records *RecordLocks

	mu sync.Mutex
	// final is, per host name, the last object of a Host incarnation whose
	// deletion this process saw with the object (a DELETED event, not a
	// tombstone of unknown state): what establishes a retired record's
	// lost-host quarantine (§4.21).
	final map[string]*runtimev1alpha1.Host
}

// Reconcile keeps the record of the Host named req.Name.
func (r *AllocationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cfg, err := r.Config(ctx)
	if errors.Is(err, cellconfig.ErrMissing) {
		return ctrl.Result{RequeueAfter: cellconfig.Retry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	defer r.Records.Lock(req.Name)()
	h := &runtimev1alpha1.Host{}
	if err := r.reader().Get(ctx, client.ObjectKey{Name: req.Name}, h); apierrors.IsNotFound(err) {
		h = nil
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading host %s: %w", req.Name, err)
	}
	rec := &runtimev1alpha1.HostAllocation{}
	if err := r.reader().Get(ctx, client.ObjectKey{Name: req.Name}, rec); apierrors.IsNotFound(err) {
		rec = nil
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("reading the allocation record of host %s: %w", req.Name, err)
	}
	switch {
	case rec != nil && (h == nil || h.UID != rec.Spec.HostUID):
		return r.retire(ctx, rec, h != nil, cfg)
	case h == nil:
		return ctrl.Result{}, nil
	case rec == nil:
		return ctrl.Result{}, r.create(ctx, h, cfg)
	}
	return r.keep(ctx, h, rec)
}

// create creates h's record (the Create row of design §4.5).
func (r *AllocationReconciler) create(ctx context.Context, h *runtimev1alpha1.Host, cfg runtimev1alpha1.CellConfigurationSpec) error {
	current, other, err := r.bindings(ctx, h.Name, h.UID)
	if err != nil {
		return err
	}
	now := r.now()
	q := &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending,
		Message: "a new record waits for an inventory of its incarnation", Since: metav1.NewTime(now), InventoryNonce: r.nonce(h)}
	if current > 0 {
		q.Reason, q.Message = runtimev1alpha1.QuarantineMissingRecord, fmt.Sprintf("%d instances were bound to the incarnation without a record", current)
	}
	rec := &runtimev1alpha1.HostAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: h.Name},
		Spec: runtimev1alpha1.HostAllocationSpec{
			HostUID:        h.UID,
			Capacity:       capacityOf(h),
			ForeignUsage:   foreignOf(h),
			Quarantine:     q,
			RestorePending: cfg.Restore != nil,
		},
	}
	rec.Spec.LostQuarantineUntil = later(nil, h.Status.QuarantineUntil)
	if other > 0 {
		// An earlier incarnation of the name still has bindings: its
		// effects may outlive it, and its own deadline is gone with its
		// record (§4.21).
		rec.Spec.LostQuarantineUntil = later(rec.Spec.LostQuarantineUntil, upToSecond(now.Add(cfg.LostHostQuarantine.Duration)))
	}
	if err := r.Create(ctx, rec, client.FieldOwner(FieldManager)); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating the allocation record of host %s: %w", h.Name, err)
	}
	return nil
}

// keep writes h's capacity, its foreign usage, its quarantine mirrored,
// and the clear of an inventory quarantine the evidence allows, into rec
// in one update conditional on rec's revision.
func (r *AllocationReconciler) keep(ctx context.Context, h *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation) (ctrl.Result, error) {
	want := rec.DeepCopy()
	want.Spec.Capacity = capacityOf(h)
	want.Spec.ForeignUsage = foreignOf(h)
	want.Spec.LostQuarantineUntil = raise(rec, h.Status.QuarantineUntil)
	entries, err := r.settle(ctx, rec)
	if err != nil {
		return ctrl.Result{}, err
	}
	want.Spec.Entries = entries
	clearing := false
	// A restorePending record's quarantine stands until the admin's restore
	// clear (design §4.17, the restore procedure's step 5), which needs it:
	// the scheduler never clears it, whatever its reasons. A reason still
	// leaves on its own evidence, never the last.
	if q := rec.Spec.Quarantine; q != nil && !rec.Spec.RestorePending {
		ok, err := r.evidence(ctx, h, q)
		if err != nil {
			return ctrl.Result{}, err
		}
		if ok && slices.ContainsFunc(q.All(), func(r runtimev1alpha1.QuarantineReason) bool { return HostClass(r).Inconsistent() }) {
			ok, err = r.consistent(ctx, h, rec)
			if err != nil {
				return ctrl.Result{}, err
			}
		}
		if ok {
			want.Spec.Quarantine, clearing = nil, true
		}
	}
	relaxing := clearing
	if !clearing {
		q, err := r.inventoryReasons(ctx, h, rec.Spec.Quarantine, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		want.Spec.Quarantine = q
		relaxing = slices.ContainsFunc(rec.Spec.Quarantine.All(), func(reason runtimev1alpha1.QuarantineReason) bool { return !q.Has(reason) })
	}
	if apiequality.Semantic.DeepEqual(want.Spec, rec.Spec) {
		return r.untilQuarantineEnds(rec), nil
	}
	err = r.Update(ctx, want, client.FieldOwner(FieldManager))
	if relaxing && apierrors.IsForbidden(err) {
		// The clear, or a reason's removal, was refused (allocation
		// consistency, or evidence the cell judges otherwise): write the
		// rest without it, reasons added included, and look again.
		logf.FromContext(ctx).Info("the cell refused the clear of the record's quarantine", "host", h.Name, "err", err.Error())
		want.Spec.Quarantine, err = r.inventoryReasons(ctx, h, rec.Spec.Quarantine, false)
		if err != nil {
			return ctrl.Result{}, err
		}
		if apiequality.Semantic.DeepEqual(want.Spec, rec.Spec) {
			return ctrl.Result{RequeueAfter: clearRetry}, nil
		}
		want.ResourceVersion = rec.ResourceVersion
		if err := r.Update(ctx, want, client.FieldOwner(FieldManager)); err != nil {
			return ctrl.Result{}, fmt.Errorf("writing the capacity of host %s: %w", h.Name, err)
		}
		return ctrl.Result{RequeueAfter: clearRetry}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("writing the allocation record of host %s: %w", h.Name, err)
	}
	return r.untilQuarantineEnds(want), nil
}

// clearRetry is how soon a refused clear is tried again without an event.
const clearRetry = 5 * time.Second

// consistent says whether host h is Consistent by the cache (design
// §4.17): every instance bound to its incarnation has a matching entry in
// rec. The scheduler proposes to clear an allocation quarantine only then,
// and never adopts: the inconsistency must have gone away (an admin's
// repair, or the unexplained instance deleted). The cell decides again,
// by quorum reads.
func (r *AllocationReconciler) consistent(ctx context.Context, h *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation) (bool, error) {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, list, client.MatchingLabels{runtimev1alpha1.LabelHost: h.Name}); err != nil {
		return false, err
	}
	instances := map[types.UID]*runtimev1alpha1.MachineInstance{}
	grants := map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment{}
	var bound []*runtimev1alpha1.MachineInstance
	for i := range list.Items {
		inst := &list.Items[i]
		instances[inst.UID] = inst
		if inst.Spec.HostRef == nil || inst.Spec.HostRef.Name != h.Name {
			continue
		}
		bound = append(bound, inst)
		for _, iface := range inst.Spec.Interfaces {
			g := &runtimev1alpha1.NetworkAttachment{}
			key := types.NamespacedName{Namespace: inst.Namespace, Name: iface.AttachmentName}
			if err := r.Get(ctx, key, g); apierrors.IsNotFound(err) {
				continue
			} else if err != nil {
				return false, err
			}
			grants[key] = g
		}
	}
	return classifyHost(h.Name, h, rec, bound, instances, grants, true).Class == ClassConsistent, nil
}

// evidence reports whether h's inventory would clear q (design §4.19):
// of the current incarnation and of the session the host Lease names,
// echoing q's nonce, complete, every machine explained, nothing foreign or
// unresolved. Admission decides again, against quorum reads; this only
// keeps the scheduler from proposing a clear that cannot pass.
func (r *AllocationReconciler) evidence(ctx context.Context, h *runtimev1alpha1.Host, q *runtimev1alpha1.AllocationQuarantine) (bool, error) {
	inv := h.Status.Inventory
	if inv == nil || inv.HostUID != h.UID || inv.AllocationNonce != q.InventoryNonce ||
		!meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete) ||
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionForeignMachines) ||
		len(inv.ForeignMachines) > 0 || inv.Explained != inv.Machines || len(inv.UnresolvedOperations) > 0 {
		return false, nil
	}
	return r.currentSession(ctx, h)
}

// currentSession says whether h's inventory is of the session h's Lease
// names for its incarnation. Admission decides again, against the Lease's
// renewal since the record was stored.
func (r *AllocationReconciler) currentSession(ctx context.Context, h *runtimev1alpha1.Host) (bool, error) {
	lease := &coordinationv1.Lease{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: r.LeaseNamespace, Name: h.Name}, lease); apierrors.IsNotFound(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("reading the Lease of host %s: %w", h.Name, err)
	}
	if hostlease.Of(h.UID, lease) == nil {
		return false, nil
	}
	_, session, _ := hostlease.Parse(*lease.Spec.HolderIdentity)
	return session == h.Status.Inventory.SessionUID, nil
}

// inventoryReasons is the quarantine q as h's inventory of its current
// incarnation calls for it, continuously (design §4.17, §4.19; the user's
// decision of 2026-12-20): a record, cleared or quarantined, is
// quarantined ForeignMachines while the inventory reports a machine
// nothing explains, UnresolvedOperations while it reports an operation of
// uncertain outcome, and JournalMissing while it reports its journal not
// verified (journalUntrusted: missing, mismatched, unreadable or
// unwritable). A reason set anew carries a new nonce, so that only
// an inventory taken after it clears it; while the same reasons hold, q is
// returned as it is (no nonce churn, so the next inventory can echo it).
// An inventory reason leaves a quarantine that stays on its own evidence:
// the current session's complete inventory echoing q's nonce, which
// explains every machine (ForeignMachines), resolves every operation
// (UnresolvedOperations), or is all InventoryPending and JournalMissing
// wait for (an inventory is complete only on a verified journal). The
// whole quarantine clears only by the clear (keep); without remove, no
// reason leaves (the cell refused a removal). Running guests are
// never touched.
func (r *AllocationReconciler) inventoryReasons(ctx context.Context, h *runtimev1alpha1.Host, q *runtimev1alpha1.AllocationQuarantine, remove bool) (*runtimev1alpha1.AllocationQuarantine, error) {
	inv := h.Status.Inventory
	if inv == nil || inv.HostUID != h.UID {
		return q, nil
	}
	foreign := len(inv.ForeignMachines) > 0 || inv.Explained != inv.Machines ||
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionForeignMachines)
	unresolved := len(inv.UnresolvedOperations) > 0
	untrusted := journalUntrusted(h)
	reasons := slices.Clone(q.All())
	if remove && q != nil && inv.AllocationNonce == q.InventoryNonce &&
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete) {
		current, err := r.currentSession(ctx, h)
		if err != nil {
			return nil, err
		}
		if current {
			reasons = slices.DeleteFunc(reasons, func(reason runtimev1alpha1.QuarantineReason) bool {
				switch reason {
				case runtimev1alpha1.QuarantineInventoryPending, runtimev1alpha1.QuarantineJournalMissing:
					return true
				case runtimev1alpha1.QuarantineForeignMachines:
					return !foreign && meta.IsStatusConditionFalse(h.Status.Conditions, runtimev1alpha1.ConditionForeignMachines)
				case runtimev1alpha1.QuarantineUnresolvedOperations:
					return !unresolved
				}
				return false
			})
		}
	}
	var added []runtimev1alpha1.QuarantineReason
	for reason, holds := range map[runtimev1alpha1.QuarantineReason]bool{
		runtimev1alpha1.QuarantineForeignMachines: foreign, runtimev1alpha1.QuarantineUnresolvedOperations: unresolved,
		runtimev1alpha1.QuarantineJournalMissing: untrusted} {
		if holds && !slices.Contains(reasons, reason) {
			added = append(added, reason)
			reasons = append(reasons, reason)
		}
	}
	switch {
	case len(reasons) == 0:
		// Every reason is satisfied: that is the clear's to decide, with
		// its foreign usage and consistency.
		return q, nil
	case len(added) == 0 && len(reasons) == len(q.All()):
		return q, nil
	}
	slices.SortFunc(reasons, func(a, b runtimev1alpha1.QuarantineReason) int {
		return slices.Index(reasonOrder, a) - slices.Index(reasonOrder, b)
	})
	out := &runtimev1alpha1.AllocationQuarantine{Reason: reasons[0], Since: metav1.NewTime(r.now()),
		Message: fmt.Sprintf("the inventory of session %s (sequence %d) reports %d machines nothing explains and %d operations of uncertain outcome",
			inv.SessionUID, inv.Sequence, len(inv.ForeignMachines), len(inv.UnresolvedOperations))}
	if untrusted {
		out.Message += "; its operation journal is not verified"
	}
	if q != nil {
		out.Since, out.InventoryNonce = q.Since, q.InventoryNonce
		if slices.Contains(reasons, q.Reason) {
			// The reason stays first.
			reasons = append([]runtimev1alpha1.QuarantineReason{q.Reason}, slices.DeleteFunc(reasons, func(x runtimev1alpha1.QuarantineReason) bool { return x == q.Reason })...)
			out.Reason = q.Reason
		}
	}
	if len(reasons) > 1 {
		out.Reasons = reasons
	}
	if len(added) > 0 {
		// Entering a reason: a new nonce, which no inventory echoes yet.
		out.Since, out.InventoryNonce = metav1.NewTime(r.now()), r.nonce(h)
	}
	return out, nil
}

// reasonOrder orders a quarantine's reasons: the one that admits the least
// first.
var reasonOrder = []runtimev1alpha1.QuarantineReason{runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineJournalMissing,
	runtimev1alpha1.QuarantineInventoryPending,
	runtimev1alpha1.QuarantineUnresolvedOperations, runtimev1alpha1.QuarantineMissingRecord, runtimev1alpha1.QuarantineMissingReservation,
	runtimev1alpha1.QuarantineEntryMismatch}

// retire releases a retired record (design §4.14): it voids each Reserved
// entry, removes each Bound entry whose copy is gone or released, and
// deletes the record once it is empty and its lost-host quarantine has
// passed. recreated says the name has a Host of another incarnation now,
// whose record the next reconcile creates.
func (r *AllocationReconciler) retire(ctx context.Context, rec *runtimev1alpha1.HostAllocation, recreated bool, cfg runtimev1alpha1.CellConfigurationSpec) (ctrl.Result, error) {
	want := rec.DeepCopy()
	active := len(rec.Spec.Entries) > 0
	if final := r.finalOf(rec.Name); final != nil && final.UID == rec.Spec.HostUID {
		// The old incarnation's final state was seen: its quarantine is
		// established.
		want.Spec.LostQuarantineUntil = raise(want, final.Status.QuarantineUntil)
	} else {
		held, err := r.held(ctx, rec)
		if err != nil {
			return ctrl.Result{}, err
		}
		if (active || held) && runtimev1alpha1.ReleasedUntil(rec) == nil {
			// It cannot be established, and the incarnation was active:
			// conservative (§4.21). Raised while it stays active, by the
			// minute, so it ends a full quarantine after the last sign of
			// work. Not once a cell admin released it: the release says
			// the incarnation's effects are fenced, and nothing of the
			// retired incarnation is lost anew.
			floor := r.now().Add(cfg.LostHostQuarantine.Duration)
			if u := want.Spec.LostQuarantineUntil; u == nil || u.Add(time.Minute).Before(floor) {
				want.Spec.LostQuarantineUntil = upToSecond(floor)
			}
		}
	}
	entries := want.Spec.Entries[:0:0]
	for _, e := range want.Spec.Entries {
		keep, err := r.release(ctx, rec, &e)
		if err != nil {
			return ctrl.Result{}, err
		}
		if keep {
			entries = append(entries, e)
		}
	}
	want.Spec.Entries = entries
	if !apiequality.Semantic.DeepEqual(want.Spec, rec.Spec) {
		if err := r.Update(ctx, want, client.FieldOwner(FieldManager)); err != nil {
			return ctrl.Result{}, fmt.Errorf("releasing the retired allocation record of host %s: %w", rec.Name, err)
		}
	}
	if len(want.Spec.Entries) > 0 {
		// The forced release of each held copy enqueues the record again.
		return ctrl.Result{}, nil
	}
	if res := r.untilQuarantineEnds(want); res.RequeueAfter > 0 {
		return res, nil
	}
	err := r.Delete(ctx, want, client.Preconditions{UID: &want.UID, ResourceVersion: &want.ResourceVersion})
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("deleting the retired allocation record of host %s: %w", rec.Name, err)
	}
	r.forget(rec.Name, rec.Spec.HostUID)
	if recreated {
		// The name's next incarnation gets its record now.
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	}
	return ctrl.Result{}, nil
}

// release decides one entry of a retired record: false removes it. A
// Reserved entry is voided: its instance's HostScheduled turns
// False/ReservationVoided, conditional on the reserved revision, which
// moves the revision past it (Remove Reserved); one whose instance did get
// bound to the incarnation is confirmed first. A Bound entry is removed
// once its instance is gone or carries no computelet finalizer (Remove
// Bound, retired clause): the controller manager's forced release.
func (r *AllocationReconciler) release(ctx context.Context, rec *runtimev1alpha1.HostAllocation, e *runtimev1alpha1.AllocationEntry) (bool, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	err := r.reader().Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, inst)
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return true, fmt.Errorf("reading instance %s/%s: %w", e.Instance.Namespace, e.Instance.Name, err)
	case inst.UID != e.InstanceUID:
		return false, nil
	}
	bound := inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == rec.Name && inst.Spec.HostRef.UID == rec.Spec.HostUID
	if e.State == runtimev1alpha1.AllocationReserved {
		switch {
		case bound:
			e.State = runtimev1alpha1.AllocationBound // confirmed; released as Bound
		case inst.ResourceVersion != e.InstanceResourceVersion:
			return false, nil
		default:
			return false, r.void(ctx, inst, e.InstanceResourceVersion, rec.Name)
		}
	}
	return slices.Contains(inst.Finalizers, runtimev1alpha1.FinalizerComputelet), nil
}

// void writes inst's HostScheduled=False/ReservationVoided, conditional on
// its revision rv: the reservation on host's retired incarnation is gone,
// and the instance is placed again.
func (r *AllocationReconciler) void(ctx context.Context, inst *runtimev1alpha1.MachineInstance, rv, host string) error {
	cond := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionHostScheduled).
		WithStatus(metav1.ConditionFalse).
		WithReason(runtimev1alpha1.ReasonReservationVoided).
		WithMessage("the reservation on host " + host + " was voided: that incarnation of the host is gone").
		WithObservedGeneration(inst.Generation).
		WithLastTransitionTime(metav1.Now())
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithResourceVersion(rv).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(cond))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("voiding the reservation of instance %s/%s: %w", inst.Namespace, inst.Name, err)
	}
	return nil
}

// held reports whether a copy bound to rec's incarnation still carries the
// computelet's finalizer: the incarnation still had work.
func (r *AllocationReconciler) held(ctx context.Context, rec *runtimev1alpha1.HostAllocation) (bool, error) {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.reader().List(ctx, list, client.MatchingLabels{runtimev1alpha1.LabelHost: rec.Name}); err != nil {
		return false, fmt.Errorf("listing the instances bound to host %s: %w", rec.Name, err)
	}
	return slices.ContainsFunc(list.Items, func(inst runtimev1alpha1.MachineInstance) bool {
		ref := inst.Spec.HostRef
		return ref != nil && ref.UID == rec.Spec.HostUID && slices.Contains(inst.Finalizers, runtimev1alpha1.FinalizerComputelet)
	}), nil
}

// bindings counts the instances bound to the incarnation {host, uid}
// (current) and to another incarnation of host (other).
func (r *AllocationReconciler) bindings(ctx context.Context, host string, uid types.UID) (current, other int, err error) {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.reader().List(ctx, list, client.MatchingLabels{runtimev1alpha1.LabelHost: host}); err != nil {
		return 0, 0, fmt.Errorf("listing the instances bound to host %s: %w", host, err)
	}
	for i := range list.Items {
		switch ref := list.Items[i].Spec.HostRef; {
		case ref == nil || ref.Name != host:
		case ref.UID == uid:
			current++
		default:
			other++
		}
	}
	return current, other, nil
}

// untilQuarantineEnds asks to look at rec again when its lost-host
// quarantine ends, if it runs.
func (r *AllocationReconciler) untilQuarantineEnds(rec *runtimev1alpha1.HostAllocation) ctrl.Result {
	if u := rec.Spec.LostQuarantineUntil; u != nil {
		if d := u.Sub(r.now()); d > 0 {
			return ctrl.Result{RequeueAfter: d + time.Second}
		}
	}
	return ctrl.Result{}
}

// capacityOf is h's reported capacity at its revision (design §4.15): cpu,
// memory, each finite network plugin's slots (0 none) and the unlimited ones.
// A plugin that fails its check keeps its slots: the NICs on it stay, and
// NetworkFit alone places no new one there.
func capacityOf(h *runtimev1alpha1.Host) runtimev1alpha1.AllocationCapacity {
	c := runtimev1alpha1.AllocationCapacity{
		CPU:                 h.Spec.Resources.Cpu().DeepCopy(),
		Memory:              h.Spec.Resources.Memory().DeepCopy(),
		NICs:                map[string]int64{},
		HostResourceVersion: h.ResourceVersion,
	}
	for _, p := range h.Status.NetworkPlugins {
		if p.Unlimited {
			c.UnlimitedNICs = append(c.UnlimitedNICs, p.Name)
			continue
		}
		c.NICs[p.Name] = p.Capacity
	}
	slices.Sort(c.UnlimitedNICs)
	return c
}

// foreignOf is the foreign usage h's current inventory reports (T2): its
// leftover network attachments per plugin, and the report that says so. An
// inventory of another incarnation is none.
func foreignOf(h *runtimev1alpha1.Host) runtimev1alpha1.ForeignUsage {
	out := runtimev1alpha1.ForeignUsage{}
	inv := h.Status.Inventory
	if inv == nil || inv.HostUID != h.UID {
		return out
	}
	out.InventorySession, out.InventorySequence = inv.SessionUID, inv.Sequence
	for _, f := range inv.ForeignAttachments {
		if f.Kind == "Network" {
			if out.NICs == nil {
				out.NICs = map[string]int64{}
			}
			out.NICs[f.Plugin]++
		}
	}
	return out
}

// later is the later of a and b, nil if both are.
func later(a, b *metav1.Time) *metav1.Time {
	switch {
	case b == nil:
		return a
	case a == nil || a.Before(b):
		return b.DeepCopy()
	}
	return a
}

// raise is rec's lost-host quarantine raised to deadline, unless a cell
// admin's release already lowered a deadline as late (the annotation the
// server records): a release stays released, and only a later deadline,
// a new loss, quarantines the name again.
func raise(rec *runtimev1alpha1.HostAllocation, deadline *metav1.Time) *metav1.Time {
	if released := runtimev1alpha1.ReleasedUntil(rec); released != nil && deadline != nil && !deadline.After(released.Time) {
		return rec.Spec.LostQuarantineUntil
	}
	return later(rec.Spec.LostQuarantineUntil, deadline)
}

// upToSecond is t rounded up to a second, the precision the API stores: a
// quarantine never ends before t, and admission, which allows only for the
// clock skew, never finds it too short.
func upToSecond(t time.Time) *metav1.Time {
	if s := t.Truncate(time.Second); s.Before(t) {
		t = s.Add(time.Second)
	}
	return &metav1.Time{Time: t}
}

// nonce returns a new quarantine nonce, never the one h's inventory echoes
// already (review I1).
func (r *AllocationReconciler) nonce(h *runtimev1alpha1.Host) string {
	for {
		n := string(uuid.NewUUID())
		if r.Nonce != nil {
			n = r.Nonce()
		}
		if h.Status.Inventory == nil || h.Status.Inventory.AllocationNonce != n {
			return n
		}
	}
}

func (r *AllocationReconciler) finalOf(name string) *runtimev1alpha1.Host {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.final[name]
}

// forget drops the final object of incarnation uid of host name once its
// record is gone.
func (r *AllocationReconciler) forget(name string, uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if f := r.final[name]; f != nil && f.UID == uid {
		delete(r.final, name)
	}
}

func (r *AllocationReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *AllocationReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the reconciler with a single worker, on the
// records, the Hosts (whose final objects it keeps), the instances bound
// to a host (their release lets a retired record go) and the hosts'
// Leases (the session an inventory must be of).
func (r *AllocationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Config == nil {
		return errors.New("no configuration reader (Config)")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	byInstance := func(ctx context.Context, inst *runtimev1alpha1.MachineInstance) []reconcile.Request {
		var reqs []reconcile.Request
		// The records holding an entry of it: an unbound instance's
		// reservation goes with it.
		recs := &runtimev1alpha1.HostAllocationList{}
		if err := r.List(ctx, recs); err == nil {
			for i := range recs.Items {
				if slices.ContainsFunc(recs.Items[i].Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return e.InstanceUID == inst.UID }) {
					reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: recs.Items[i].Name}})
				}
			}
		}
		if h := inst.Labels[runtimev1alpha1.LabelHost]; h != "" {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: h}})
		}
		if ref := inst.Spec.HostRef; ref != nil && ref.Name != inst.Labels[runtimev1alpha1.LabelHost] {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: ref.Name}})
		}
		return reqs
	}
	byHost := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok {
			return byInstance(ctx, inst)
		}
		return nil
	})
	// A grant copy's label, finalizer or deletion may free its NIC slot
	// (NIC shrink, design §4.16): the records of its owner instance look again.
	byGrant := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		owner := metav1.GetControllerOfNoCopy(obj)
		if owner == nil || owner.Kind != "MachineInstance" {
			return nil
		}
		inst := &runtimev1alpha1.MachineInstance{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: owner.Name}, inst); err != nil {
			// Gone: its entries go on its own deletion event.
			return nil
		}
		return byInstance(ctx, inst)
	})
	byLease := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if obj.GetNamespace() != r.LeaseNamespace {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: obj.GetName()}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("host-allocation").
		For(&runtimev1alpha1.HostAllocation{}).
		Watches(&runtimev1alpha1.Host{}, &hostEvents{r: r}).
		Watches(&runtimev1alpha1.MachineInstance{}, byHost).
		Watches(&runtimev1alpha1.NetworkAttachment{}, byGrant).
		Watches(&coordinationv1.Lease{}, byLease).
		Watches(&runtimev1alpha1.CellConfiguration{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			return r.everyHost(ctx)
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r.tracked())
}

// everyHost is a request per Host and per record.
func (r *AllocationReconciler) everyHost(ctx context.Context) []reconcile.Request {
	seen := map[string]bool{}
	hosts := &runtimev1alpha1.HostList{}
	recs := &runtimev1alpha1.HostAllocationList{}
	if err := r.List(ctx, hosts); err == nil {
		for i := range hosts.Items {
			seen[hosts.Items[i].Name] = true
		}
	}
	if err := r.List(ctx, recs); err == nil {
		for i := range recs.Items {
			seen[recs.Items[i].Name] = true
		}
	}
	var reqs []reconcile.Request
	for n := range seen {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: n}})
	}
	return reqs
}

// tracked is r, its every Reconcile recorded in r.Tracker if set.
func (r *AllocationReconciler) tracked() reconcile.Reconciler {
	if r.Tracker == nil {
		return r
	}
	return progress.Wrap(r, r.Tracker, time.Now)
}

// hostEvents enqueues a Host's name on every event, and keeps the final
// object of a deletion seen with it (not a tombstone of unknown state).
type hostEvents struct{ r *AllocationReconciler }

var _ handler.EventHandler = &hostEvents{}

func (e *hostEvents) enqueue(q workqueue.TypedRateLimitingInterface[reconcile.Request], name string) {
	q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

func (e *hostEvents) Create(_ context.Context, ev event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueue(q, ev.Object.GetName())
}

func (e *hostEvents) Update(_ context.Context, ev event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueue(q, ev.ObjectNew.GetName())
}

func (e *hostEvents) Delete(_ context.Context, ev event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if h, ok := ev.Object.(*runtimev1alpha1.Host); ok && !ev.DeleteStateUnknown {
		e.r.mu.Lock()
		if e.r.final == nil {
			e.r.final = map[string]*runtimev1alpha1.Host{}
		}
		e.r.final[h.Name] = h.DeepCopy()
		e.r.mu.Unlock()
	}
	e.enqueue(q, ev.Object.GetName())
}

func (e *hostEvents) Generic(_ context.Context, ev event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	e.enqueue(q, ev.Object.GetName())
}

// settle is rec's entries with the releasable ones removed and the
// confirmable ones Bound (design §4.5 Remove Reserved, Remove Bound,
// Confirm; §4.7): an entry whose instance is gone; a Reserved one whose
// instance moved past the reserved revision unbound; a Bound one whose
// instance is neither bound to the incarnation nor held by its computelet;
// and a Reserved one whose instance is bound to the incarnation is
// confirmed. The cache proposes; each is decided on an uncached read, and
// the cell admits each again. A Reserved entry still at its instance's
// revision stays for the scheduler to bind (or the sweep to void, B7.4b.12).
func (r *AllocationReconciler) settle(ctx context.Context, rec *runtimev1alpha1.HostAllocation) ([]runtimev1alpha1.AllocationEntry, error) {
	var out []runtimev1alpha1.AllocationEntry
	for _, orig := range rec.Spec.Entries {
		e := *orig.DeepCopy()
		keep, err := r.settled(ctx, rec, &e, r.Client)
		if err == nil && !keep.changed {
			out = append(out, orig)
			continue
		}
		if err != nil {
			return nil, err
		}
		// The cache suggests a change: decide on the instance as stored,
		// from the entry as it is.
		e = *orig.DeepCopy()
		keep, err = r.settled(ctx, rec, &e, r.reader())
		if err != nil {
			return nil, err
		}
		if keep.keep {
			out = append(out, e)
		}
	}
	return out, nil
}

// settlement is what settled decided of one entry.
type settlement struct{ keep, changed bool }

// settled decides entry e of rec on its instance as read through reader;
// it confirms e in place.
func (r *AllocationReconciler) settled(ctx context.Context, rec *runtimev1alpha1.HostAllocation, e *runtimev1alpha1.AllocationEntry, reader client.Reader) (settlement, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	err := reader.Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, inst)
	switch {
	case apierrors.IsNotFound(err):
		return settlement{changed: true}, nil
	case err != nil:
		return settlement{}, fmt.Errorf("reading instance %s/%s: %w", e.Instance.Namespace, e.Instance.Name, err)
	case inst.UID != e.InstanceUID:
		return settlement{changed: true}, nil
	}
	here := inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == rec.Name && inst.Spec.HostRef.UID == rec.Spec.HostUID
	switch {
	case e.State == runtimev1alpha1.AllocationReserved && here:
		e.State = runtimev1alpha1.AllocationBound
		return settlement{keep: true, changed: true}, nil
	case e.State == runtimev1alpha1.AllocationReserved && inst.ResourceVersion != e.InstanceResourceVersion && !here:
		return settlement{changed: true}, nil
	case e.State == runtimev1alpha1.AllocationBound && !here && !slices.Contains(inst.Finalizers, runtimev1alpha1.FinalizerComputelet):
		return settlement{changed: true}, nil
	case e.State == runtimev1alpha1.AllocationBound:
		kept, err := r.unshrunk(ctx, inst, e, reader)
		if err != nil {
			return settlement{}, err
		}
		if len(kept) != len(e.Interfaces) {
			e.Interfaces = kept
			return settlement{keep: true, changed: true}, nil
		}
	}
	return settlement{keep: true}, nil
}

// unshrunk is the interfaces of Bound entry e that keep their NIC slot
// (design §4.16, NIC shrink): a slot goes once inst no longer lists its
// interface on that grant, or the grant copy is not inst's, and
// the copy, if there, carries neither a host label nor the computelet's
// finalizer (the cell's shrinkable rule, which admits the write again).
// The detach is not gated; the slot is held until then.
func (r *AllocationReconciler) unshrunk(ctx context.Context, inst *runtimev1alpha1.MachineInstance, e *runtimev1alpha1.AllocationEntry, reader client.Reader) ([]runtimev1alpha1.AllocationInterface, error) {
	var kept []runtimev1alpha1.AllocationInterface
	for _, f := range e.Interfaces {
		g := &runtimev1alpha1.NetworkAttachment{}
		switch err := reader.Get(ctx, client.ObjectKey{Namespace: e.Instance.Namespace, Name: f.Attachment}, g); {
		case apierrors.IsNotFound(err):
			g = nil
		case err != nil:
			return nil, fmt.Errorf("reading grant copy %s/%s: %w", e.Instance.Namespace, f.Attachment, err)
		}
		listed := slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool {
			return i.Name == f.Name && i.AttachmentName == f.Attachment
		})
		// A listed interface without a copy waits for it: the instance had its place
		// before its grants (spec.reservation).
		inUse := listed && (g == nil || controlledBy(g, inst.UID))
		held := g != nil && (g.Labels[runtimev1alpha1.LabelHost] != "" || slices.Contains(g.Finalizers, runtimev1alpha1.FinalizerComputelet))
		if inUse || held {
			kept = append(kept, f)
		}
	}
	return kept, nil
}

// journalUntrusted says whether h's inventory reports its operation journal
// not verified: InventoryComplete=False with a journal reason (design
// §4.19). What such a journal would hold uncertain is unknown.
func journalUntrusted(h *runtimev1alpha1.Host) bool {
	c := meta.FindStatusCondition(h.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete)
	return c != nil && c.Status == metav1.ConditionFalse && slices.Contains(runtimev1alpha1.JournalReasons, c.Reason)
}
