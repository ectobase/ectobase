// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell

import (
	"context"
	"fmt"
	"strconv"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// readmitRetry is how soon a cell whose readmission waits (a Fence in
// progress, a Lease written meanwhile) is looked at again: the Fences and
// Machines it waits for do not enqueue the cell.
const readmitRetry = 5 * time.Second

// lossOutcome is what the loss pass decided for a cell's Lost condition.
type lossOutcome struct {
	// lost is the Lost condition to set (nil: none to set).
	lost *metav1.Condition
	// clear removes Lost: the Lease carries no loss marker.
	clear bool
	// next is when to look again (0: on events only).
	next time.Duration
}

// loss is the cell's loss (M2, T1): the loss marker on its heartbeat Lease
// (computev1alpha1.AnnotationCellLost) is the decision, and the cell's Lost
// condition its projection, repaired on every pass.
//   - A Lease with the marker: Lost=True, its message naming the loss ID,
//     its lastTransitionTime the declaration's. An operator's readmission
//     of that loss (AnnotationReadmit on the ComputeCell) removes the
//     marker once no Machine whose current epoch is on the cell has a
//     Fence in progress (readmissionBlocked), and Lost goes with it.
//   - A Lease without it, read past the cache: no Lost.
//   - Otherwise, once the registered holder's renewals stayed away for
//     CellGrace beyond the Lease's expiry (read past the cache, observed
//     like any other copy, see lapse), the marker is written by an update
//     conditional on the resourceVersion the Lease was seen expired at: a
//     renewal that commits first wins, and the next pass observes it.
//   - A cell that is not registered has nothing to lose.
func (r *Reconciler) loss(ctx context.Context, cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease, now time.Time) (lossOutcome, error) {
	if lease == nil {
		return lossOutcome{}, nil
	}
	if id := lease.Annotations[computev1alpha1.AnnotationCellLost]; id != "" {
		return r.declared(ctx, cc, lease, id)
	}
	if computev1alpha1.LossID(cc) != "" || meta.IsStatusConditionTrue(cc.Status.Conditions, computev1alpha1.ConditionLost) {
		// The cache may lag behind a marker just written: only the Lease as
		// the apiserver shows it clears Lost.
		fresh, err := r.freshLease(ctx, lease)
		if err != nil || fresh == nil {
			return lossOutcome{}, err
		}
		if id := fresh.Annotations[computev1alpha1.AnnotationCellLost]; id != "" {
			return r.declared(ctx, cc, fresh, id)
		}
		return lossOutcome{clear: true}, nil
	}
	if cc.Status.Registration == nil {
		r.unrenewed.Forget(client.ObjectKeyFromObject(lease))
		return lossOutcome{}, nil
	}
	if _, next := r.lapse(cc, lease, now); next > 0 {
		// A Lease lapsing makes no event: look again when it would be Lost.
		return lossOutcome{next: next}, nil
	}
	// The cache only proposes the loss: the Lease read past it decides, and
	// is observed like any other copy, so a renewal the cache missed
	// restarts the count.
	fresh, err := r.freshLease(ctx, lease)
	if err != nil || fresh == nil {
		return lossOutcome{}, err
	}
	fresh = CapLeaseDuration(fresh, r.leaseDurationMax())
	if id := fresh.Annotations[computev1alpha1.AnnotationCellLost]; id != "" {
		return r.declared(ctx, cc, fresh, id)
	}
	detail, next := r.lapse(cc, fresh, now)
	if next > 0 {
		return lossOutcome{next: next}, nil
	}
	id, err := r.markLost(ctx, fresh, now)
	if err != nil || id == "" {
		return lossOutcome{next: time.Second}, err
	}
	ctrl.LoggerFrom(ctx).Info("declared the cell lost", "cell", cc.Name, "loss", id)
	c := lostCondition(cc, id, now, detail)
	return lossOutcome{lost: &c}, nil
}

// lapse is how long after now the registered cell cc is lost unless it renews lease, and
// why it is once that is 0. What counts is a renewal in its name. A Lease that shows none
// (another holder or none in it, or no time or duration) is no excuse: whoever has the
// cell's credential can write that, once, and go silent. Such a Lease counts as one whose
// last renewal was when it was first seen like that, with the longest duration trusted.
// So a cell that registered and has not renewed yet, and any cell after this controller
// started or took leadership, has at least the time that a silent cell has.
func (r *Reconciler) lapse(cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease, now time.Time) (detail string, next time.Duration) {
	if registeredHolder(cc, lease) && lease.Spec.RenewTime != nil && lease.Spec.LeaseDurationSeconds != nil {
		r.unrenewed.Forget(client.ObjectKeyFromObject(lease))
		expiry, _ := r.leases.Expiry(lease, now)
		return fmt.Sprintf("the cell's heartbeat Lease expired at %s, by this clock, and was not renewed within %s", expiry.UTC().Format(time.RFC3339), r.cellGrace()),
			r.leases.Next(lease, now, r.cellGrace())
	}
	// The same whatever is written into it: only a renewal, or another registration,
	// starts the count again.
	silent := lease.DeepCopy()
	silent.Spec = coordinationv1.LeaseSpec{HolderIdentity: ptr.To(string(cc.Status.Registration.CellIdentityUID)),
		LeaseDurationSeconds: ptr.To(int32(r.leaseDurationMax() / time.Second)), RenewTime: &metav1.MicroTime{}}
	return fmt.Sprintf("the cell's heartbeat Lease shows no renewal by the registered cell for %s, by this clock; its holder is %.64q",
		r.leaseDurationMax()+r.cellGrace(), ptr.Deref(lease.Spec.HolderIdentity, "")), r.unrenewed.Next(silent, now, r.cellGrace())
}

// declared is the loss pass of a cell whose Lease (lease) carries the loss
// marker id: its readmission when the operator asked for it, else its Lost.
func (r *Reconciler) declared(ctx context.Context, cc *computev1alpha1.ComputeCell, lease *coordinationv1.Lease, id string) (lossOutcome, error) {
	at := r.now()
	if v, err := time.Parse(time.RFC3339, lease.Annotations[computev1alpha1.AnnotationCellLostAt]); err == nil {
		at = v
	}
	detail := "central declared the cell lost: its heartbeat Lease stayed expired for the cell grace"
	if cc.Annotations[computev1alpha1.AnnotationReadmit] != id {
		c := lostCondition(cc, id, at, detail)
		return lossOutcome{lost: &c}, nil
	}
	why, err := r.readmissionBlocked(ctx, cc)
	if err != nil {
		return lossOutcome{}, err
	}
	if why != "" {
		c := lostCondition(cc, id, at, detail+"; its readmission waits: "+why)
		return lossOutcome{lost: &c, next: readmitRetry}, nil
	}
	readmitted, err := r.readmit(ctx, lease, id)
	if err != nil {
		return lossOutcome{}, err
	}
	if !readmitted {
		c := lostCondition(cc, id, at, detail)
		return lossOutcome{lost: &c, next: time.Second}, nil
	}
	ctrl.LoggerFrom(ctx).Info("readmitted the cell", "cell", cc.Name, "loss", id)
	return lossOutcome{clear: true}, nil
}

// lostCondition is cc's Lost condition for the loss id declared at at.
func lostCondition(cc *computev1alpha1.ComputeCell, id string, at time.Time, detail string) metav1.Condition {
	return metav1.Condition{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonHeartbeatLost,
		ObservedGeneration: cc.Generation, LastTransitionTime: metav1.NewTime(at.Truncate(time.Second)),
		Message: computev1alpha1.LostMessage(id, detail)}
}

// freshLease reads lease past the cache; nil when it is gone.
func (r *Reconciler) freshLease(ctx context.Context, lease *coordinationv1.Lease) (*coordinationv1.Lease, error) {
	fresh := &coordinationv1.Lease{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(lease), fresh); err != nil {
		if apierrors.IsNotFound(err) {
			r.forget(client.ObjectKeyFromObject(lease))
			return nil, nil
		}
		return nil, fmt.Errorf("reading the heartbeat Lease %s: %w", lease.Name, err)
	}
	return fresh, nil
}

// writeLease writes what central says on a heartbeat Lease, by an update conditional on
// the resourceVersion it was read at. The managedFields start anew: nobody goes by them
// here, and a cell can fill them. With some thousands of entries, kube-apiserver takes
// longer for an update that keeps them than a request may.
func (r *Reconciler) writeLease(ctx context.Context, lease *coordinationv1.Lease) error {
	lease.ManagedFields = []metav1.ManagedFieldsEntry{{}}
	return r.Update(ctx, lease, client.FieldOwner(FieldManager))
}

// markLost writes a new loss marker, a UUID, and the declaration time onto
// lease, by an update conditional on its resourceVersion: "" and no
// decision when the Lease was written since it was read (a renewal: the
// next pass observes it) or is gone. The spec goes, as nothing that a cell wrote there may
// keep central from it. A Lease without a holder is not renewed, as the one that lapsed,
// and the cell's next heartbeat fills it in.
func (r *Reconciler) markLost(ctx context.Context, lease *coordinationv1.Lease, now time.Time) (string, error) {
	marked := &coordinationv1.Lease{ObjectMeta: *lease.ObjectMeta.DeepCopy()}
	if marked.Annotations == nil {
		marked.Annotations = map[string]string{}
	}
	id := string(uuid.NewUUID())
	marked.Annotations[computev1alpha1.AnnotationCellLost] = id
	marked.Annotations[computev1alpha1.AnnotationCellLostAt] = now.UTC().Format(time.RFC3339)
	switch err := r.writeLease(ctx, marked); {
	case err == nil:
		return id, nil
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		ctrl.LoggerFrom(ctx).Info("not declaring the cell lost: its heartbeat Lease was written since it was read", "lease", lease.Name)
		return "", nil
	default:
		return "", fmt.Errorf("marking the heartbeat Lease %s lost: %w", lease.Name, err)
	}
}

// readmit removes the loss marker id from the Lease (as read past the
// cache), and records the readmission of that loss
// (AnnotationCellReadmitted), by an update conditional on the
// resourceVersion read: false when the Lease was written since, or no
// longer carries id.
func (r *Reconciler) readmit(ctx context.Context, lease *coordinationv1.Lease, id string) (bool, error) {
	fresh, err := r.freshLease(ctx, lease)
	if err != nil || fresh == nil || fresh.Annotations[computev1alpha1.AnnotationCellLost] != id {
		return false, err
	}
	delete(fresh.Annotations, computev1alpha1.AnnotationCellLost)
	delete(fresh.Annotations, computev1alpha1.AnnotationCellLostAt)
	fresh.Annotations[computev1alpha1.AnnotationCellReadmitted] = id
	switch err := r.writeLease(ctx, fresh); {
	case err == nil:
		return true, nil
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		return false, nil
	default:
		return false, fmt.Errorf("readmitting the cell on its heartbeat Lease %s: %w", lease.Name, err)
	}
}

// readmissionBlocked says why the cell cc may not be readmitted yet, "" if
// it may: a Machine whose current epoch is on cc (its instance's cellRef,
// by name and UID) has a Fence of that epoch, so its recovery is in
// progress (fencing, or fenced and waiting to advance). A readmitted cell
// regains its execution authority, and that epoch's copy is not obsolete
// before the Machine moved past it: it could run again beside its
// recovery. Read past the cache.
func (r *Reconciler) readmissionBlocked(ctx context.Context, cc *computev1alpha1.ComputeCell) (string, error) {
	fences := &runtimev1alpha1.FenceList{}
	if err := r.APIReader.List(ctx, fences); err != nil {
		return "", fmt.Errorf("listing fences: %w", err)
	}
	for i := range fences.Items {
		f := &fences.Items[i]
		m := &computev1alpha1.Machine{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: f.Namespace, Name: f.Spec.MachineRef.Name}, m); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return "", fmt.Errorf("reading the Machine of fence %s/%s: %w", f.Namespace, f.Name, err)
		}
		if m.UID != f.Spec.MachineRef.UID || m.Status.Epoch != f.Spec.Epoch {
			continue // another incarnation, or moved past the fenced epoch
		}
		inst := &runtimev1alpha1.MachineInstance{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, f.Spec.Epoch)}, inst); err != nil {
			if apierrors.IsNotFound(err) {
				continue // its copy goes once the broker resynchronizes
			}
			return "", fmt.Errorf("reading the instance of fence %s/%s: %w", f.Namespace, f.Name, err)
		}
		if ref := inst.Spec.CellRef; ref != nil && ref.Name == cc.Name && ref.UID == cc.UID {
			return fmt.Sprintf("Machine %s/%s, whose current epoch %d is on the cell, has fence %s in progress", m.Namespace, m.Name, m.Status.Epoch, f.Name), nil
		}
	}
	return "", nil
}

// publishLeaseDurationMax keeps the longest Lease duration central trusts
// on the cell's heartbeat Lease (AnnotationCellLeaseDurationMax), so the
// broker never grants execution authority for longer than central counts
// the Lease. It updates the Lease as read past the cache, conditionally on
// its resourceVersion; a conflict (a renewal) is retried on the next pass.
func (r *Reconciler) publishLeaseDurationMax(ctx context.Context, lease *coordinationv1.Lease) error {
	want := strconv.FormatInt(int64(r.leaseDurationMax()/time.Second), 10)
	if lease == nil || lease.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax] == want {
		return nil
	}
	fresh, err := r.freshLease(ctx, lease)
	if err != nil || fresh == nil || fresh.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax] == want {
		return err
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[computev1alpha1.AnnotationCellLeaseDurationMax] = want
	if err := r.writeLease(ctx, fresh); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return nil // the change behind it is an event of the Lease: the next pass tries again
		}
		return fmt.Errorf("publishing the longest trusted Lease duration on %s: %w", lease.Name, err)
	}
	return nil
}
