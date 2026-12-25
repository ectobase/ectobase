// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// The annotation compute.ectobase.dev/reschedule asks for a new place for a Machine
// without naming an epoch, so that one command does many Machines. The controller
// records a value it sees first with the epoch that runs then
// (Machine.status.reschedule). From then on it is like the migrate annotation, which
// names its epoch: it asks while that epoch runs, and is used up after it.
//
// For a Machine that waits because its cell holds the recovery back (RecoveryHeld), it
// is the operator's go-ahead, but only if the Machine said so when the value was
// recorded, and only until the cell holds it back no longer. A migration that was
// ordered before, or a go-ahead whose host came back first, would otherwise become the
// order to cut off the host at its next loss.

// runningEpoch is the epoch of inst that has a host now, of an assignment the
// execution's; 0 if none has.
func runningEpoch(inst *runtimev1alpha1.MachineInstance) int64 {
	switch {
	case inst == nil:
	case inst.Spec.Role != runtimev1alpha1.RoleAssignment:
		if inst.Status.Host != "" {
			return inst.Spec.Epoch
		}
	case inst.Status.Execution != nil && inst.Status.Execution.HostRef != nil:
		return inst.Status.Execution.Epoch
	}
	return 0
}

// RescheduleAsked reports whether m's reschedule annotation, as it was recorded, asks
// for a new place instead of the one that inst, the instance of m's epoch, has.
func RescheduleAsked(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	v, ok := m.Annotations[computev1alpha1.AnnotationReschedule]
	rec := m.Status.Reschedule
	return ok && rec != nil && rec.Value == v && rec.Epoch != 0 && rec.Epoch == runningEpoch(inst)
}

// GoAhead reports whether the operator had m recovered from the lost host of inst, the
// instance of its epoch, though the cell holds that back.
func GoAhead(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	return RecoveryHeld(inst) != nil && RescheduleAsked(m, inst) && m.Status.Reschedule.WhileHeld
}

// RescheduleOf is what is to be recorded of m's reschedule annotation, nil for nothing.
// inst is the instance of m's epoch, and cell its ComputeCell, nil if there is none.
func RescheduleOf(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell) *computev1alpha1.MachineReschedule {
	if rec := m.Status.Reschedule; rec != nil && rec.WhileHeld && RecoveryHeld(inst) == nil {
		over := *rec
		over.WhileHeld = false
		return &over
	}
	v, ok := m.Annotations[computev1alpha1.AnnotationReschedule]
	if !ok || m.Status.Reschedule != nil && m.Status.Reschedule.Value == v {
		return nil
	}
	shown := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery)
	return &computev1alpha1.MachineReschedule{
		Value: v,
		Epoch: runningEpoch(inst),
		// What the operator saw, and only while that is still the cell's word: of a
		// cell that is away, central knows nothing.
		WhileHeld: shown != nil && shown.Status == metav1.ConditionFalse && shown.Reason == computev1alpha1.ReasonHostsLost &&
			RecoveryHeld(inst) != nil && cell != nil && meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionConnected),
	}
}

// recordReschedule records what is new of m's reschedule annotation (RescheduleOf),
// before anything acts on it. A Machine changed or gone since it was read is looked at
// again shortly.
func (r *Reconciler) recordReschedule(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	cell, err := r.cellOf(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	rec := RescheduleOf(m, inst, cell)
	if rec == nil {
		return ctrl.Result{}, nil
	}
	status := computeac.MachineReschedule().WithValue(rec.Value).WithEpoch(rec.Epoch)
	if rec.WhileHeld {
		status.WithWhileHeld(true)
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(m.ResourceVersion).
		WithStatus(computeac.MachineStatus().WithReschedule(status))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(RescheduleFieldManager), client.ForceOwnership); stale(err) {
		return ctrl.Result{RequeueAfter: staleRetry}, nil
	} else if err != nil {
		return ctrl.Result{}, fmt.Errorf("recording that %s is to be rescheduled: %w", m.Name, err)
	}
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	m.Status.Reschedule = rec
	return ctrl.Result{}, nil
}

// goAhead orders the end of the generation of the lost host of inst, the instance of
// m's epoch, if the operator said so (GoAhead), and returns what is waited for then. That
// is all: the cell ends it only if the host is still lost, and then nothing is left there
// that the brake could protect. So every Machine of the host is recovered as after any
// loss, by whom it is otherwise. If the host is back first, the order is taken back
// (withdrawOrders).
func (r *Reconciler) goAhead(ctx context.Context, m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) (string, error) {
	if !GoAhead(m, inst) {
		return "", nil
	}
	cell, err := r.cellOf(ctx, inst)
	if err != nil {
		return "", err
	}
	ref := lostHost(inst, cell)
	if ref == nil {
		return "", nil // its cell never said which one it was
	}
	if !hosteligibility.Ended(inst, *ref) {
		if err := r.orderEnd(ctx, inst, *ref); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("cell %s to end generation %s of its lost host %s", cellName(inst), ref.Generation, ref.Name), nil
}
