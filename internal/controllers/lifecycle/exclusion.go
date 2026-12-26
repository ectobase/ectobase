// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// exclusionRetry is how soon a Machine held for a Lost cell's exclusion is
// looked at again without an event.
const exclusionRetry = 30 * time.Second

// awaitingExclusion is exclusionHold's refusal to fence an epoch placed on a
// Lost cell whose exclusion the operator has not confirmed for its current
// loss (M2): nothing recovers across a cell's loss on its own.
type awaitingExclusion struct {
	cell, loss string
}

func (a *awaitingExclusion) Error() string {
	return fmt.Sprintf("cell %s is Lost (loss %s) and its exclusion is not confirmed", a.cell, a.loss)
}

// exclusionHold reports whether the cell of m's instance of epoch is Lost, the operator
// having confirmed its exclusion for that loss, and returns an *awaitingExclusion while it is
// Lost without that. The cell is read past the cache, by name and UID. Everything that fences
// asks here first, so nothing moves a Machine off a Lost cell without the
// confirmation; a Fence that exists already completes as it would.
func (r *Reconciler) exclusionHold(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (confirmed bool, err error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, epoch)}, inst); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return false, nil
		}
		return false, fmt.Errorf("reading the instance of epoch %d: %w", epoch, err)
	}
	ref := inst.Spec.CellRef
	if inst.Spec.MachineRef.UID != m.UID || inst.Spec.Epoch != epoch || ref == nil {
		return false, nil
	}
	cell := &computev1alpha1.ComputeCell{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: ref.Name}, cell); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return false, nil
		}
		return false, fmt.Errorf("reading cell %s: %w", ref.Name, err)
	}
	if cell.UID != ref.UID || !meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost) {
		return false, nil
	}
	if !computev1alpha1.ExclusionConfirmed(cell) {
		return false, &awaitingExclusion{cell: cell.Name, loss: computev1alpha1.LossID(cell)}
	}
	return true, nil
}
