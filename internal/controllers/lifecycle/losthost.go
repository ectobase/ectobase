// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Central ends the epoch of a lost host for the one Machine, as Kubernetes evicts a pod: it
// closes the epoch first (status.release, HostLost), by which the copies of that epoch are
// deleted, and then has it cut off by its Fence. A host that comes back lets go of what was
// deleted meanwhile, and of nothing else. Whatever may keep the Machine on its host is asked
// before the closing (deriveFence), as there is no way back after it: a network that cannot
// cut off (awaitingReturn), a cell whose exclusion nobody confirmed (awaitingExclusion), and
// the cell's own word (awaitingCell).

// awaitingCell is hostCut's answer while the cell of a lost host does not let its Machines
// be recovered, or cannot say now whether that host is still lost.
type awaitingCell struct {
	// why says what is waited for.
	why []string
}

func (a *awaitingCell) Error() string { return "waiting for " + strings.Join(a.why, ", and for ") }

// lostHost is the binding of inst to a host that is lost, as central knows it, nil if
// that is alive or none is known. cell is inst's ComputeCell, nil if that is gone.
//
// An instance's copy says itself that its host is lost (HostLost). The cell
// of an assignment does not, as it recovers the Machine itself: the host of its
// execution is alive while the cell lists it under the generation bound, and not as
// lost. The list is a report, and may be old. A host that is lost after its Fence was made
// is taken into account then (grow). A cell that is away reports nothing: it is declared
// Lost, and the operator's word for the cell stands for its hosts (exclusionHold).
func lostHost(inst *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell) *runtimev1alpha1.HostReference {
	if inst.Spec.Role != runtimev1alpha1.RoleAssignment {
		if !HostLost(inst) {
			return nil
		}
		return inst.Status.HostRef
	}
	if inst.Status.Execution == nil || inst.Status.Execution.HostRef == nil || cell == nil {
		return nil
	}
	ref := inst.Status.Execution.HostRef
	if slices.ContainsFunc(cell.Status.Hosts, func(h computev1alpha1.CellHost) bool {
		return h.Name == ref.Name && h.UID == ref.UID && h.Generation == ref.Generation && !h.Lost
	}) {
		return nil
	}
	return ref
}

// saysTooLittle reports whether the cache shows a loss that the open Fence f of m does
// not tell its enforcers: of a host of an instance that it covers, or of the whole cell,
// once the operator confirmed the exclusion. Whoever fences then derives f again, past the cache, and has it grow.
func (r *Reconciler) saysTooLittle(ctx context.Context, m *computev1alpha1.Machine, f *runtimev1alpha1.Fence) (bool, error) {
	if f.Spec.CellLost {
		return false, nil
	}
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, insts, client.InNamespace(m.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}); err != nil {
		return false, fmt.Errorf("listing the instances of an open Fence's Machine: %w", err)
	}
	cellLost, others := false, false
	for i := range insts.Items {
		inst := &insts.Items[i]
		if inst.Spec.Epoch != f.Spec.Epoch && (inst.Spec.Role == runtimev1alpha1.RoleAssignment || !CoversEpoch(m, inst.Spec.Epoch)) {
			continue
		}
		cell, err := r.cellOf(ctx, inst)
		if err != nil {
			return false, err
		}
		switch {
		case cell == nil || !meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost):
			others = true
			if (lostHost(inst, cell) != nil || HostLost(inst)) && mayRequire(f) && !f.Spec.HostExclusionRequired {
				return true, nil
			}
		case !computev1alpha1.ExclusionConfirmed(cell):
			others = true // nobody there answers
		default:
			cellLost = true
		}
	}
	return cellLost && !others, nil
}

// mayRequire: the operator confirmed the exclusion for the Fence of a lost cell before
// that was made, so it never asks for it (its validation).
func mayRequire(f *runtimev1alpha1.Fence) bool {
	return f.Spec.Reason != runtimev1alpha1.FenceReasonCellLost
}

// grow has the open Fence f say what was lost after it was made: a provider waits for a
// lost host's exclusion only if the Fence requires it. cut is what the Fence would say of
// its hosts if it were made now. A Fence takes the requirement and the loss of the whole
// cell, and nothing else (its validation). It reports whether f changed.
func (r *Reconciler) grow(ctx context.Context, f *runtimev1alpha1.Fence, cut HostCut) (bool, error) {
	next := f.DeepCopy()
	next.Spec.CellLost = f.Spec.CellLost || cut.CellLost
	next.Spec.HostExclusionRequired = f.Spec.HostExclusionRequired || cut.Required && mayRequire(f)
	if apiequality.Semantic.DeepEqual(next.Spec, f.Spec) {
		return false, nil
	}
	if err := r.Update(ctx, next, client.FieldOwner(FieldManager)); err != nil && !stale(err) {
		return false, fmt.Errorf("telling the fence %s what was lost since: %w", f.Name, err)
	}
	return true, nil
}
