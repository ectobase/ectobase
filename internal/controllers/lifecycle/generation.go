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
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// Central's Fence names a host as lost only once its generation is over (M5
// contracts, 13.17.12). It orders that end on the central instance that is bound
// there (LabelEndHostGeneration), which the broker brings to the cell, and waits for
// the hostwatch's answer about that very generation, which the broker brings back.
// The order ends every Machine of the host, so it is given only where the class's
// recovery policy, or the operator, has the epoch fenced. Whoever fences derives it
// again from what the apiserver shows: a host that is not lost any more has nothing
// to wait for, and its order is taken back (withdrawOrders).

// awaitingHost is hostCut's answer while the end of the generation of a lost host is
// ordered and the hostwatch has not answered.
type awaitingHost struct {
	// hosts say what is waited for: which cell has to end which generation.
	hosts []string
}

func (a *awaitingHost) Error() string { return "waiting for " + strings.Join(a.hosts, ", and for ") }

// lostHost is the binding of inst to a host that is lost, as central knows it, nil if
// that is alive or none is known. cell is inst's ComputeCell, nil if that is gone.
//
// An instance's copy says itself that its host is lost (HostLossRequested). The cell
// of an assignment does not, as it recovers the Machine itself: the host of its
// execution is alive while the cell lists it under the generation bound, and not as
// lost. The list is a report, and may be old. So it only chooses the way: the word that
// a host is lost is the hostwatch's answer (hosteligibility.Ended), never the list. An
// order about a host that works is not answered, and is taken back once the list shows
// that. A host that is lost after its Fence was made is named then (grow). A cell that
// is away neither answers nor reports: it is declared Lost, and the operator's word for
// the cell stands for its hosts (exclusionHold).
func lostHost(inst *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell) *runtimev1alpha1.HostReference {
	if inst.Spec.Role != runtimev1alpha1.RoleAssignment {
		if !HostLossRequested(inst) {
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

// orderEnd orders the end of the generation of ref, the binding of inst to a lost
// host. It is written again for as long as it is not there.
func (r *Reconciler) orderEnd(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref runtimev1alpha1.HostReference) error {
	if inst.Labels[runtimev1alpha1.LabelEndHostGeneration] == ref.Generation {
		return nil
	}
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).
		WithLabels(map[string]string{runtimev1alpha1.LabelEndHostGeneration: ref.Generation})
	if err := r.Apply(ctx, obj, client.FieldOwner(GenerationFieldManager), client.ForceOwnership); err != nil && !stale(err) {
		return fmt.Errorf("ordering the end of generation %s of host %s on %s: %w", ref.Generation, ref.Name, inst.Name, err)
	}
	return nil
}

// orderAssignmentEnd is orderEnd for the assignment a if its host is lost, before its
// delegation is revoked (M5 contracts, 13.17.12).
func (r *Reconciler) orderAssignmentEnd(ctx context.Context, a *runtimev1alpha1.MachineInstance) error {
	cell, err := r.cellOf(ctx, a)
	if err != nil {
		return err
	}
	ref := lostHost(a, cell)
	if ref == nil || hosteligibility.Ended(a, *ref) {
		return nil
	}
	return r.orderEnd(ctx, a, *ref)
}

// withdrawOrders takes back every order on an instance of the Machine name that is
// not answered and whose host is not lost any more: it would end the generation at
// the next loss, without a word of the policy. A host that is marked already is
// lost to it all the same, and its answer stays true.
func (r *Reconciler) withdrawOrders(ctx context.Context, machine types.NamespacedName) (ctrl.Result, error) {
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, insts, client.InNamespace(machine.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachine: machine.Name},
		client.HasLabels{runtimev1alpha1.LabelEndHostGeneration}); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing the orders to end a host's generation: %w", err)
	}
	for i := range insts.Items {
		inst := &insts.Items[i]
		if hosteligibility.OrderedEnd(inst, inst.Status.HostRef) == nil {
			continue
		}
		cell, err := r.cellOf(ctx, inst)
		if err != nil {
			return ctrl.Result{}, err
		}
		if lostHost(inst, cell) != nil || cell != nil && meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost) {
			continue
		}
		// On what was read: the cache may be behind the order.
		obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithResourceVersion(inst.ResourceVersion)
		if err := r.Apply(ctx, obj, client.FieldOwner(GenerationFieldManager), client.ForceOwnership); stale(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		} else if err != nil {
			return ctrl.Result{}, fmt.Errorf("taking back the order to end a host's generation on %s: %w", inst.Name, err)
		}
	}
	return ctrl.Result{}, nil
}

// saysTooLittle reports whether the cache shows a loss that the open Fence f of m does
// not tell its enforcers: of a host that an instance it covers is bound to, of one that
// central never learned, or of the whole cell, once the operator confirmed the
// exclusion. Whoever fences then derives f again, past the cache, and has it grow.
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
		ref, required := lostHost(inst, cell), false
		switch {
		case cell == nil || !meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost):
			others = true
			required = ref != nil || HostLossRequested(inst)
		case !computev1alpha1.ExclusionConfirmed(cell):
			others = true
			continue // nobody there answers
		default:
			cellLost, ref = true, inst.Status.HostRef
		}
		if ref != nil && !slices.Contains(f.Spec.LostHosts, *ref) || required && mayRequire(f) && !f.Spec.HostExclusionRequired {
			return true, nil
		}
	}
	return cellLost && !others, nil
}

// mayRequire: the operator confirmed the exclusion for the Fence of a lost cell before
// that was made, so it never asks for it (its validation).
func mayRequire(f *runtimev1alpha1.Fence) bool {
	return f.Spec.Reason != runtimev1alpha1.FenceReasonCellLost
}

// grow has the open Fence f say what was lost after it was made: a provider ends the
// generation of a lost host only if the Fence names it, and waits for the host's
// exclusion only if the Fence requires it. cut is what the Fence would say of its hosts if it were
// made now. A Fence takes further lost hosts, the requirement and the loss of the whole
// cell, and nothing else (its validation). It reports whether f changed.
func (r *Reconciler) grow(ctx context.Context, f *runtimev1alpha1.Fence, cut HostCut) (bool, error) {
	next := f.DeepCopy()
	next.Spec.CellLost = f.Spec.CellLost || cut.CellLost
	next.Spec.HostExclusionRequired = f.Spec.HostExclusionRequired || cut.Required && mayRequire(f)
	for _, h := range cut.LostHosts {
		if !slices.Contains(next.Spec.LostHosts, h) {
			next.Spec.LostHosts = append(next.Spec.LostHosts, h)
		}
	}
	if apiequality.Semantic.DeepEqual(next.Spec, f.Spec) {
		return false, nil
	}
	if err := r.Update(ctx, next, client.FieldOwner(FieldManager)); err != nil && !stale(err) {
		return false, fmt.Errorf("telling the fence %s what was lost since: %w", f.Name, err)
	}
	return true, nil
}
