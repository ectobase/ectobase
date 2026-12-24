// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// exclusionRetry is how soon a Machine held for a Lost cell's exclusion is
// looked at again without an event.
const exclusionRetry = 30 * time.Second

// awaitingExclusion is createFence's refusal to fence an epoch placed on a
// Lost cell whose exclusion the operator has not confirmed for its current
// loss (M2): nothing recovers across a cell's loss on its own.
type awaitingExclusion struct {
	cell, loss string
}

func (a *awaitingExclusion) Error() string {
	return fmt.Sprintf("cell %s is Lost (loss %s) and its exclusion is not confirmed", a.cell, a.loss)
}

// exclusion are the cells that a Fence is about and that are Lost, with the
// operator's confirmation for that loss.
type exclusion struct {
	cells sets.Set[types.UID]
	// own: the cell of the epoch's instance is one. all: every one is.
	own, all bool
}

// exclusionHold returns an *awaitingExclusion when a cell the epoch of m
// (live, as the apiserver shows it) is placed on is Lost and the operator
// has not confirmed its exclusion for that loss: the cell of the epoch's
// instance and of each grant the Fence would cover (nets, vols), each read
// past the cache, by name and UID. Every recovery entry point that fences
// goes through createFence, so none moves a Machine off a Lost cell without
// the confirmation; a Fence that exists already completes as it would.
// Without one, it returns the cells that are Lost with that confirmation.
func (r *Reconciler) exclusionHold(ctx context.Context, m *computev1alpha1.Machine, epoch int64,
	nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment) (exclusion, error) {
	x := exclusion{cells: sets.New[types.UID](), all: true}
	var own *runtimev1alpha1.CellObjectReference
	var refs []*runtimev1alpha1.CellObjectReference
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: instance.InstanceName(m, epoch)}, inst); client.IgnoreNotFound(err) != nil {
		return exclusion{}, fmt.Errorf("reading the instance of epoch %d: %w", epoch, err)
	} else if err == nil && inst.Spec.MachineRef.UID == m.UID && inst.Spec.Epoch == epoch {
		own = inst.Spec.CellRef
		refs = append(refs, own)
	}
	for i := range nets {
		refs = append(refs, nets[i].Spec.CellRef)
	}
	for i := range vols {
		refs = append(refs, vols[i].Spec.CellRef)
	}
	seen := map[runtimev1alpha1.CellObjectReference]bool{}
	for _, ref := range refs {
		if ref == nil || seen[*ref] {
			continue
		}
		seen[*ref] = true
		cell := &computev1alpha1.ComputeCell{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: ref.Name}, cell); err != nil {
			if client.IgnoreNotFound(err) == nil {
				x.all = false
				continue
			}
			return exclusion{}, fmt.Errorf("reading cell %s: %w", ref.Name, err)
		}
		if cell.UID != ref.UID || !meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost) {
			x.all = false
			continue
		}
		if !computev1alpha1.ExclusionConfirmed(cell) {
			return exclusion{}, &awaitingExclusion{cell: cell.Name, loss: computev1alpha1.LossID(cell)}
		}
		x.cells.Insert(cell.UID)
		x.own = x.own || own != nil && *ref == *own
	}
	x.all = x.all && x.cells.Len() > 0
	return x, nil
}
