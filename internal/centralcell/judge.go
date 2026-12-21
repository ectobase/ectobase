// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Verdict is the boundary's decision on an instance or grant for a scope.
type Verdict int

const (
	// InScope: the object is assigned to the scope's cell, by name and UID.
	InScope Verdict = iota
	// OutOfScope: assigned to another cell (an earlier cell of the name
	// among them), or to none: for the cell it does not exist (NotFound). Assignment is set once (plan A D-A7,
	// D-A8), so an object out of scope was never the cell's, or is gone.
	OutOfScope
	// Disagrees: the derived cell label and the authoritative spec.cellRef
	// disagree, or a grant's own instance (by UID) is on another cell.
	// Denied (403), never filtered, and counted for reconciliation (§3.4).
	Disagrees
)

func (v Verdict) String() string {
	switch v {
	case InScope:
		return "InScope"
	case OutOfScope:
		return "OutOfScope"
	case Disagrees:
		return "Disagrees"
	}
	return fmt.Sprintf("Verdict(%d)", int(v))
}

// InstanceLookup reads instance namespace/name as stored at a revision at
// least atLeast (an event's), nil if there is none.
type InstanceLookup func(ctx context.Context, namespace, name string, atLeast uint64) (*runtimeapi.MachineInstance, error)

// Judge decides on an instance or grant for s (spec §3.4; plan A D-A7): an
// object is judged on its own spec.cellRef, name and UID, whose name its
// cell label must repeat; a grant in scope must also have its own
// instance, by the immutable spec.instanceUID, on the same cell. An instance of another UID
// under that name (a later incarnation) or none at all leaves the grant in
// scope: the cell holding it must still see it to release it. lookup nil
// judges a grant on its payload alone (a deletion). rv is the revision the
// object was read at (lookup reads at least that).
func Judge(ctx context.Context, s Scope, obj runtime.Object, rv uint64, lookup InstanceLookup) (Verdict, error) {
	if c, ok := obj.(runtime.CacheableObject); ok {
		obj = c.GetObject()
	}
	var labels map[string]string
	var ref *runtimeapi.CellObjectReference
	var namespace, instance string
	var instanceUID types.UID
	switch o := obj.(type) {
	case *runtimeapi.MachineInstance:
		return assignment(s, o.Labels, o.Spec.CellRef), nil
	case *runtimeapi.NetworkAttachment:
		labels, ref, namespace, instance, instanceUID = o.Labels, o.Spec.CellRef, o.Namespace, o.Spec.InstanceName, o.Spec.InstanceUID
	case *runtimeapi.VolumeAttachment:
		labels, ref, namespace, instance, instanceUID = o.Labels, o.Spec.CellRef, o.Namespace, o.Spec.InstanceName, o.Spec.InstanceUID
	default:
		return OutOfScope, fmt.Errorf("the boundary judges no %T", obj)
	}
	if v := assignment(s, labels, ref); v != InScope || lookup == nil {
		return v, nil
	}
	inst, err := lookup(ctx, namespace, instance, rv)
	switch {
	case err != nil:
		return OutOfScope, fmt.Errorf("reading the grant's instance %s/%s: %w", namespace, instance, err)
	case inst == nil || inst.UID != instanceUID:
		return InScope, nil
	case assignment(s, inst.Labels, inst.Spec.CellRef) != InScope:
		return Disagrees, nil
	}
	return InScope, nil
}

// assignment judges an object's cell label and spec.cellRef. The scope's
// cell is the one its spec.cellRef names by name and UID: an object
// assigned to an earlier cell of the name is another cell's, which a
// recreated cell never inherits (direct cell placement). A disagreement
// is the concern of the cells either names: to any other cell the object
// does not exist (NotFound, no existence oracle), so a mislabelled object
// denies no other cell its lists and watches. Validation keeps the label
// derived from spec.cellRef; a disagreement is a restore or a bug.
func assignment(s Scope, labels map[string]string, ref *runtimeapi.CellObjectReference) Verdict {
	label, labelled := labels[runtimev1alpha1.LabelCell]
	name, own := "", false
	if ref != nil {
		name, own = ref.Name, ref.Name == s.Cell && ref.UID == s.CellUID
	}
	switch {
	case !labelled && ref == nil:
		return OutOfScope
	case label == name && own:
		return InScope
	case label != name && ((labelled && label == s.Cell) || own):
		return Disagrees
	}
	return OutOfScope
}
