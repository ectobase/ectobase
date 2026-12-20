// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// allocation is what the cell holds of this host's incarnation, read past
// the cache before a gated call (cell allocation and fencing design §4.8):
// the Host's current UID, and its HostAllocation record (nil: none).
type allocation struct {
	hostUID types.UID
	record  *runtimev1alpha1.HostAllocation
}

// readAllocation reads the host's Host and record uncached. A Host that is
// absent has no UID: no copy is its own.
func (r *instanceReconciler) readAllocation(ctx context.Context) (allocation, error) {
	var a allocation
	host := &runtimev1alpha1.Host{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); {
	case apierrors.IsNotFound(err):
		return a, nil
	case err != nil:
		return a, fmt.Errorf("reading the host: %w", err)
	}
	a.hostUID = host.UID
	rec := &runtimev1alpha1.HostAllocation{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, rec); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return a, fmt.Errorf("reading the host's allocation record: %w", err)
	default:
		a.record = rec
	}
	return a, nil
}

// entryOf returns inst's entry in the record when the record and inst are
// both of the host's current incarnation and the entry matches inst's
// demand (design §4.8, "The check"): the record's hostUID is the Host's
// current UID and inst's recorded one, the record has an entry for inst's
// UID and epoch, Reserved or Bound, and the entry's Machine and resources
// are inst's. Otherwise it returns nil and why.
func (a allocation) entryOf(inst *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.AllocationEntry, string) {
	rec := a.record
	switch {
	case a.hostUID == "":
		return nil, "the host has no current incarnation"
	case inst.Spec.HostRef == nil || inst.Spec.HostRef.UID != a.hostUID:
		return nil, fmt.Sprintf("the instance is recorded with another incarnation of the host than %s", a.hostUID)
	case rec == nil:
		return nil, "the host has no allocation record"
	case rec.Spec.HostUID != a.hostUID:
		return nil, fmt.Sprintf("the allocation record is of incarnation %s, not the host's %s", rec.Spec.HostUID, a.hostUID)
	}
	for i := range rec.Spec.Entries {
		e := &rec.Spec.Entries[i]
		if e.InstanceUID != inst.UID || e.Epoch != inst.Spec.Epoch {
			continue
		}
		switch {
		case e.State != runtimev1alpha1.AllocationReserved && e.State != runtimev1alpha1.AllocationBound:
			return nil, fmt.Sprintf("the instance's entry is %s", e.State)
		case string(e.MachineUID) != inst.Labels[runtimev1alpha1.LabelMachineUID]:
			return nil, fmt.Sprintf("the instance's entry names Machine %s", e.MachineUID)
		case !maps.Equal(canonical(e.Resources), canonical(inst.Spec.Class.Resources)):
			return nil, "the instance's entry holds other resources than its class"
		}
		return e, ""
	}
	return nil, fmt.Sprintf("the allocation record has no entry for the instance at epoch %d", inst.Spec.Epoch)
}

// canonical is rl by name, each quantity in its canonical form, as the
// cell compares them.
func canonical(rl corev1.ResourceList) map[string]string {
	out := make(map[string]string, len(rl))
	for k, q := range rl {
		out[string(k)] = q.String()
	}
	return out
}
