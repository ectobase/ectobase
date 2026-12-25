// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hosteligibility is the cell's one host-eligibility predicate
// (cell-controllers spec §4): the host scheduler, the capacity reporter,
// the health report's schedulable count and SchedulingReady all decide
// with it, and with the cell's CellConfiguration.
package hosteligibility

import (
	"slices"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// Eligible reports whether h may take new work at now: it is InService and
// Ready. A Ready condition never compensates for an expired Lease: the
// computelet that wrote it may be gone.
func Eligible(h *runtimev1alpha1.Host, lease *coordinationv1.Lease, renewed func(*coordinationv1.Lease) bool) bool {
	return InService(h, lease, renewed) &&
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)
}

// InService reports whether h would take new work at now were it Ready (its
// computelet's machine runtime passes its check): its Lease was seen
// renewed (renewed, the caller's liveness.Observer.Renewed at the local
// time: a Lease's renewTime is another process's clock, and a renewTime
// only found at a start may have been written long ago by a computelet
// that is gone; a Lease that is missing is not renewed) and h is neither Lost
// nor draining. The Lease counts only when its holder names h's current
// incarnation (hostlease.Of, cell allocation and fencing design §4.21). A
// host without a generation to work under takes nothing (Reference).
func InService(h *runtimev1alpha1.Host, lease *coordinationv1.Lease, renewed func(*coordinationv1.Lease) bool) bool {
	lease = hostlease.Of(h.UID, lease)
	return lease != nil && renewed(lease) && Reference(h) != nil &&
		!Lost(h) &&
		!h.Spec.Drain
}

// Reference is what a binding to h made now refers to: h's incarnation and
// generation. It is nil while h has no generation, or has one that is over: its
// computelet takes another one before anything runs there.
func Reference(h *runtimev1alpha1.Host) *runtimev1alpha1.HostReference {
	g := h.Status.HostGeneration
	if g == nil || g.Name == h.Status.EndedHostGeneration {
		return nil
	}
	return &runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID, Generation: g.Name}
}

// Over reports whether the generation that ref names is over (M5 contracts,
// 13.17.9): h, a fresh read of ref's Host, is gone (nil) or another incarnation,
// has another generation or none, or its generation is marked as ended. What is
// over stays over.
func Over(h *runtimev1alpha1.Host, ref runtimev1alpha1.HostReference) bool {
	if h == nil || h.UID != ref.UID {
		return true
	}
	g := h.Status.HostGeneration
	return g == nil || g.Name != ref.Generation || h.Status.EndedHostGeneration == ref.Generation
}

// OrderedEnd is the binding of inst whose generation is ordered to end, nil if
// there is no order that is still open (M5 contracts, 13.17.12). The order is
// central's label, or in a cell the word of its recovery in the record of an
// assignment. It counts only for the generation that inst is bound to: an
// assignment's is that of its execution. ref is that binding: a copy's
// spec.hostRef, or what central reflects of it.
func OrderedEnd(inst *runtimev1alpha1.MachineInstance, ref *runtimev1alpha1.HostReference) *runtimev1alpha1.HostReference {
	own := false
	if inst.Spec.Role == runtimev1alpha1.RoleAssignment {
		if ref = nil; inst.Status.Execution != nil {
			ref, own = inst.Status.Execution.HostRef, inst.Status.Execution.EndHostGeneration
		}
	}
	if ref == nil || !own && inst.Labels[runtimev1alpha1.LabelEndHostGeneration] != ref.Generation || Ended(inst, *ref) {
		return nil
	}
	return ref
}

// Ended reports whether inst has the hostwatch's answer that the generation of
// ref, the binding that is asked about, is over. An answer about another one,
// which the instance was bound to before, says nothing.
func Ended(inst *runtimev1alpha1.MachineInstance, ref runtimev1alpha1.HostReference) bool {
	return inst.Status.EndedHostGeneration != "" && inst.Status.EndedHostGeneration == ref.Generation
}

// Lost reports whether the hostwatch declared h lost (Lost=True), and h has not
// returned since.
func Lost(h *runtimev1alpha1.Host) bool {
	return meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost)
}

// FenceAddresses returns the storage addresses that the Fence of a lost host
// cuts off beside its epoch: those of the incarnation ref names while it is
// Lost, but none that a Host which is not Lost reports as well. A VIP moves
// to a healthy host when its host is lost, and a docker0 address is on every
// host: fencing one cuts off healthy hosts. A host that came back or was
// deleted has none. hosts are all of the cell's, read past the cache.
func FenceAddresses(ref runtimev1alpha1.HostReference, hosts []runtimev1alpha1.Host) []string {
	var addresses []string
	elsewhere := sets.New[string]()
	for i := range hosts {
		switch h := &hosts[i]; {
		case !Lost(h):
			elsewhere.Insert(h.Status.Addresses...)
		case h.Name == ref.Name && h.UID == ref.UID:
			addresses = h.Status.Addresses
		}
	}
	return slices.DeleteFunc(slices.Clone(addresses), elsewhere.Has)
}
