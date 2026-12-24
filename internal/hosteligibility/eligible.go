// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hosteligibility is the cell's one host-eligibility predicate
// (cell-controllers spec §4): the host scheduler, the capacity reporter,
// the health report's schedulable count and SchedulingReady all decide
// with it, and with the cell's CellConfiguration.
package hosteligibility

import (
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// Eligible reports whether h may take new work at now: it is InService and
// Ready. A Ready condition never compensates for an expired Lease: the
// computelet that wrote it may be gone.
func Eligible(h *runtimev1alpha1.Host, lease *coordinationv1.Lease, rec *runtimev1alpha1.HostAllocation, renewed func(*coordinationv1.Lease) bool,
	now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) bool {
	return InService(h, lease, rec, renewed, now, cfg) &&
		meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)
}

// InService reports whether h would take new work at now were it Ready (its
// computelet's machine runtime passes its check): its Lease was seen
// renewed (renewed, the caller's liveness.Observer.Renewed at the local
// time: a Lease's renewTime is another process's clock, and a renewTime
// only found at a start may have been written long ago by a computelet
// that is gone; a Lease that is missing is not renewed) and h is not Lost,
// not in its lost-host quarantine and not draining. The Lease counts only
// when its holder names h's current incarnation (hostlease.Of, cell
// allocation and fencing design §4.21), and the lost-host quarantine is the
// later of h's own and the one its allocation record rec carries across
// incarnations (lostQuarantineUntil); rec may be nil. A host without a
// generation to work under takes nothing (Reference).
func InService(h *runtimev1alpha1.Host, lease *coordinationv1.Lease, rec *runtimev1alpha1.HostAllocation, renewed func(*coordinationv1.Lease) bool,
	now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) bool {
	lease = hostlease.Of(h.UID, lease)
	return lease != nil && renewed(lease) && Reference(h) != nil &&
		!Lost(h) &&
		!Quarantined(h, now, cfg) &&
		(rec == nil || rec.Spec.LostQuarantineUntil == nil || !now.Before(rec.Spec.LostQuarantineUntil.Time)) &&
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

// Lost reports whether the hostwatch declared h lost (Lost=True). A Lost
// host stays out until an operator clears its condition, even once its
// Lease is live again: its instances may have moved on.
func Lost(h *runtimev1alpha1.Host) bool {
	return meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost)
}

// Quarantined reports whether h is in quarantine at now: before
// QuarantineEnd. A host in quarantine binds nothing, even once an operator
// cleared Lost and it is Ready again: fencing its storage addresses (a lost
// host's Fence) may have blocklisted them for that long, and unfencing does
// not lift that.
func Quarantined(h *runtimev1alpha1.Host, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) bool {
	end, ok := QuarantineEnd(h, cfg)
	return ok && now.Before(end)
}

// QuarantineEnd returns when h's quarantine ends: the later of the end the
// hostwatch stamped when it declared h Lost (status.quarantineUntil, under
// the quarantine then in force) and status.lostAt plus cfg's quarantine. A
// cell admin shortening the quarantine never shortens the protection of a
// host already in it; lengthening it extends that protection
// (cell-controllers spec §6.3). ok is false for a host never declared Lost.
func QuarantineEnd(h *runtimev1alpha1.Host, cfg runtimev1alpha1.CellConfigurationSpec) (time.Time, bool) {
	var end time.Time
	if h.Status.LostAt != nil {
		end = h.Status.LostAt.Add(cfg.LostHostQuarantine.Duration)
	}
	if u := h.Status.QuarantineUntil; u != nil && u.After(end) {
		end = u.Time
	}
	return end, h.Status.LostAt != nil || h.Status.QuarantineUntil != nil
}

// NextQuarantineEnd returns how long after now the first of hosts in
// quarantine leaves it, so a controller can look again then without any
// event; 0 when none is in quarantine.
func NextQuarantineEnd(hosts []runtimev1alpha1.Host, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) time.Duration {
	var next time.Duration
	for i := range hosts {
		if end, ok := QuarantineEnd(&hosts[i], cfg); ok && now.Before(end) {
			if left := end.Sub(now); next == 0 || left < next {
				next = left
			}
		}
	}
	return next
}

// NextRecordQuarantineEnd returns how long after now the first of records'
// lost-host quarantines (lostQuarantineUntil, which Eligible honours as
// its Host's own) ends; 0 when none runs. NextQuarantineEnd sees only the
// Hosts': a name whose record carries an earlier incarnation's quarantine
// makes no event when it ends either.
func NextRecordQuarantineEnd(records map[string]*runtimev1alpha1.HostAllocation, now time.Time) time.Duration {
	var next time.Duration
	for _, rec := range records {
		if u := rec.Spec.LostQuarantineUntil; u != nil && now.Before(u.Time) {
			if left := u.Sub(now); next == 0 || left < next {
				next = left
			}
		}
	}
	return next
}

// Sooner is the sooner of two waits, 0 being none.
func Sooner(a, b time.Duration) time.Duration {
	if a == 0 || (b != 0 && b < a) {
		return b
	}
	return a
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
