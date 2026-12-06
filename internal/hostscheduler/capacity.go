// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostscheduler binds the instances delivered to a pool cluster to
// the hosts of their pool, and computes the capacity those hosts offer.
package hostscheduler

import (
	"maps"
	"slices"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// HostInfo is a live host as the host scheduler sees it.
type HostInfo struct {
	Name string
	// Capacity is the host's spec.resources.
	Capacity corev1.ResourceList
	// Used sums spec.class.resources over the instances bound to the host.
	Used corev1.ResourceList
}

// Expiry returns when a host's Lease stops being live: its renewTime plus its
// leaseDurationSeconds. ok is false for a lease that was never renewed.
func Expiry(lease *coordinationv1.Lease) (time.Time, bool) {
	if lease == nil || lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return time.Time{}, false
	}
	return lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second), true
}

// Live reports whether a host whose Lease is lease is live at now: its Lease
// expires in the future. A host without a Lease is not live.
func Live(lease *coordinationv1.Lease, now time.Time) bool {
	expiry, ok := Expiry(lease)
	return ok && expiry.After(now)
}

// BecameLive reports whether a host's Lease went from stale, or absent, to
// live at now: old is the Lease before the change (nil on creation), new
// after it. A heartbeat renewing a live Lease is not a change that makes room.
func BecameLive(old, new *coordinationv1.Lease, now time.Time) bool {
	return Live(new, now) && (old == nil || !Live(old, now))
}

// Free returns the host's capacity minus its usage, for cpu and memory. It
// may be negative.
func Free(h HostInfo) corev1.ResourceList {
	free := corev1.ResourceList{}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		q := h.Capacity[name].DeepCopy()
		if used, ok := h.Used[name]; ok {
			q.Sub(used)
		}
		free[name] = q
	}
	return free
}

// FitCount returns how many instances of a class with the given resources fit
// into free: floor(min(free cpu / class cpu, free memory / class memory)). A
// class without positive cpu and memory fits nowhere.
func FitCount(free, class corev1.ResourceList) int64 {
	cpu, mem := class.Cpu().MilliValue(), class.Memory().Value()
	if cpu <= 0 || mem <= 0 {
		return 0
	}
	return max(0, min(free.Cpu().MilliValue()/cpu, free.Memory().Value()/mem))
}

// Allocation is the share of the host already used: the mean of used/capacity
// over cpu and memory. A resource the host does not offer counts as fully used.
func Allocation(h HostInfo) float64 {
	share := func(name corev1.ResourceName) float64 {
		capacity, used := h.Capacity[name], h.Used[name]
		if capacity.Sign() <= 0 {
			return 1
		}
		return used.AsApproximateFloat64() / capacity.AsApproximateFloat64()
	}
	return (share(corev1.ResourceCPU) + share(corev1.ResourceMemory)) / 2
}

// Choose returns, among the hosts a class with the given resources fits on,
// the most allocated one: bin-packing keeps large holes open for large
// classes. Ties go to the lexically smallest name. ok is false if it fits on
// none.
func Choose(hosts []HostInfo, class corev1.ResourceList) (string, bool) {
	var (
		best      string
		bestShare float64
		found     bool
	)
	for _, h := range hosts {
		if FitCount(Free(h), class) < 1 {
			continue
		}
		share := Allocation(h)
		if !found || share > bestShare || (share == bestShare && h.Name < best) {
			best, bestShare, found = h.Name, share, true
		}
	}
	return best, found
}

// Usage sums spec.class.resources per host over the instances bound to one.
// Terminating instances count: they hold their host until their poollet has
// released them.
func Usage(instances []runtimev1alpha1.MachineInstance) map[string]corev1.ResourceList {
	used := map[string]corev1.ResourceList{}
	for i := range instances {
		if ref := instances[i].Spec.HostRef; ref != nil {
			AddUsage(used, ref.Name, instances[i].Spec.Class.Resources)
		}
	}
	return used
}

// AddUsage adds resources to host's entry in used.
func AddUsage(used map[string]corev1.ResourceList, host string, resources corev1.ResourceList) {
	sum := used[host]
	if sum == nil {
		sum = corev1.ResourceList{}
		used[host] = sum
	}
	for name, q := range resources {
		total := sum[name]
		total.Add(q)
		sum[name] = total
	}
}

// LiveHosts returns the hosts labelled with pool whose Lease (the Lease named
// after the host) is live at now and that are not Lost, with their usage from
// used. A Lost host stays out until an operator clears its condition, even
// once its Lease is live again: its instances may have moved on.
func LiveHosts(pool string, hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, used map[string]corev1.ResourceList, now time.Time) []HostInfo {
	byName := make(map[string]*coordinationv1.Lease, len(leases))
	for i := range leases {
		byName[leases[i].Name] = &leases[i]
	}
	var live []HostInfo
	for i := range hosts {
		h := &hosts[i]
		if h.Labels[runtimev1alpha1.LabelPool] != pool || HostLost(h) || !Live(byName[h.Name], now) {
			continue
		}
		live = append(live, HostInfo{Name: h.Name, Capacity: h.Spec.Resources, Used: used[h.Name]})
	}
	return live
}

// HostLost reports whether the hostwatch declared h lost (Lost=True). The
// host scheduler binds nothing to a lost host, and the capacity reporter
// counts none of its room.
func HostLost(h *runtimev1alpha1.Host) bool {
	return meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionLost)
}

// Bindable reports whether inst may be bound to a host. It must be unbound,
// Active, and not terminating, and every grant it names must have a Ready
// copy: a network grant at the instance's epoch, a volume grant for this
// instance (see volumeReadyFor). nets and vols hold the grant copies by name.
func Bindable(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) bool {
	if inst.Spec.HostRef != nil || inst.Spec.Role != runtimev1alpha1.RoleActive || !inst.DeletionTimestamp.IsZero() {
		return false
	}
	for _, iface := range inst.Spec.Interfaces {
		na, ok := nets[iface.AttachmentName]
		if !ok || !readyAt(na.Status.Phase, na.Spec.Epoch, inst.Spec.Epoch) {
			return false
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va, ok := vols[vol.AttachmentName]
		if !ok || !volumeReadyFor(va, inst) {
			return false
		}
	}
	return true
}

// volumeReadyFor reports whether a volume grant copy is Ready for inst and
// not being deleted. Its epoch is the volume's, taken from the Volume's
// counter in central, not the instance's, so the copy is matched to inst by
// its instanceName instead, which names inst at its epoch. A Machine
// re-created under its name reuses that name, so the copy must also be owned
// by inst (see grantOf).
func volumeReadyFor(va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance) bool {
	return va.DeletionTimestamp.IsZero() && va.Status.Phase == runtimev1alpha1.GrantPhaseReady &&
		va.Spec.InstanceName == inst.Name && grantOf(va, inst)
}

// grantOf reports whether the grant copy belongs to inst: an owner reference
// carries inst's UID. The broker owns every grant copy it delivers by its
// instance copy, and a Machine re-created under its name gets a new instance
// copy, so a lingering copy of the earlier incarnation never matches.
func grantOf(grant metav1.Object, inst *runtimev1alpha1.MachineInstance) bool {
	return slices.ContainsFunc(grant.GetOwnerReferences(), func(ref metav1.OwnerReference) bool {
		return ref.UID == inst.UID
	})
}

func readyAt(phase runtimev1alpha1.GrantPhase, grantEpoch, epoch int64) bool {
	return phase == runtimev1alpha1.GrantPhaseReady && grantEpoch == epoch
}

// ClassCapacity is what a pool reports for one machine class.
type ClassCapacity struct {
	Name        string
	Allocatable int64
	Allocated   int64
}

// Capacity computes a pool's capacity per class from its live hosts and its
// instances:
//   - allocated(c) is the instances of class c, bound or queued, not terminating
//   - allocatable(c) is max(0, Σ_h fits_h(c) − queued_unbound(c))
//
// classes maps every class to report to its resources. The result is sorted
// by class name.
func Capacity(hosts []HostInfo, instances []runtimev1alpha1.MachineInstance, classes map[string]corev1.ResourceList) []ClassCapacity {
	allocated, queued := map[string]int64{}, map[string]int64{}
	for i := range instances {
		inst := &instances[i]
		if !inst.DeletionTimestamp.IsZero() {
			continue
		}
		allocated[inst.Spec.Class.Name]++
		if inst.Spec.HostRef == nil {
			queued[inst.Spec.Class.Name]++
		}
	}
	report := make([]ClassCapacity, 0, len(classes))
	for _, name := range slices.Sorted(maps.Keys(classes)) {
		var fits int64
		for _, h := range hosts {
			fits += FitCount(Free(h), classes[name])
		}
		report = append(report, ClassCapacity{
			Name:        name,
			Allocatable: max(0, fits-queued[name]),
			Allocated:   allocated[name],
		})
	}
	return report
}
