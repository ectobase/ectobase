// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package hostscheduler binds the instances delivered to a cell to the
// cell's hosts, and computes the capacity those hosts offer.
package hostscheduler

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/pkg/netclass"
)

// HostInfo is a live host as the host scheduler sees it.
type HostInfo struct {
	Name string
	// UID is the Host's incarnation.
	UID types.UID
	// NotReady is set if the Host is not Ready: its machine runtime fails
	// its check, so ProviderFit refuses it.
	NotReady bool
	// Capacity is the host's spec.resources.
	Capacity corev1.ResourceList
	// Used sums spec.class.resources over the instances bound to the host.
	Used corev1.ResourceList
	// Labels are the Host's labels: its migration capability and group.
	Labels map[string]string
	// NetworkPlugins are the Host's status.networkPlugins.
	NetworkPlugins []netclass.Plugin
	// UnreadyPlugins names those of NetworkPlugins that fail their check.
	UnreadyPlugins []string
	// VolumePlugins are the Host's status.volumePlugins.
	VolumePlugins []runtimev1alpha1.VolumePlugin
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
// Terminating instances count: they hold their host until their computelet has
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

// LiveHosts returns the cell's hosts that are eligible at now
// (hosteligibility.Eligible: Lease live, not Lost, not quarantined, not
// draining, Ready), each with its Lease the Lease named after it, and with
// their usage from used. live is a liveness.Observer's Live at the local
// time, now: a Lease's renewTime is never compared with the local clock.
// cfg is the cell's configuration.
func LiveHosts(hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, used map[string]corev1.ResourceList, live func(*coordinationv1.Lease) bool,
	now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) []HostInfo {
	return LiveRecordedHosts(hosts, leases, nil, used, live, now, cfg)
}

// LiveRecordedHosts is LiveHosts that also leaves out a host whose
// allocation record, in records by host name, runs a lost-host quarantine
// (lostQuarantineUntil; hosteligibility.Eligible).
func LiveRecordedHosts(hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, records map[string]*runtimev1alpha1.HostAllocation,
	used map[string]corev1.ResourceList, live func(*coordinationv1.Lease) bool, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) []HostInfo {
	return slices.DeleteFunc(inServiceHosts(hosts, leases, records, used, live, now, cfg), func(h HostInfo) bool { return h.NotReady })
}

// inServiceHosts is LiveRecordedHosts with the hosts that are not Ready, so
// marked (hosteligibility.InService): the scheduler tells of one that would
// take an instance but for its machine runtime.
func inServiceHosts(hosts []runtimev1alpha1.Host, leases []coordinationv1.Lease, records map[string]*runtimev1alpha1.HostAllocation,
	used map[string]corev1.ResourceList, live func(*coordinationv1.Lease) bool, now time.Time, cfg runtimev1alpha1.CellConfigurationSpec) []HostInfo {
	byName := make(map[string]*coordinationv1.Lease, len(leases))
	for i := range leases {
		byName[leases[i].Name] = &leases[i]
	}
	var infos []HostInfo
	for i := range hosts {
		h := &hosts[i]
		if !hosteligibility.InService(h, byName[h.Name], records[h.Name], live, now, cfg) {
			continue
		}
		info := HostInfo{Name: h.Name, UID: h.UID, NotReady: !meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady), Capacity: h.Spec.Resources, Used: used[h.Name], Labels: h.Labels, VolumePlugins: h.Status.VolumePlugins}
		for _, p := range h.Status.NetworkPlugins {
			info.NetworkPlugins = append(info.NetworkPlugins, netclass.FromHost(p))
			if !p.Ready {
				info.UnreadyPlugins = append(info.UnreadyPlugins, p.Name)
			}
		}
		infos = append(infos, info)
	}
	return infos
}

// Bindable reports whether inst may be bound to a host. It must be unbound,
// Active, a migration target or an execution (never an assignment), and not
// terminating, and every grant it names must have a Ready copy: a network
// grant at the instance's epoch and owned by the instance (see grantOf), a
// volume grant for this instance (see volumeReadyFor). nets and vols hold the
// grant copies by name.
func Bindable(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) bool {
	switch inst.Spec.Role {
	case runtimev1alpha1.RoleActive, runtimev1alpha1.RoleMigrationTarget, runtimev1alpha1.RoleExecution:
	default:
		return false
	}
	if inst.Spec.HostRef != nil || !inst.DeletionTimestamp.IsZero() {
		return false
	}
	for _, iface := range inst.Spec.Interfaces {
		na, ok := nets[iface.AttachmentName]
		if !ok || !grantOf(na, inst) || !readyAt(na.Status.Phase, na.Spec.Epoch, inst.Spec.Epoch) {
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

// ClassCapacity is what a cell reports for one machine class.
type ClassCapacity struct {
	Name        string
	Allocatable int64
	Allocated   int64
}

// Capacity computes a cell's capacity per class from its live hosts and its
// instances:
//   - allocated(c) is the instances of class c, bound or queued, not terminating
//   - allocatable(c) is max(0, Σ_h fits_h(c) − queued(c)), queued(c) being
//     those of them that still need a host's room
//
// A delegated Machine counts as its assignment, once, as in central's own
// count: its executions are how the cell runs it. The assignment has no host
// itself, so it needs room unless its current execution holds one (runs).
//
// classes maps every class to report to its resources. The result is sorted
// by class name.
func Capacity(hosts []HostInfo, instances []runtimev1alpha1.MachineInstance, classes map[string]corev1.ResourceList) []ClassCapacity {
	// The executions that hold a host, by assignment and epoch.
	type execution struct {
		assignment types.UID
		epoch      int64
	}
	bound := sets.New[execution]()
	for i := range instances {
		if s := &instances[i].Spec; s.Role == runtimev1alpha1.RoleExecution && s.AssignmentRef != nil && s.HostRef != nil {
			bound.Insert(execution{s.AssignmentRef.UID, s.Epoch})
		}
	}
	// runs: assignment inst's current execution holds a host. An execution of
	// another epoch does not count, nor one whose epoch ended, released or
	// frozen: the Machine needs room again, and what the old execution still
	// holds is out of the free count.
	runs := func(inst *runtimev1alpha1.MachineInstance) bool {
		e := inst.Status.Execution
		return inst.Spec.Role == runtimev1alpha1.RoleAssignment && e != nil && e.FenceReason == "" && e.Release == nil &&
			bound.Has(execution{types.UID(inst.Labels[runtimev1alpha1.LabelCentralUID]), e.Epoch})
	}
	allocated, queued := map[string]int64{}, map[string]int64{}
	for i := range instances {
		inst := &instances[i]
		if !inst.DeletionTimestamp.IsZero() || inst.Spec.Role == runtimev1alpha1.RoleExecution {
			continue
		}
		allocated[inst.Spec.Class.Name]++
		if inst.Spec.HostRef == nil && !runs(inst) {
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

// SiblingHosts returns the hosts the instance copies of inst's Machine (its
// runtime.ectobase.dev/machine-uid label) other than inst are bound to,
// terminating ones included. A migration never lands on its source's host
// (migration spec §3.2, §3a.4), and an epoch never shares a host with
// another of its Machine. An instance without the label has none.
func SiblingHosts(inst *runtimev1alpha1.MachineInstance, instances []runtimev1alpha1.MachineInstance) sets.Set[string] {
	hosts := sets.New[string]()
	machine := inst.Labels[runtimev1alpha1.LabelMachineUID]
	if machine == "" {
		return hosts
	}
	for i := range instances {
		other := &instances[i]
		if other.UID == inst.UID || other.Labels[runtimev1alpha1.LabelMachineUID] != machine || other.Spec.HostRef == nil {
			continue
		}
		hosts.Insert(other.Spec.HostRef.Name)
	}
	return hosts
}

// Eligible returns the hosts among hosts inst may be bound to (migration
// spec §3.2): none of its siblings' hosts, nor a host that rejected it for
// want of room (RejectedHosts); and, for a MigrationTarget, only a
// host that can receive a live migration from its source's group (see
// MigrationCompatible), and only the host its targetHostRef names, if it
// names one. An Active instance's targetHostRef (an offline migration's
// hint) is a preference, which Place honours.
func Eligible(hosts []HostInfo, inst *runtimev1alpha1.MachineInstance, siblings sets.Set[string]) []HostInfo {
	target := inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget
	rejected := RejectedHosts(inst)
	var out []HostInfo
	for _, h := range hosts {
		switch {
		case siblings.Has(h.Name), rejected.Has(h.Name):
		case target && inst.Spec.TargetHostRef != nil && inst.Spec.TargetHostRef.Name != h.Name:
		case target && !MigrationCompatible(h, inst.Spec.MigrationGroup):
		default:
			out = append(out, h)
		}
	}
	return out
}

// Place returns the host to bind inst to among hosts, given its siblings'
// hosts (see Eligible, Choose), and false if there is none. A live target's
// host hint is a requirement: an attempt that finds no target rolls back. An
// Active instance's hint is a preference: the hint host if it is eligible
// and has room, else any. That instance is an offline migration's new epoch,
// whose source is stopped and fenced: a hint naming a full or missing host
// must not strand it.
func Place(hosts []HostInfo, inst *runtimev1alpha1.MachineInstance, siblings sets.Set[string]) (string, bool) {
	eligible := Eligible(hosts, inst, siblings)
	if ref := inst.Spec.TargetHostRef; ref != nil && inst.Spec.Role != runtimev1alpha1.RoleMigrationTarget {
		for _, h := range eligible {
			if h.Name == ref.Name {
				if name, ok := Choose([]HostInfo{h}, inst.Spec.Class.Resources); ok {
					return name, true
				}
			}
		}
	}
	return Choose(eligible, inst.Spec.Class.Resources)
}

// MigrationCompatible reports whether h can receive a live migration from a
// host of group: it is labelled live-migration=true and its migration group
// is group, which must not be empty (an empty group promises nothing).
func MigrationCompatible(h HostInfo, group string) bool {
	return group != "" && h.Labels[runtimev1alpha1.LabelLiveMigration] == "true" && h.Labels[runtimev1alpha1.LabelMigrationGroup] == group
}

// LiveTargetMessage says, for a live migration's target inst, why no host
// of hosts can receive it: none of them is labelled live-migration=true
// with inst's migration group (MigrationCompatible). It names each host and
// what it lacks: the label, which its computelet sets only for a
// MachineRuntime with the whole live-migration protocol (design §4.24), or
// the group. It is "" for any other instance, or when a host is compatible
// (room is then the question, NoFitMessage's).
func LiveTargetMessage(hosts []HostInfo, inst *runtimev1alpha1.MachineInstance) string {
	if ref := inst.Spec.TargetHostRef; ref != nil {
		hosts = slices.DeleteFunc(slices.Clone(hosts), func(h HostInfo) bool { return h.Name != ref.Name })
	}
	if inst.Spec.Role != runtimev1alpha1.RoleMigrationTarget || slices.ContainsFunc(hosts, func(h HostInfo) bool {
		return MigrationCompatible(h, inst.Spec.MigrationGroup)
	}) {
		return ""
	}
	var parts []string
	for _, h := range slices.SortedFunc(slices.Values(hosts), func(a, b HostInfo) int { return strings.Compare(a.Name, b.Name) }) {
		switch {
		case h.Labels[runtimev1alpha1.LabelLiveMigration] != "true":
			parts = append(parts, fmt.Sprintf("%s: its MachineRuntime does not support live migration (no %s=true: it lacks %s, %s or %s)",
				h.Name, runtimev1alpha1.LabelLiveMigration, capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive))
		default:
			parts = append(parts, fmt.Sprintf("%s: migration group %q", h.Name, h.Labels[runtimev1alpha1.LabelMigrationGroup]))
		}
	}
	if len(parts) == 0 {
		parts = append(parts, "no live host")
	}
	return fmt.Sprintf("no host in migration group %q supports live migration: %s", inst.Spec.MigrationGroup, strings.Join(parts, "; "))
}

// NoFitMessage says why no host of cell takes inst.
func NoFitMessage(inst *runtimev1alpha1.MachineInstance, cell string) string {
	msg := fmt.Sprintf("no live host of cell %s has room for class %s", cell, inst.Spec.Class.Name)
	if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
		msg += fmt.Sprintf(" among the live-migration hosts of migration group %q", inst.Spec.MigrationGroup)
	}
	if ref := inst.Spec.TargetHostRef; ref != nil && inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
		msg += fmt.Sprintf(" on host %s, which the migration asks for", ref.Name)
	}
	if hint := RejectedHint(inst, cell); hint != "" {
		msg += "; " + hint
	}
	return msg
}

// RejectedHint names the hosts that rejected inst (RejectedHosts) and how to
// move it on, or is empty when none did.
func RejectedHint(inst *runtimev1alpha1.MachineInstance, cell string) string {
	rejected := RejectedHosts(inst)
	if rejected.Len() == 0 {
		return ""
	}
	if inst.Spec.Role == runtimev1alpha1.RoleExecution {
		// Its epoch is the cell's: the Machine's annotation cannot name it.
		return fmt.Sprintf("hosts %s rejected it for want of room, and never take it at epoch %d: add capacity to cell %s",
			strings.Join(sets.List(rejected), ", "), inst.Spec.Epoch, cell)
	}
	return fmt.Sprintf("hosts %s rejected it for want of room, and never take it at epoch %d: add capacity to cell %s, or an operator can annotate the Machine %s=%d to move it to a new epoch",
		strings.Join(sets.List(rejected), ", "), inst.Spec.Epoch, cell, computev1alpha1.AnnotationRecover, inst.Spec.Epoch)
}

// Rejected reports whether inst's host rejected it for want of room
// (terminated-recovery spec §3): bound, its Ready False with reason NoFit
// reported by the host it is bound to (status.host), at whatever generation.
// Its binding is then leaving (binding.Facts.Leaving); the host scheduler
// takes it back once nothing is held (see Reconciler.takeBack).
func Rejected(inst *runtimev1alpha1.MachineInstance) bool {
	return binding.Of(inst, false).Rejected
}

// RejectedHosts returns the hosts inst's AnnotationRejectedHosts names: each
// rejected it, and released, so tombstoned, the holders it had acquired for
// it there: none binds it again.
func RejectedHosts(inst *runtimev1alpha1.MachineInstance) sets.Set[string] {
	hosts := sets.New[string]()
	for _, h := range strings.Split(inst.Annotations[runtimev1alpha1.AnnotationRejectedHosts], ",") {
		if h = strings.TrimSpace(h); h != "" {
			hosts.Insert(h)
		}
	}
	return hosts
}
