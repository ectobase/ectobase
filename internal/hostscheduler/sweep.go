// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// DefaultSweepPeriod is how often the allocation sweep takes a full
// snapshot after its first (design §4.11: proposed, to be set from the
// sweep-duration measurement).
const DefaultSweepPeriod = 10 * time.Minute

// sweepRetry is how soon a sweep that did not complete is taken again.
const sweepRetry = 10 * time.Second

var (
	snapshotRetries = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ectobase_cell_snapshot_retries_total",
		Help: "Allocation snapshots discarded and taken again: a LIST answered at another revision, compacted, or failed (design §4.11).",
	})
	unallocatedBindings = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_cell_unallocated_bindings",
		Help: "Instances bound to a Host's current incarnation without an entry in its record, at the last complete sweep (design §4.17).",
	})
)

func init() { metrics.Registry.MustRegister(snapshotRetries, unallocatedBindings) }

// HostClass is what the sweep found of one host name (design §4.17).
type HostClass string

// The host classes. An inconsistent class is a quarantine reason.
const (
	// ClassConsistent: the record of the current incarnation explains
	// every binding to it, or there is neither a record nor a binding.
	ClassConsistent HostClass = "Consistent"
	// ClassRetired: the record is of an incarnation the Host no longer
	// has (or the Host is gone); its retirement is the record reconcile's.
	ClassRetired HostClass = "Retired"
	// The allocation inconsistencies, each a quarantine reason.
	ClassMissingRecord      = HostClass(runtimev1alpha1.QuarantineMissingRecord)
	ClassMissingReservation = HostClass(runtimev1alpha1.QuarantineMissingReservation)
	ClassEntryMismatch      = HostClass(runtimev1alpha1.QuarantineEntryMismatch)
)

// Inconsistent says whether c is an allocation inconsistency.
func (c HostClass) Inconsistent() bool {
	return c == ClassMissingRecord || c == ClassMissingReservation || c == ClassEntryMismatch
}

// EntryRef names an entry, and the instance copy it is for.
type EntryRef struct {
	Key      types.NamespacedName
	UID      types.UID
	Epoch    int64
	Iface    string
	Instance string
}

// Finding is the sweep's classification of one host name: its class, the
// work the per-host reconcile and placement have there, and why.
type Finding struct {
	Host  string
	Class HostClass
	// Why names the inconsistency, for the quarantine's message.
	Why string
	// Implicated are the bound instances the inconsistency is about: the
	// live reads that confirm it read them (design §4.11).
	Implicated []types.NamespacedName
	// Releasable entries: the instance is gone, unbound past its
	// reservation, or not bound here and not held.
	Releasable []EntryRef
	// Bindable Reserved entries, at their unbound instance's revision on an
	// eligible host: placement binds against them (adopt).
	Bindable []EntryRef
	// Void Reserved entries, at their instance's revision on an ineligible
	// host: the reservation is voided on the instance.
	Void []EntryRef
	// Confirm Reserved entries whose instance is bound here.
	Confirm []EntryRef
	// NICGrow: an interface of a bound instance, whose grant copy is not
	// labelled yet, that its entry holds no slot for (design §4.16 step 2).
	NICGrow []EntryRef
	// NICShrink: an entry's interface the instance no longer lists.
	NICShrink []EntryRef
	// StaleBindings counts instances bound to an earlier incarnation of
	// the name: lost incarnations (design §4.21), not inconsistencies.
	StaleBindings int
	// Unallocated counts bindings to the current incarnation without an
	// entry.
	Unallocated int
}

// classify classifies every host name the snapshot shows (a Host, a record
// or a binding names it), by name. eligible says whether a host could take
// a placement now; nil means every host could.
func classify(s *Snapshot, eligible func(host string) bool) map[string]Finding {
	hosts := map[string]*runtimev1alpha1.Host{}
	for i := range s.Hosts {
		hosts[s.Hosts[i].Name] = &s.Hosts[i]
	}
	records := map[string]*runtimev1alpha1.HostAllocation{}
	for i := range s.Records {
		records[s.Records[i].Name] = &s.Records[i]
	}
	instances := map[types.UID]*runtimev1alpha1.MachineInstance{}
	bound := map[string][]*runtimev1alpha1.MachineInstance{}
	for i := range s.Instances {
		inst := &s.Instances[i]
		instances[inst.UID] = inst
		if ref := inst.Spec.HostRef; ref != nil {
			bound[ref.Name] = append(bound[ref.Name], inst)
		}
	}
	grants := map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment{}
	for i := range s.Grants {
		grants[client.ObjectKeyFromObject(&s.Grants[i])] = &s.Grants[i]
	}
	names := map[string]bool{}
	for n := range hosts {
		names[n] = true
	}
	for n := range records {
		names[n] = true
	}
	for n := range bound {
		names[n] = true
	}
	out := map[string]Finding{}
	for n := range names {
		ok := eligible == nil || eligible(n)
		out[n] = classifyHost(n, hosts[n], records[n], bound[n], instances, grants, ok)
	}
	return out
}

// classifyHost classifies host name n: h its Host (nil if absent), rec its
// record (nil if none), bound the instances bound to any incarnation of n,
// instances every instance by UID, grants the network grant copies.
func classifyHost(n string, h *runtimev1alpha1.Host, rec *runtimev1alpha1.HostAllocation, bound []*runtimev1alpha1.MachineInstance,
	instances map[types.UID]*runtimev1alpha1.MachineInstance, grants map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment, eligible bool) Finding {
	f := Finding{Host: n, Class: ClassConsistent}
	var uid types.UID
	if h != nil {
		uid = h.UID
	}
	var current []*runtimev1alpha1.MachineInstance
	for _, inst := range bound {
		if h != nil && inst.Spec.HostRef.UID == uid {
			current = append(current, inst)
		} else {
			f.StaleBindings++
		}
	}
	sort.Slice(current, func(i, j int) bool {
		return current[i].Namespace+"/"+current[i].Name < current[j].Namespace+"/"+current[j].Name
	})
	switch {
	case rec == nil && len(current) == 0:
		return f
	case rec == nil:
		f.Class, f.Unallocated = ClassMissingRecord, len(current)
		for _, inst := range current {
			f.Implicated = append(f.Implicated, client.ObjectKeyFromObject(inst))
		}
		f.Why = fmt.Sprintf("no record, and %d instances bound to incarnation %s", len(current), uid)
		return f
	case h == nil || rec.Spec.HostUID != uid:
		f.Class = ClassRetired
		return f
	}
	type key struct {
		uid   types.UID
		epoch int64
	}
	entries := map[key]*runtimev1alpha1.AllocationEntry{}
	for i := range rec.Spec.Entries {
		entries[key{rec.Spec.Entries[i].InstanceUID, rec.Spec.Entries[i].Epoch}] = &rec.Spec.Entries[i]
	}
	// The bound instances: each needs an entry of its demand.
	var missing, mismatched []string
	for _, inst := range current {
		name := client.ObjectKeyFromObject(inst)
		e := entries[key{inst.UID, inst.Spec.Epoch}]
		if e == nil && roomTaken(inst, instances) {
			continue
		}
		if e == nil {
			missing = append(missing, name.String())
			f.Implicated = append(f.Implicated, name)
			f.Unallocated++
			continue
		}
		ref := EntryRef{Key: name, UID: inst.UID, Epoch: inst.Spec.Epoch, Instance: name.String()}
		if why := entryDiffers(e, inst, grants); why != "" {
			mismatched = append(mismatched, name.String()+": "+why)
			f.Implicated = append(f.Implicated, name)
			continue
		}
		if e.State == runtimev1alpha1.AllocationReserved {
			f.Confirm = append(f.Confirm, ref)
		}
		for _, iface := range inst.Spec.Interfaces {
			if !slices.ContainsFunc(e.Interfaces, func(a runtimev1alpha1.AllocationInterface) bool { return a.Name == iface.Name }) {
				r := ref
				r.Iface = iface.Name
				f.NICGrow = append(f.NICGrow, r)
			}
		}
		for _, a := range e.Interfaces {
			if !slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return i.Name == a.Name }) {
				r := ref
				r.Iface = a.Name
				f.NICShrink = append(f.NICShrink, r)
			}
		}
	}
	// The entries: what is not a bound instance's.
	for i := range rec.Spec.Entries {
		e := &rec.Spec.Entries[i]
		ref := EntryRef{Key: types.NamespacedName{Namespace: e.Instance.Namespace, Name: e.Instance.Name}, UID: e.InstanceUID, Epoch: e.Epoch,
			Instance: e.Instance.Namespace + "/" + e.Instance.Name}
		inst := instances[e.InstanceUID]
		here := inst != nil && inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == n && inst.Spec.HostRef.UID == uid
		switch {
		case here && inst.Spec.Epoch == e.Epoch:
			// A bound instance's, judged above.
		case inst == nil, inst.Spec.Epoch != e.Epoch:
			f.Releasable = append(f.Releasable, ref)
		case e.State == runtimev1alpha1.AllocationReserved && inst.Spec.HostRef == nil && inst.ResourceVersion == e.InstanceResourceVersion:
			if eligible {
				f.Bindable = append(f.Bindable, ref)
			} else {
				f.Void = append(f.Void, ref)
			}
		case e.State == runtimev1alpha1.AllocationReserved:
			f.Releasable = append(f.Releasable, ref)
		case !slices.Contains(inst.Finalizers, runtimev1alpha1.FinalizerComputelet):
			f.Releasable = append(f.Releasable, ref)
		}
	}
	switch {
	case len(missing) > 0:
		f.Class = ClassMissingReservation
		f.Why = "bound without an entry: " + strings.Join(missing, ", ")
	case len(mismatched) > 0:
		f.Class = ClassEntryMismatch
		f.Why = "entries that differ from their instances: " + strings.Join(mismatched, "; ")
	}
	return f
}

// roomTaken: inst, which has no entry, needs none. Central made it to hold a place for
// its Machine, and an assignment after it is there: the first run of that took the room
// over (delegation.TakesOver), and may have left the host again. One that is being
// deleted never gets its host's work either. Any other that only holds a place may still
// run here, so its host has to have it on record.
func roomTaken(inst *runtimev1alpha1.MachineInstance, instances map[types.UID]*runtimev1alpha1.MachineInstance) bool {
	if inst.Spec.Reservation == nil {
		return false
	}
	if !inst.DeletionTimestamp.IsZero() {
		return true
	}
	if inst.Spec.Role != runtimev1alpha1.RoleReservation {
		return false
	}
	for _, a := range instances {
		if a.Spec.Role == runtimev1alpha1.RoleAssignment && a.Namespace == inst.Namespace && a.Spec.MachineRef.UID == inst.Spec.MachineRef.UID && a.Spec.Epoch > inst.Spec.Epoch {
			return true
		}
	}
	return false
}

// entryDiffers says how e differs from the bound instance's demand ("" if
// it does not): its resources, its Machine, or a labelled grant's interface
// missing from e or on another plugin (design §4.17, items 2 and 3).
func entryDiffers(e *runtimev1alpha1.AllocationEntry, inst *runtimev1alpha1.MachineInstance,
	grants map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment) string {
	if !maps.Equal(quantityStrings(e.Resources), quantityStrings(inst.Spec.Class.Resources)) {
		return "resources"
	}
	if string(e.MachineUID) != inst.Labels[runtimev1alpha1.LabelMachineUID] {
		return "Machine"
	}
	for _, iface := range inst.Spec.Interfaces {
		g := grants[types.NamespacedName{Namespace: inst.Namespace, Name: iface.AttachmentName}]
		if g == nil || g.Labels[runtimev1alpha1.LabelHost] == "" {
			continue
		}
		i := slices.IndexFunc(e.Interfaces, func(a runtimev1alpha1.AllocationInterface) bool { return a.Name == iface.Name })
		if i < 0 {
			return "labelled interface " + iface.Name + " has no slot"
		}
		if e.Interfaces[i].Plugin != g.Spec.PluginName() {
			return "interface " + iface.Name + " is on plugin " + e.Interfaces[i].Plugin + ", its grant on " + g.Spec.PluginName()
		}
	}
	return ""
}

// quantityStrings is rl by name, each quantity in its canonical form (as
// the cell compares them).
func quantityStrings(rl corev1.ResourceList) map[string]string {
	out := map[string]string{}
	for k, q := range rl {
		out[string(k)] = q.String()
	}
	return out
}

// Sweep is the allocation sweep (design §4.11, §4.17): at the start of a
// tenure and every Period it takes a Snapshot, classifies every host, and
// quarantines each inconsistency a live read confirms. Placement waits for
// its first complete classification (Classified).
type Sweep struct {
	// Reader lists and reads past the cache (the manager's APIReader).
	Reader client.Reader
	// Client writes the quarantines (the scheduler's fenced client).
	Client client.Client
	// Period is the time between snapshots; zero means DefaultSweepPeriod.
	Period time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Gate, when set, is waited on before each classification (a test
	// seam).
	Gate <-chan struct{}

	classified atomic.Bool
}

// Classified says whether a classification completed in this tenure.
func (s *Sweep) Classified() bool { return s.classified.Load() }

// NeedLeaderElection: the sweep is the leader's.
func (s *Sweep) NeedLeaderElection() bool { return true }

// Start sweeps until ctx ends. A snapshot that cannot be taken leaves
// every class as it was, and the next is taken a period later.
func (s *Sweep) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("allocation-sweep")
	period := s.Period
	if period <= 0 {
		period = DefaultSweepPeriod
	}
	for {
		if s.Gate != nil {
			select {
			case <-s.Gate:
			case <-ctx.Done():
				return nil
			}
		}
		wait := period
		if err := s.Once(ctx); err != nil {
			log.Error(err, "the allocation sweep did not complete")
			wait = min(period, sweepRetry)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// Once takes one snapshot, classifies every host, and quarantines each
// inconsistency a live read confirms; once all of that succeeded,
// Classified is true.
func (s *Sweep) Once(ctx context.Context) error {
	snap, err := takeSnapshot(ctx, s.Reader, snapshotRetries.Inc)
	if err != nil {
		return err
	}
	findings := classify(snap, nil)
	unallocated := 0
	var failed []string
	for _, n := range slices.Sorted(maps.Keys(findings)) {
		f := findings[n]
		unallocated += f.Unallocated
		if f.Class != ClassMissingReservation && f.Class != ClassEntryMismatch {
			// A missing record is created quarantined by the record
			// reconcile; a retired one is retired there.
			continue
		}
		if err := s.quarantine(ctx, f); err != nil {
			failed = append(failed, n+": "+err.Error())
		}
	}
	unallocatedBindings.Set(float64(unallocated))
	if len(failed) > 0 {
		// Not complete: a host whose inconsistency is not quarantined
		// must not look classified.
		return fmt.Errorf("quarantining %d hosts: %s", len(failed), strings.Join(failed, "; "))
	}
	s.classified.Store(true)
	return nil
}

// quarantine confirms f by live reads (the record, the Host, the implicated
// instances and their grant copies, uncached) and, if the live objects
// still show it, sets the record's quarantine under a new nonce, in an
// update conditional on the record's revision as read. A record already
// quarantined for other reasons keeps them, and gains f's under a new
// nonce (reasons are independent); one quarantined for f's is left. A
// live read that disproves f sets
// nothing (design §4.11, §4.17).
func (s *Sweep) quarantine(ctx context.Context, f Finding) error {
	rec := &runtimev1alpha1.HostAllocation{}
	if err := s.Reader.Get(ctx, client.ObjectKey{Name: f.Host}, rec); err != nil {
		return client.IgnoreNotFound(err)
	}
	if rec.Spec.Quarantine.Has(runtimev1alpha1.QuarantineReason(f.Class)) {
		return nil
	}
	h := &runtimev1alpha1.Host{}
	if err := s.Reader.Get(ctx, client.ObjectKey{Name: f.Host}, h); err != nil {
		return client.IgnoreNotFound(err)
	}
	instances := map[types.UID]*runtimev1alpha1.MachineInstance{}
	grants := map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment{}
	var bound []*runtimev1alpha1.MachineInstance
	for _, key := range f.Implicated {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := s.Reader.Get(ctx, key, inst); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return err
		}
		instances[inst.UID] = inst
		if inst.Spec.HostRef != nil && inst.Spec.HostRef.Name == f.Host {
			bound = append(bound, inst)
		}
		for _, iface := range inst.Spec.Interfaces {
			g := &runtimev1alpha1.NetworkAttachment{}
			gk := types.NamespacedName{Namespace: inst.Namespace, Name: iface.AttachmentName}
			if err := s.Reader.Get(ctx, gk, g); apierrors.IsNotFound(err) {
				continue
			} else if err != nil {
				return err
			}
			grants[gk] = g
		}
	}
	// Only the implicated instances are judged: the others' entries are
	// not evidence either way.
	live := liveEntries(rec, instances)
	got := classifyHost(f.Host, h, live, bound, instances, grants, false)
	if got.Class != f.Class {
		logf.FromContext(ctx).Info("a live read disproved the snapshot's finding: no quarantine", "host", f.Host, "found", f.Class, "live", got.Class)
		return nil
	}
	nonce := string(uuid.NewUUID())
	for h.Status.Inventory != nil && h.Status.Inventory.AllocationNonce == nonce {
		nonce = string(uuid.NewUUID())
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	reason := runtimev1alpha1.QuarantineReason(got.Class)
	if q := rec.Spec.Quarantine; q != nil {
		// Reasons are independent (§4.17): a quarantine for another reason
		// keeps it, and gains this one, under a new nonce.
		rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: q.Reason, Reasons: append(slices.Clone(q.All()), reason),
			Message: truncate(q.Message+"; "+got.Why, 1024), Since: metav1.NewTime(now()), InventoryNonce: nonce}
	} else {
		rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: reason,
			Message: truncate(got.Why, 1024), Since: metav1.NewTime(now()), InventoryNonce: nonce}
	}
	if err := s.Client.Update(ctx, rec, client.FieldOwner(FieldManager)); err != nil {
		return fmt.Errorf("quarantining the record of host %s (%s): %w", f.Host, got.Class, err)
	}
	logf.FromContext(ctx).Info("quarantined an inconsistent host", "host", f.Host, "reason", got.Class, "why", got.Why)
	return nil
}

// liveEntries is rec with only the entries of the instances given (by UID),
// so that classifyHost judges only them.
func liveEntries(rec *runtimev1alpha1.HostAllocation, instances map[types.UID]*runtimev1alpha1.MachineInstance) *runtimev1alpha1.HostAllocation {
	out := rec.DeepCopy()
	out.Spec.Entries = slices.DeleteFunc(out.Spec.Entries, func(e runtimev1alpha1.AllocationEntry) bool { return instances[e.InstanceUID] == nil })
	return out
}

// truncate is s, at most n bytes.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
