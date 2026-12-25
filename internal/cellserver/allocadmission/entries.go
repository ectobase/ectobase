// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/delegation"
)

// finalizerComputelet is the computelet's hold on a copy.
const finalizerComputelet = "runtime.ectobase.dev/computelet"

// conditionLost is a Host's Lost condition.
const conditionLost = "Lost"

// entries admits the entry changes of a record update, each by its row of
// design §4.5: an entry added Reserved (Reserve) or adopted (Adopt, an
// admin's repair), one whose instanceResourceVersion moved (Re-reserve),
// one confirmed (Confirm), one whose interfaces changed while Bound (NIC
// grow, replace and shrink), one removed (Remove Reserved, Remove Bound).
// Capacity is checked on the record as it would be stored: a reservation
// and a capacity change, a quarantine or another reservation are writes to
// this one key, so etcd orders them and the check is atomic with the
// commit (§4.6 item 1).
func (p *Plugin) entries(ctx context.Context, a admission.Attributes, old, cur *runtimeapi.HostAllocation) error {
	stored := map[runtimeapi.EntryKey]*runtimeapi.AllocationEntry{}
	for i := range old.Spec.Entries {
		stored[old.Spec.Entries[i].Key()] = &old.Spec.Entries[i]
	}
	kept := map[runtimeapi.EntryKey]bool{}
	for i := range cur.Spec.Entries {
		e := &cur.Spec.Entries[i]
		kept[e.Key()] = true
		was, ok := stored[e.Key()]
		var err error
		switch {
		case !ok && old.DeletionTimestamp != nil:
			err = errors.New("the record is being deleted: it takes no new entry (review minor 5)")
		case !ok && e.Adopted:
			err = p.adopt(ctx, a, old, cur, e)
		case !ok && e.State != runtimeapi.AllocationReserved:
			err = errors.New("an entry is added Reserved, before its instance is bound (only a cell admin adopts a Bound one)")
		case !ok:
			err = p.reserve(ctx, cur, e)
		case was.State == runtimeapi.AllocationReserved && e.State == runtimeapi.AllocationBound:
			err = p.confirm(ctx, cur, e)
		case e.InstanceResourceVersion != was.InstanceResourceVersion:
			err = p.reserve(ctx, cur, e)
		case !slices.Equal(was.Interfaces, e.Interfaces):
			_, err = p.nicDelta(ctx, old, cur, was, e)
		}
		if err != nil {
			return fmt.Errorf("entry of instance %s/%s: %w", e.Instance.Namespace, e.Instance.Name, err)
		}
	}
	for k, e := range stored {
		if !kept[k] {
			if err := p.release(ctx, cur, e); err != nil {
				return fmt.Errorf("releasing the entry of instance %s/%s: %w", e.Instance.Namespace, e.Instance.Name, err)
			}
		}
	}
	return nil
}

// placeable: the record admits new consumption: neither quarantined nor
// behind the restore barrier, as stored nor as written.
func placeable(old, cur *runtimeapi.HostAllocation) error {
	for _, r := range []*runtimeapi.HostAllocation{old, cur} {
		if q := r.Spec.Quarantine; q != nil {
			return fmt.Errorf("the record is quarantined (%s): it admits no reservation, NIC grow or bind", q.Reason)
		}
		if r.Spec.RestorePending {
			return errors.New("the record is restorePending: it admits no reservation, NIC grow or bind until a cell admin clears the restore barrier")
		}
	}
	return nil
}

// fits: the record as it would be stored holds no more than its capacity
// in any dimension (cpu, memory, each finite plugin's slots with its
// foreign usage, no slot on a plugin the host lacks), no more than
// MaxAllocationEntries entries, and no more than MaxAllocationBytes as
// written, managedFields included. Only new consumption (Reserve, NIC grow)
// is held to it: a record near its budget still shrinks.
func fits(cur *runtimeapi.HostAllocation) error {
	if n := len(cur.Spec.Entries); n > runtimeapi.MaxAllocationEntries {
		return fmt.Errorf("the record holds at most %d entries", runtimeapi.MaxAllocationEntries)
	}
	if n := servedBytes(cur); n > runtimeapi.MaxAllocationBytes {
		return fmt.Errorf("the record would be %d bytes with its managedFields, over its size budget of %d (review I6)", n, runtimeapi.MaxAllocationBytes)
	}
	if dims := cur.Spec.Overcommitted(); len(dims) > 0 {
		return fmt.Errorf("it does not fit the record's capacity: the record would be Overcommitted in %s", strings.Join(dims, ", "))
	}
	return nil
}

// reserve: the Reserve and Re-reserve rows. The record is placeable and,
// as it would be stored, Overcommitted in no dimension (a reservation adds
// only, so that covers the stored record too); the entry is the only one
// of its Machine, and its interfaces' plugins are the host's;
// the Host is the record's incarnation and not Lost; and the instance, read
// now, has the entry's UID and epoch, is unbound, at the entry's
// instanceResourceVersion, with exactly the entry's demand. A changed
// demand is never refreshed in place (N3): its entry is released, and a
// fresh reservation checks capacity.
func (p *Plugin) reserve(ctx context.Context, cur *runtimeapi.HostAllocation, e *runtimeapi.AllocationEntry) error {
	if err := placeable(cur, cur); err != nil {
		return err
	}
	if err := fits(cur); err != nil {
		return fmt.Errorf("no room: %w", err)
	}
	for i := range cur.Spec.Entries {
		if o := &cur.Spec.Entries[i]; o.Key() != e.Key() && o.MachineUID == e.MachineUID {
			return fmt.Errorf("the record holds an entry of its Machine %s already (instance %s/%s): two copies of a Machine never share a host",
				e.MachineUID, o.Instance.Namespace, o.Instance.Name)
		}
	}
	for _, f := range e.Interfaces {
		if _, ok := cur.Spec.Capacity.NICs[f.Plugin]; !ok && !slices.Contains(cur.Spec.Capacity.UnlimitedNICs, f.Plugin) {
			return fmt.Errorf("interface %s is on plugin %s, which host %s does not have", f.Name, f.Plugin, cur.Name)
		}
	}
	h, err := p.host(ctx, cur.Name)
	if err != nil {
		return err
	}
	switch {
	case h == nil || h.UID != cur.Spec.HostUID:
		return fmt.Errorf("the record's incarnation %s of host %s is gone: it takes no reservation", cur.Spec.HostUID, cur.Name)
	case meta.IsStatusConditionTrue(h.Status.Conditions, conditionLost):
		return fmt.Errorf("host %s is Lost: it takes no reservation", cur.Name)
	}
	inst, err := p.instance(ctx, e.Instance.Namespace, e.Instance.Name)
	if err != nil {
		return err
	}
	switch {
	case inst == nil || inst.UID != e.InstanceUID || inst.Spec.Epoch != e.Epoch:
		return fmt.Errorf("instance %s/%s (%s, epoch %d) does not exist", e.Instance.Namespace, e.Instance.Name, e.InstanceUID, e.Epoch)
	case inst.Spec.HostRef != nil:
		return errors.New("a reservation is made for an unbound instance")
	case inst.ResourceVersion != e.InstanceResourceVersion:
		return fmt.Errorf("the instance is at revision %s, not the reserved %s: reserve it as it is now", inst.ResourceVersion, e.InstanceResourceVersion)
	}
	if err := p.delegated(ctx, inst); err != nil {
		return err
	}
	d, err := p.demandOf(ctx, inst)
	if err != nil {
		return err
	}
	if why := d.matches(e); why != "" {
		return fmt.Errorf("the reservation does not hold the instance's demand: %s", why)
	}
	return nil
}

// confirm: the Confirm row: the instance with the entry's UID is bound to
// the record's incarnation.
func (p *Plugin) confirm(ctx context.Context, cur *runtimeapi.HostAllocation, e *runtimeapi.AllocationEntry) error {
	inst, err := p.instance(ctx, e.Instance.Namespace, e.Instance.Name)
	if err != nil {
		return err
	}
	if inst == nil || inst.UID != e.InstanceUID || !boundTo(inst, cur) {
		return fmt.Errorf("an entry is confirmed only once its instance is bound to host %s (%s)", cur.Name, cur.Spec.HostUID)
	}
	return nil
}

// nicDelta: the NIC grow, replace and shrink rows of a Bound entry whose
// interfaces changed. It reports whether a slot was added.
func (p *Plugin) nicDelta(ctx context.Context, old, cur *runtimeapi.HostAllocation, was, e *runtimeapi.AllocationEntry) (bool, error) {
	if e.State != runtimeapi.AllocationBound {
		return false, errors.New("only a Bound entry's interfaces change (a NIC delta)")
	}
	before := map[string]runtimeapi.AllocationInterface{}
	for _, f := range was.Interfaces {
		before[f.Name] = f
	}
	after := map[string]bool{}
	var added []runtimeapi.AllocationInterface
	for _, f := range e.Interfaces {
		after[f.Name] = true
		if b, ok := before[f.Name]; !ok || b != f {
			added = append(added, f)
		}
	}
	inst, err := p.instance(ctx, e.Instance.Namespace, e.Instance.Name)
	if err != nil {
		return false, err
	}
	if inst != nil && inst.UID != e.InstanceUID {
		inst = nil // another incarnation of the name: the entry's is gone
	}
	for _, f := range was.Interfaces {
		if b := after[f.Name]; !b || slices.ContainsFunc(added, func(a runtimeapi.AllocationInterface) bool { return a.Name == f.Name }) {
			if err := p.shrinkable(ctx, e.Instance.Namespace, inst, f, !b); err != nil {
				return false, err
			}
		}
	}
	if len(added) == 0 {
		return false, nil
	}
	if err := placeable(old, cur); err != nil {
		return false, err
	}
	// The record as it would be stored must not be Overcommitted in any
	// dimension (§4.15, N2): a grow adds only, so that also covers the
	// stored record.
	if err := fits(cur); err != nil {
		return false, fmt.Errorf("no NIC slot: %w", err)
	}
	// A retired record takes no new NIC (review minor 2): the instance
	// may still name the dead incarnation.
	h, err := p.host(ctx, cur.Name)
	if err != nil {
		return false, err
	}
	if h == nil || h.UID != cur.Spec.HostUID {
		return false, fmt.Errorf("the record's incarnation %s of host %s is gone: it takes no new NIC", cur.Spec.HostUID, cur.Name)
	}
	if inst == nil || !boundTo(inst, cur) {
		return false, fmt.Errorf("a NIC slot is added only for an instance bound to host %s (%s)", cur.Name, cur.Spec.HostUID)
	}
	for _, f := range added {
		if !slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimeapi.InstanceInterface) bool { return i.Name == f.Name && i.AttachmentName == f.Attachment }) {
			return false, fmt.Errorf("the instance lists no interface %s on grant %s", f.Name, f.Attachment)
		}
		g, err := p.networkAttachment(ctx, inst.Namespace, f.Attachment)
		if err != nil {
			return false, err
		}
		switch {
		case g == nil || !controlledBy(g, inst):
			return false, fmt.Errorf("interface %s has no grant copy %s the instance owns", f.Name, f.Attachment)
		case g.Spec.PluginName() != f.Plugin:
			return false, fmt.Errorf("interface %s's grant copy is of plugin %q, not %q", f.Name, g.Spec.PluginName(), f.Plugin)
		}
	}
	return true, nil
}

// shrinkable: a slot of interface f goes (removed, or replaced) only once
// it is no longer in use: the instance is gone, or (removed) no longer
// lists the interface, or its grant copy is gone or not the instance's;
// and the grant, if it is there, carries neither the host label nor the
// computelet's finalizer. A re-added interface needs a NIC grow on this
// record before its label and its Attach, so the release is stable. The
// grant is read in the entry's namespace, also once the instance is gone
// (review minor 3): a grant the computelet still holds keeps its slot.
func (p *Plugin) shrinkable(ctx context.Context, namespace string, inst *runtimeapi.MachineInstance, f runtimeapi.AllocationInterface, removed bool) error {
	g, err := p.networkAttachment(ctx, namespace, f.Attachment)
	if err != nil {
		return err
	}
	listed := inst != nil && slices.ContainsFunc(inst.Spec.Interfaces, func(i runtimeapi.InstanceInterface) bool { return i.Name == f.Name })
	owned := g != nil && inst != nil && controlledBy(g, inst)
	switch {
	case removed && listed && owned:
		return fmt.Errorf("interface %s's slot is released only once the instance no longer lists it, or its grant copy is gone", f.Name)
	case g != nil && g.Labels[runtimeapi.LabelHost] != "":
		return fmt.Errorf("interface %s's slot is released only once its grant copy carries no host label", f.Name)
	case g != nil && slices.Contains(g.Finalizers, finalizerComputelet):
		return fmt.Errorf("interface %s's slot is released only once its grant copy carries no computelet finalizer", f.Name)
	}
	return nil
}

// release: the Remove Reserved and Remove Bound rows (§4.6 items 3, 5).
// A Reserved entry goes once its instance is gone, or has moved past the
// reserved revision without being bound here: no bind against it can
// commit any more. A Bound entry goes once its instance is gone, or is
// neither bound here nor held by the computelet, or the record is retired
// and the computelet holds the instance no more. One of an instance that only
// holds a place also goes in the write that adds the entry of the Machine's run
// which gets that place (takenOver). A quarantine never holds a release back.
func (p *Plugin) release(ctx context.Context, cur *runtimeapi.HostAllocation, e *runtimeapi.AllocationEntry) error {
	inst, err := p.instance(ctx, e.Instance.Namespace, e.Instance.Name)
	if err != nil {
		return err
	}
	if inst == nil || inst.UID != e.InstanceUID {
		return nil // gone
	}
	if taken, err := p.takenOver(ctx, cur, inst); err != nil || taken {
		return err
	}
	held := slices.Contains(inst.Finalizers, finalizerComputelet)
	here := boundTo(inst, cur)
	if e.State == runtimeapi.AllocationReserved {
		switch {
		case inst.ResourceVersion == e.InstanceResourceVersion:
			return fmt.Errorf("the instance is still at the reserved revision %s: a bind against the reservation can still commit (void it first)", e.InstanceResourceVersion)
		case here:
			return errors.New("the instance is bound to the record's incarnation: confirm the reservation")
		}
		return nil
	}
	if !here && !held {
		return nil
	}
	h, err := p.host(ctx, cur.Name)
	if err != nil {
		return err
	}
	retired := h == nil || h.UID != cur.Spec.HostUID
	switch {
	case held:
		return fmt.Errorf("the computelet holds the instance (finalizer %s): its host releases it first", finalizerComputelet)
	case here && !retired:
		return fmt.Errorf("the instance is bound to host %s (%s): unbind it first", cur.Name, cur.Spec.HostUID)
	}
	return nil
}

// takenOver: cur has the entry of a run that takes over the room of inst
// (delegation.TakesOver).
func (p *Plugin) takenOver(ctx context.Context, cur *runtimeapi.HostAllocation, inst *runtimeapi.MachineInstance) (bool, error) {
	if inst.Spec.Reservation == nil {
		return false, nil
	}
	for i := range cur.Spec.Entries {
		o := &cur.Spec.Entries[i]
		if o.MachineUID != inst.Spec.MachineRef.UID || o.InstanceUID == inst.UID {
			continue
		}
		run, err := p.instance(ctx, o.Instance.Namespace, o.Instance.Name)
		if err != nil {
			return false, err
		}
		if run != nil && run.UID == o.InstanceUID && delegation.TakesOver(run, inst) {
			return true, nil
		}
	}
	return false, nil
}

// boundTo: inst is bound to rec's incarnation.
func boundTo(inst *runtimeapi.MachineInstance, rec *runtimeapi.HostAllocation) bool {
	ref := inst.Spec.HostRef
	return ref != nil && ref.Name == rec.Name && ref.UID == rec.Spec.HostUID
}

// servedBytes is rec's size as it is stored and served (v1alpha1), its
// managedFields included: what runtimev1alpha1.AllocationFull measures.
func servedBytes(rec *runtimeapi.HostAllocation) int {
	out := &runtimev1alpha1.HostAllocation{}
	if err := runtimev1alpha1.Convert_runtime_HostAllocation_To_v1alpha1_HostAllocation(rec, out, nil); err != nil {
		return math.MaxInt
	}
	return runtimeapi.AllocationBytes(out)
}
