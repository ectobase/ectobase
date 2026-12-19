// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"fmt"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// placementWired says whether B-bind and G-label's slot check are in the
// plugin's chain. They are not until the cell's scheduler places through
// reservations and records can be cleared by an inventory (plan B,
// B7.4b.11; Deviations, "Phase B7.4b (1–9)" and "Phase B7.4b (1–9)
// review"): wired, they would refuse every bind and every labelled grant
// in the cell. Tests set it to exercise the wired chain; B7.4b.11 removes
// it.
var placementWired bool

// copyCreate admits the create of an instance or grant copy (design §4.5,
// "Instance and grant writes"; review I4), for every writer: B-create for
// an instance, no computelet finalizer on any copy (F-add is a hypervisor's
// update of a copy already bound), and G-label's slot for a network grant
// created labelled (once placementWired).
func (p *Plugin) copyCreate(ctx context.Context, cur runtime.Object) error {
	obj := cur.(metav1.Object)
	if slices.Contains(obj.GetFinalizers(), finalizerComputelet) {
		return fmt.Errorf("no copy is created holding the finalizer %s: only the hypervisor of its host adds it, to a bound copy", finalizerComputelet)
	}
	if inst, ok := cur.(*runtimeapi.MachineInstance); ok {
		return boundCreate(inst)
	}
	if !placementWired {
		return nil
	}
	return p.grantSlot(ctx, nil, cur)
}

// copyUpdate admits an update of an instance or grant copy (design §4.5,
// "Instance and grant writes"), for every writer: F-add, and once
// placementWired, B-bind and G-label's slot.
func (p *Plugin) copyUpdate(ctx context.Context, a admission.Attributes, old, cur metav1.Object) error {
	if err := p.holdAcquisition(ctx, a, old, cur); err != nil {
		return err
	}
	if !placementWired {
		return nil
	}
	if inst, ok := cur.(*runtimeapi.MachineInstance); ok {
		return p.bind(ctx, old.(*runtimeapi.MachineInstance), inst)
	}
	return p.grantSlot(ctx, old.(runtime.Object), cur.(runtime.Object))
}

// holdAcquisition: F-add (design §4.5, §4.14). The computelet's finalizer
// is added only by the hypervisor of the host the copy records (an
// instance's spec.hostRef, a grant's host label and host-uid annotation),
// and only while that Host is still the recorded incarnation (a quorum
// read). No other identity adds it, admins included. Once the Host is
// gone or recreated, no hold on a copy of the old incarnation is ever
// added again, which makes the forced release and a retired record's
// release stable.
func (p *Plugin) holdAcquisition(ctx context.Context, a admission.Attributes, old, cur metav1.Object) error {
	if slices.Contains(old.GetFinalizers(), finalizerComputelet) || !slices.Contains(cur.GetFinalizers(), finalizerComputelet) {
		return nil
	}
	rec := recorded(old)
	if rec.Name == "" {
		return fmt.Errorf("the finalizer %s is added only to a copy bound to a host", finalizerComputelet)
	}
	host, ok := policy.Hypervisor(a.GetUserInfo())
	if !ok || host != rec.Name {
		return fmt.Errorf("the finalizer %s is added only by the hypervisor of host %s", finalizerComputelet, rec.Name)
	}
	h, err := p.host(ctx, rec.Name)
	if err != nil {
		return err
	}
	if h == nil || h.UID != rec.UID {
		return fmt.Errorf("the copy is bound to incarnation %s of host %s, which is gone: no hold is taken on it", rec.UID, rec.Name)
	}
	return nil
}

// recorded is the Host incarnation a copy records: an instance's
// spec.hostRef, a grant's host label and host-uid annotation.
func recorded(obj metav1.Object) runtimeapi.HostReference {
	if inst, ok := obj.(*runtimeapi.MachineInstance); ok {
		if inst.Spec.HostRef == nil {
			return runtimeapi.HostReference{}
		}
		return *inst.Spec.HostRef
	}
	return runtimeapi.HostReference{Name: obj.GetLabels()[runtimeapi.LabelHost],
		UID: types.UID(obj.GetAnnotations()[runtimeapi.AnnotationHostUID])}
}

// bind: B-bind (design §4.5, §4.6 item 2). A bind, spec.hostRef from unset
// to {H, u}, is admitted iff u is H's current UID, the record H allocates
// u, is neither quarantined nor behind the restore barrier, and holds a
// Reserved entry for the instance's UID and epoch whose
// instanceResourceVersion is the instance's stored revision (old: the same
// key as the write, so a bind commits only at exactly the reserved
// revision), with the instance's resources and Machine. Every writer, admins
// included. An unbind, or a write that keeps the binding, is not this
// rule's.
//
// In the plugin's chain once placementWired.
func (p *Plugin) bind(ctx context.Context, old, cur *runtimeapi.MachineInstance) error {
	if old.Spec.HostRef != nil || cur.Spec.HostRef == nil {
		return nil
	}
	to := *cur.Spec.HostRef
	h, err := p.host(ctx, to.Name)
	if err != nil {
		return err
	}
	if h == nil || h.UID != to.UID {
		return fmt.Errorf("a bind names the current incarnation of its host: host %s is not %s", to.Name, to.UID)
	}
	rec, err := p.record(ctx, to.Name)
	if err != nil {
		return err
	}
	switch {
	case rec == nil:
		return fmt.Errorf("host %s has no allocation record: nothing is bound to it", to.Name)
	case rec.Spec.HostUID != to.UID:
		return fmt.Errorf("host %s's record allocates incarnation %s, not %s", to.Name, rec.Spec.HostUID, to.UID)
	}
	if err := placeable(rec, rec); err != nil {
		return err
	}
	e := entryFor(rec, old.UID, old.Spec.Epoch)
	switch {
	case e == nil || e.State != runtimeapi.AllocationReserved:
		return fmt.Errorf("host %s's record has no Reserved entry for the instance (%s, epoch %d): reserve before binding", to.Name, old.UID, old.Spec.Epoch)
	case e.InstanceResourceVersion != old.ResourceVersion:
		return fmt.Errorf("the reservation is for revision %s of the instance, which is at %s: reserve it as it is now", e.InstanceResourceVersion, old.ResourceVersion)
	}
	if why := (demand{resources: quantities(cur.Spec.Class.Resources), machineUID: cur.Labels[runtimeapi.LabelMachineUID],
		interfaces: e.Interfaces}).matches(e); why != "" {
		return fmt.Errorf("the reservation does not hold the instance's demand: %s", why)
	}
	return nil
}

// grantSlot: G-label's allocation part (design §4.5, §4.16). A network
// grant copy is labelled for its owner's binding {H, u} only while the
// owner's entry in record H lists the interface this grant attaches, on the
// grant's plugin: the NIC slot is reserved before the provider spends
// anything. A volume grant needs no slot. (The owner bound to {H, u} is
// hvadmission's I1.) In the chain for a grant created labelled
// (copyCreate); for a label an update adds, not yet, as bind.
func (p *Plugin) grantSlot(ctx context.Context, old, cur runtime.Object) error {
	g, ok := cur.(*runtimeapi.NetworkAttachment)
	if !ok {
		return nil
	}
	to, was := recorded(g), runtimeapi.HostReference{}
	if old != nil {
		was = recorded(old.(metav1.Object))
	}
	if to.Name == "" || to == was {
		return nil
	}
	rec, err := p.record(ctx, to.Name)
	if err != nil {
		return err
	}
	if rec == nil || rec.Spec.HostUID != to.UID {
		return fmt.Errorf("host %s has no allocation record of incarnation %s", to.Name, to.UID)
	}
	// The entry keys on the copy that owns the grant (its controller, by
	// UID): a grant copy's spec.instanceUID names its central original's
	// instance. Only the entry of the grant's own epoch counts (review
	// minor 11).
	owner := metav1.GetControllerOfNoCopy(g)
	if owner == nil {
		return fmt.Errorf("grant %s has no controller owner: it is labelled for no instance", g.Name)
	}
	e := entryFor(rec, owner.UID, g.Spec.Epoch)
	if e == nil || !slices.ContainsFunc(e.Interfaces, func(f runtimeapi.AllocationInterface) bool {
		return f.Attachment == g.Name && f.Plugin == g.Spec.Plugin
	}) {
		return fmt.Errorf("the grant's owner holds no NIC slot for it on plugin %q in host %s's record: grow its entry first", g.Spec.Plugin, to.Name)
	}
	return nil
}

// entryFor is rec's entry for the instance uid at epoch, nil if none.
func entryFor(rec *runtimeapi.HostAllocation, uid types.UID, epoch int64) *runtimeapi.AllocationEntry {
	for i := range rec.Spec.Entries {
		if e := &rec.Spec.Entries[i]; e.InstanceUID == uid && e.Epoch == epoch {
			return e
		}
	}
	return nil
}

// record reads a HostAllocation (Options.Record): nil if there is none.
func (p *Plugin) record(ctx context.Context, name string) (*runtimeapi.HostAllocation, error) {
	if p.o.Record == nil {
		return nil, errReaders
	}
	r, err := p.o.Record(ctx, name)
	if err != nil {
		return nil, readFailed("the allocation record of host "+name, err)
	}
	return r, nil
}
