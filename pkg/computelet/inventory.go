// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
)

// InventoryFieldManager is the field manager of a Host's inventory: apart
// from FieldManager, whose apply of the Host's other status would drop it.
const InventoryFieldManager = "ectobase-computelet-inventory"

// maxForeign is how many foreign machines an inventory lists.
const maxForeign = 64

// The inventory's condition reasons.
const (
	reasonComplete           = "Complete"
	reasonRuntimeUnavailable = "RuntimeUnavailable"
	reasonTooManyForeign     = "TooManyForeign"
	reasonNone               = "None"
	reasonForeign            = "Foreign"
)

// Why a machine is foreign (design §4.19, "Inventory pass").
const (
	// ReasonForeignNoCopy: no instance copy of the host has its ERI id.
	ReasonForeignNoCopy = "NoCopy"
	// ReasonForeignOtherIncarnation: its copy, or the record, is of another
	// incarnation of the Host.
	ReasonForeignOtherIncarnation = "OtherIncarnation"
	// ReasonForeignNoEntry: its copy has no entry in the record.
	ReasonForeignNoEntry = "NoEntry"
	// ReasonForeignMismatch: its copy's entry, or its copy, names another
	// Machine or epoch.
	ReasonForeignMismatch = "Mismatch"
)

// inventoryReport is what a report says, apart from its sequence and time:
// a report is written only when this changes.
type inventoryReport struct {
	hostUID          types.UID
	nonce            string
	journalID        string
	journalGen       int64
	machines         int32
	explained        int32
	foreign          []runtimev1alpha1.ForeignMachine
	attachments      []runtimev1alpha1.ForeignAttachment
	unresolved       []runtimev1alpha1.UnresolvedOperation
	resolutions      []runtimev1alpha1.InventoryResolution
	complete         bool
	incompleteReason string
}

// report writes the Host's runtime inventory (cell allocation and fencing
// design §4.19) when it changed: the machines the MachineRuntime lists, how
// many a copy bound to the current incarnation and its entry explain, the
// others as foreign (never stopped nor deleted), the journal's open
// attachments that no VM or NIC slot explains, its unresolved operations and
// resolutions, the journal it keeps, and the nonce of the record's
// quarantine, which only a report taken after the quarantine echoes. A
// journal that is not usable makes the inventory incomplete, with its
// reason.
func (h *heartbeat) report(ctx context.Context) error {
	if h.hostUID == "" || h.session == "" || h.machines == nil {
		return nil
	}
	rec := &runtimev1alpha1.HostAllocation{}
	err := h.client.Get(ctx, client.ObjectKey{Name: h.opts.HostName}, rec)
	switch {
	case apierrors.IsNotFound(err):
		rec = nil
	case err != nil:
		return fmt.Errorf("reading the host's allocation record: %w", err)
	}
	copies := &runtimev1alpha1.MachineInstanceList{}
	if err := h.client.List(ctx, copies, client.MatchingLabels{runtimev1alpha1.LabelHost: h.opts.HostName}); err != nil {
		return fmt.Errorf("listing the host's instance copies: %w", err)
	}
	r := inventoryReport{hostUID: h.hostUID}
	if rec != nil && rec.Spec.HostUID == h.hostUID && rec.Spec.Quarantine != nil {
		r.nonce = rec.Spec.Quarantine.InventoryNonce
	}
	j := h.journal
	if h.opts.JournalDir != "" {
		r.journalID, r.journalGen = j.ID()
	}
	// Before the list is asked for: it says nothing of a call given up later.
	given := j.Unresolved()
	resp, err := h.listMachines(ctx)
	grants := h.grantCopies(ctx)
	switch {
	case j.Err() != nil:
		r.incompleteReason = JournalReason(j.Err())
		if r.incompleteReason == "" {
			r.incompleteReason = ReasonJournalUnreadable
		}
	case err != nil:
		r.incompleteReason = reasonRuntimeUnavailable
	default:
		// An uncertain create whose machine is listed resolves: the
		// machine exists, and is classified below. So does an uncertain
		// Migrate or CancelMigration whose attempt a machine reports, and an
		// AttachVolume or a power-on that took effect.
		promises := func(op JournalOp) string { return h.promises(ctx, op) }
		if err := j.ResolveListed(resp.GetMachines(), given, promises); err != nil {
			r.incompleteReason = ReasonJournalUnwritable
			break
		}
		var explained map[copyKey]bool
		r.machines = int32(len(resp.GetMachines()))
		r.explained, r.foreign, explained = classifyMachines(resp.GetMachines(), rec, h.hostUID, copies.Items)
		held := func(e JournalEntry, vm copyKey) bool { return h.heldNIC(ctx, rec, copies.Items, e, vm) }
		r.attachments = foreignAttachments(j.OpenAttachments(), explained, grants.vmOf, held)
		r.complete = true
		if len(r.foreign) > maxForeign {
			r.foreign, r.complete, r.incompleteReason = r.foreign[:maxForeign], false, reasonTooManyForeign
		}
	}
	for _, e := range j.Unresolved() {
		op := runtimev1alpha1.UnresolvedOperation{Entry: int64(e.ID), Op: string(e.Op), Target: e.Key.describe(),
			Session: e.Session, Since: metav1.NewTime(e.BegunAt.Truncate(1e9))}
		if e.Key.Kind == AttachmentNetwork {
			op.Attachment = grants[attachmentKey{e.Key.Kind, e.Key.Attachment}].name
		}
		vm := grants.vmOf(e.Key)
		op.MachineUID, op.Epoch = types.UID(vm.machineUID), vm.epoch
		r.unresolved = append(r.unresolved, op)
	}
	for _, a := range j.Resolutions() {
		r.resolutions = append(r.resolutions, runtimev1alpha1.InventoryResolution{Entry: int64(a.Entry), Op: string(a.Op), Outcome: a.Outcome,
			Operator: a.Operator, Reason: a.Reason, At: metav1.NewTime(a.At.Truncate(1e9)), BootID: a.BootID})
	}
	if h.reported != nil && reflect.DeepEqual(*h.reported, r) {
		return nil
	}
	h.sequence++
	inv := runtimeac.HostInventory().WithHostUID(r.hostUID).WithSessionUID(h.session).WithSequence(h.sequence).
		WithObservedAt(metav1.Now()).WithMachines(r.machines).WithExplained(r.explained)
	if r.nonce != "" {
		inv.WithAllocationNonce(r.nonce)
	}
	if r.journalID != "" {
		inv.WithJournal(runtimeac.InventoryJournal().WithJournalID(r.journalID).WithGeneration(r.journalGen))
	}
	for _, f := range r.foreign {
		inv.WithForeignMachines(runtimeac.ForeignMachine().WithID(f.ID).WithName(f.Name).WithReason(f.Reason))
	}
	for _, a := range r.attachments {
		inv.WithForeignAttachments(runtimeac.ForeignAttachment().WithKind(a.Kind).WithPlugin(a.Plugin).WithTarget(a.Target).WithSession(a.Session))
	}
	for _, u := range r.unresolved {
		op := runtimeac.UnresolvedOperation().WithEntry(u.Entry).WithOp(u.Op).WithTarget(u.Target).WithSession(u.Session).WithSince(u.Since)
		if u.MachineUID != "" {
			op.WithMachineUID(u.MachineUID).WithEpoch(u.Epoch)
		}
		if u.Attachment != "" {
			op.WithAttachment(u.Attachment)
		}
		inv.WithUnresolvedOperations(op)
	}
	for _, a := range r.resolutions {
		inv.WithResolutions(runtimeac.InventoryResolution().WithEntry(a.Entry).WithOp(a.Op).WithOutcome(a.Outcome).WithOperator(a.Operator).
			WithReason(a.Reason).WithAt(a.At).WithBootID(a.BootID))
	}
	complete := metav1ac.Condition().WithType(runtimev1alpha1.ConditionInventoryComplete).WithStatus(metav1.ConditionTrue).
		WithReason(reasonComplete).WithMessage(fmt.Sprintf("%d machines, %d explained", r.machines, r.explained)).WithLastTransitionTime(metav1.Now())
	if !r.complete {
		msg := "the runtime inventory is not complete"
		if err := j.Err(); err != nil {
			msg = err.Error()
		}
		complete.WithStatus(metav1.ConditionFalse).WithReason(r.incompleteReason).WithMessage(msg)
	}
	foreign := metav1ac.Condition().WithType(runtimev1alpha1.ConditionForeignMachines).WithStatus(metav1.ConditionFalse).
		WithReason(reasonNone).WithMessage("every machine is explained").WithLastTransitionTime(metav1.Now())
	if len(r.foreign) > 0 {
		foreign.WithStatus(metav1.ConditionTrue).WithReason(reasonForeign).
			WithMessage(fmt.Sprintf("%d machines no allocation entry of the incarnation explains; preserved", len(r.foreign)))
	}
	status := runtimeac.Host(h.opts.HostName).WithUID(h.hostUID).
		WithStatus(runtimeac.HostStatus().WithInventory(inv).WithConditions(complete, foreign))
	if err := h.client.Status().Apply(ctx, status, client.FieldOwner(InventoryFieldManager), client.ForceOwnership); err != nil {
		h.sequence-- // not reported: the next report takes this sequence
		return fmt.Errorf("reporting the runtime inventory: %w", err)
	}
	h.reported = &r
	return nil
}

// copyKey identifies a Machine and epoch.
type copyKey struct {
	machineUID string
	epoch      int64
}

// classifyMachines counts the machines that are explained (design §4.19,
// "Inventory pass"): the copy with the machine's ERI id (machineID) is bound
// to incarnation hostUID, at the machine's epoch, and the record of that
// incarnation holds the copy's entry with the machine's Machine and epoch. It
// returns the others as foreign, with their reason. The map contains every
// listed Machine and epoch, true if any VM of that pair is explained.
func classifyMachines(machines []*machinev1alpha1.Machine, rec *runtimev1alpha1.HostAllocation, hostUID types.UID,
	copies []runtimev1alpha1.MachineInstance) (int32, []runtimev1alpha1.ForeignMachine, map[copyKey]bool) {
	byID := map[string]*runtimev1alpha1.MachineInstance{}
	for i := range copies {
		if id := machineID(&copies[i]); id != "" {
			byID[id] = &copies[i]
		}
	}
	current := rec != nil && rec.Spec.HostUID == hostUID
	var explained int32
	var foreign []runtimev1alpha1.ForeignMachine
	copiesExplained := map[copyKey]bool{}
	for _, m := range machines {
		ref := m.GetRef()
		reason := explain(ref, rec, current, hostUID, byID[ref.GetId()])
		k := copyKey{ref.GetMachineId(), ref.GetEpoch()}
		copiesExplained[k] = copiesExplained[k] || reason == ""
		if reason == "" {
			explained++
			continue
		}
		foreign = append(foreign, runtimev1alpha1.ForeignMachine{ID: ref.GetId(), Name: ref.GetMachineId(), Reason: reason})
	}
	return explained, foreign, copiesExplained
}

// explain is why the machine ref is foreign, "" if it is explained.
func explain(ref *machinev1alpha1.MachineRef, rec *runtimev1alpha1.HostAllocation, current bool, hostUID types.UID, c *runtimev1alpha1.MachineInstance) string {
	switch {
	case rec != nil && !current:
		return ReasonForeignOtherIncarnation
	case rec == nil:
		return ReasonForeignNoEntry
	case c == nil:
		return ReasonForeignNoCopy
	case c.Spec.HostRef == nil || c.Spec.HostRef.UID != hostUID:
		return ReasonForeignOtherIncarnation
	case string(c.Spec.MachineRef.UID) != ref.GetMachineId() || c.Spec.Epoch != ref.GetEpoch():
		return ReasonForeignMismatch
	}
	for _, e := range rec.Spec.Entries {
		if e.InstanceUID != c.UID || e.Epoch != c.Spec.Epoch {
			continue
		}
		if string(e.MachineUID) != ref.GetMachineId() {
			return ReasonForeignMismatch
		}
		return ""
	}
	return ReasonForeignNoEntry
}

// foreignAttachments are the open plugin attachments that neither an
// explained VM nor a held NIC slot accounts for. vmOf tells whose one is.
// Sorted by kind, plugin and target.
func foreignAttachments(open []JournalEntry, explained map[copyKey]bool, vmOf func(JournalKey) copyKey,
	heldNIC func(JournalEntry, copyKey) bool) []runtimev1alpha1.ForeignAttachment {
	var out []runtimev1alpha1.ForeignAttachment
	for _, e := range open {
		var target string
		switch e.Key.Kind {
		case AttachmentNetwork:
			target = e.Key.MachineUID + "/" + e.Key.Name
		case AttachmentVolume:
			target = e.Key.Name
		default:
			continue
		}
		vm := vmOf(e.Key)
		known, listed := explained[vm]
		if known || !listed && e.Key.Kind == AttachmentNetwork && heldNIC(e, vm) {
			continue
		}
		out = append(out, runtimev1alpha1.ForeignAttachment{Kind: e.Key.Kind, Plugin: e.Key.Plugin, Target: target, Session: e.Session})
	}
	slices.SortFunc(out, func(a, b runtimev1alpha1.ForeignAttachment) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Plugin, b.Plugin), cmp.Compare(a.Target, b.Target))
	})
	return out
}

// Attach can succeed before a disk is authorized and the VM exists. Counting
// the same NIC as foreign can then make the record Overcommitted and bar
// CreateMachine. The slot accounts for it only while the host holds the
// exact grant for its bound copy, that of vm. A journal entry can still be unresolved.
func (h *heartbeat) heldNIC(ctx context.Context, rec *runtimev1alpha1.HostAllocation, copies []runtimev1alpha1.MachineInstance, op JournalEntry, vm copyKey) bool {
	if rec == nil || rec.Spec.HostUID != h.hostUID || op.HostUID != string(h.hostUID) {
		return false
	}
	k := op.Key
	host := runtimev1alpha1.HostReference{Name: h.opts.HostName, UID: h.hostUID}
	for i := range rec.Spec.Entries {
		e := &rec.Spec.Entries[i]
		if (copyKey{string(e.MachineUID), e.Epoch}) != vm {
			continue
		}
		if e.State != runtimev1alpha1.AllocationBound && e.State != runtimev1alpha1.AllocationReserved {
			continue
		}
		inst := boundCopy(e, host, copies)
		if inst == nil {
			continue
		}
		for _, slot := range e.Interfaces {
			if slot.Name == k.Name && slot.Plugin == k.Plugin && h.holdsGrant(ctx, inst, slot.Attachment, k) {
				return true
			}
		}
	}
	return false
}

// A binding can be visible while its entry still says Reserved.
func boundCopy(e *runtimev1alpha1.AllocationEntry, host runtimev1alpha1.HostReference, copies []runtimev1alpha1.MachineInstance) *runtimev1alpha1.MachineInstance {
	for i := range copies {
		c := &copies[i]
		if c.UID == e.InstanceUID && c.Namespace == e.Instance.Namespace && c.Name == e.Instance.Name &&
			c.Spec.HostRef != nil && c.Spec.HostRef.SameHost(host) && c.Spec.Reservation == nil &&
			c.Spec.MachineRef.UID == e.MachineUID && c.Spec.Epoch == e.Epoch {
			return c
		}
	}
	return nil
}

// The slot names a grant in the cell. The journal names its ERI attachment.
// A replacement grant can have the same name but another attachment id.
func (h *heartbeat) holdsGrant(ctx context.Context, inst *runtimev1alpha1.MachineInstance, name string, k JournalKey) bool {
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: name}, na); err != nil {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(na)
	if owner == nil || owner.Kind != "MachineInstance" || owner.Name != inst.Name || owner.UID != inst.UID {
		return false
	}
	id, err := attachmentID(na)
	return err == nil && id == k.Attachment && binding.HeldFor(na, *inst.Spec.HostRef) &&
		na.Spec.Epoch == k.Epoch && na.Spec.Interface == k.Name && na.Spec.PluginName() == k.Plugin
}

// attachmentKey is an attachment as the journal names it: its kind and its ERI attachment id
// (attachmentID).
type attachmentKey struct{ kind, id string }

// grantCopies are the host's cached grant copies: the name of each, and the VM of its owner,
// nothing if the host does not have that.
type grantCopies map[attachmentKey]struct {
	name string
	vm   copyKey
}

func (h *heartbeat) grantCopies(ctx context.Context) grantCopies {
	out := grantCopies{}
	add := func(kind string, g interface {
		metav1.Object
		BackendAttachmentID() string
	}) {
		id, err := attachmentID(g)
		if err != nil {
			return
		}
		c := out[attachmentKey{kind, id}]
		c.name = g.GetName()
		inst := &runtimev1alpha1.MachineInstance{}
		if owner := metav1.GetControllerOf(g); owner != nil && h.client.Get(ctx, client.ObjectKey{Namespace: g.GetNamespace(), Name: owner.Name}, inst) == nil && inst.UID == owner.UID {
			c.vm = copyKey{string(inst.Spec.MachineRef.UID), inst.Spec.Epoch}
		}
		out[attachmentKey{kind, id}] = c
	}
	here := client.MatchingLabels{runtimev1alpha1.LabelHost: h.opts.HostName}
	nas := &runtimev1alpha1.NetworkAttachmentList{}
	if err := h.client.List(ctx, nas, here); err == nil {
		for i := range nas.Items {
			add(AttachmentNetwork, &nas.Items[i])
		}
	}
	vas := &runtimev1alpha1.VolumeAttachmentList{}
	if err := h.client.List(ctx, vas, here); err == nil {
		for i := range vas.Items {
			add(AttachmentVolume, &vas.Items[i])
		}
	}
	return out
}

// vmOf is the VM that a call of the key k is for. A volume and an interface have epochs of
// their own, so it is the one of their grant copy. Without that the key of an interface still
// has a Machine and an epoch, and the key of a volume says nothing.
func (g grantCopies) vmOf(k JournalKey) copyKey {
	vm := g[attachmentKey{k.Kind, k.Attachment}].vm
	if vm == (copyKey{}) && k.Kind != AttachmentVolume {
		vm = copyKey{k.MachineUID, k.Epoch}
	}
	return vm
}
