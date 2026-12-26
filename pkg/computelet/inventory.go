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
// attachments of no explained copy, its unresolved operations and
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
	callCtx, cancel := context.WithTimeout(ctx, h.opts.CallTimeout)
	resp, err := h.machines.ListMachines(callCtx, &machinev1alpha1.ListMachinesRequest{})
	cancel()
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
		r.attachments = foreignAttachments(j.OpenAttachments(), explained, h.volumeCopy(ctx))
		r.complete = true
		if len(r.foreign) > maxForeign {
			r.foreign, r.complete, r.incompleteReason = r.foreign[:maxForeign], false, reasonTooManyForeign
		}
	}
	for _, e := range j.Unresolved() {
		r.unresolved = append(r.unresolved, runtimev1alpha1.UnresolvedOperation{Entry: int64(e.ID), Op: string(e.Op), Target: e.Key.describe(),
			Session: e.Session, Since: metav1.NewTime(e.BegunAt.Truncate(1e9))})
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
		inv.WithUnresolvedOperations(runtimeac.UnresolvedOperation().WithEntry(u.Entry).WithOp(u.Op).WithTarget(u.Target).WithSession(u.Session).WithSince(u.Since))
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

// copyKey is an explained copy: its Machine's UID and epoch.
type copyKey struct {
	machineUID string
	epoch      int64
}

// classifyMachines counts the machines that are explained (design §4.19,
// "Inventory pass"): the copy with the machine's ERI id (machineID) is bound
// to incarnation hostUID, at the machine's epoch, and the record of that
// incarnation holds the copy's entry with the machine's Machine and epoch. It
// returns the others as foreign, with their reason, and the explained copies.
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
		if reason == "" {
			explained++
			copiesExplained[copyKey{ref.GetMachineId(), ref.GetEpoch()}] = true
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

// foreignAttachments are the open plugin attachments of no explained copy
// (design §4.19, "Collect attachments"): a NIC's copy is its key's Machine
// and epoch; a volume's is its grant copy's owner, as volumeCopy finds it
// from the ERI attachment id. Sorted by kind, plugin and target.
func foreignAttachments(open []JournalEntry, explained map[copyKey]bool, volumeCopy func(attachment string) (copyKey, bool)) []runtimev1alpha1.ForeignAttachment {
	var out []runtimev1alpha1.ForeignAttachment
	for _, e := range open {
		k := copyKey{e.Key.MachineUID, e.Key.Epoch}
		var target string
		switch e.Key.Kind {
		case AttachmentNetwork:
			target = e.Key.MachineUID + "/" + e.Key.Name
		case AttachmentVolume:
			k, _ = volumeCopy(e.Key.Attachment)
			target = e.Key.Name
		default:
			continue
		}
		if explained[k] {
			continue
		}
		out = append(out, runtimev1alpha1.ForeignAttachment{Kind: e.Key.Kind, Plugin: e.Key.Plugin, Target: target, Session: e.Session})
	}
	slices.SortFunc(out, func(a, b runtimev1alpha1.ForeignAttachment) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Plugin, b.Plugin), cmp.Compare(a.Target, b.Target))
	})
	return out
}

// volumeCopy finds the copy a volume attachment belongs to, from the
// host's cached grant copies: the one with the ERI attachment id
// (attachmentID), and its owner's Machine and epoch.
func (h *heartbeat) volumeCopy(ctx context.Context) func(string) (copyKey, bool) {
	return func(attachment string) (copyKey, bool) {
		vas := &runtimev1alpha1.VolumeAttachmentList{}
		if err := h.client.List(ctx, vas, client.MatchingLabels{runtimev1alpha1.LabelHost: h.opts.HostName}); err != nil {
			return copyKey{}, false
		}
		i := slices.IndexFunc(vas.Items, func(va runtimev1alpha1.VolumeAttachment) bool {
			id, err := attachmentID(&va)
			return err == nil && id == attachment
		})
		if i < 0 {
			return copyKey{}, false
		}
		va := &vas.Items[i]
		owner := metav1.GetControllerOf(va)
		if owner == nil {
			return copyKey{}, false
		}
		inst := &runtimev1alpha1.MachineInstance{}
		if err := h.client.Get(ctx, client.ObjectKey{Namespace: va.Namespace, Name: owner.Name}, inst); err != nil || inst.UID != owner.UID {
			return copyKey{}, false
		}
		return copyKey{string(inst.Spec.MachineRef.UID), inst.Spec.Epoch}, true
	}
}
