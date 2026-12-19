// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"reflect"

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

// inventoryReport is what a report says, apart from its sequence and time:
// a report is written only when this changes.
type inventoryReport struct {
	hostUID          types.UID
	nonce            string
	machines         int32
	explained        int32
	foreign          []runtimev1alpha1.ForeignMachine
	complete         bool
	incompleteReason string
}

// report writes the Host's runtime inventory (cell allocation and fencing
// design §4.19) when it changed: the machines the MachineRuntime lists, how
// many an entry of the current incarnation's allocation record explains,
// the others as foreign (never stopped nor deleted), and the nonce of the
// record's quarantine, which only a report taken after the quarantine
// echoes. This is the minimal evidence path of B7.4b.16: no operation
// journal, no quiescence, no foreign attachments yet, so a host whose
// runtime may hold an unresolved operation of an earlier session is not
// told apart.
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
	r := inventoryReport{hostUID: h.hostUID}
	if rec != nil && rec.Spec.HostUID == h.hostUID && rec.Spec.Quarantine != nil {
		r.nonce = rec.Spec.Quarantine.InventoryNonce
	}
	callCtx, cancel := context.WithTimeout(ctx, h.opts.CallTimeout)
	resp, err := h.machines.ListMachines(callCtx, &machinev1alpha1.ListMachinesRequest{})
	cancel()
	if err != nil {
		r.incompleteReason = reasonRuntimeUnavailable
	} else {
		r.machines = int32(len(resp.GetMachines()))
		r.explained, r.foreign = classifyMachines(resp.GetMachines(), rec, h.hostUID)
		r.complete = true
		if len(r.foreign) > maxForeign {
			r.foreign, r.complete, r.incompleteReason = r.foreign[:maxForeign], false, reasonTooManyForeign
		}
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
	for _, f := range r.foreign {
		inv.WithForeignMachines(runtimeac.ForeignMachine().WithID(f.ID).WithName(f.Name).WithReason(f.Reason))
	}
	complete := metav1ac.Condition().WithType(runtimev1alpha1.ConditionInventoryComplete).WithStatus(metav1.ConditionTrue).
		WithReason(reasonComplete).WithMessage(fmt.Sprintf("%d machines, %d explained", r.machines, r.explained)).WithLastTransitionTime(metav1.Now())
	if !r.complete {
		complete.WithStatus(metav1.ConditionFalse).WithReason(r.incompleteReason).WithMessage("the runtime inventory is not complete")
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

// classifyMachines counts the machines an entry of rec explains (one with
// the machine's Machine UID and epoch, in a record of incarnation hostUID)
// and returns the others as foreign: NoEntry, or OtherIncarnation for a
// record of another incarnation.
func classifyMachines(machines []*machinev1alpha1.Machine, rec *runtimev1alpha1.HostAllocation, hostUID types.UID) (int32, []runtimev1alpha1.ForeignMachine) {
	type key struct {
		machine string
		epoch   int64
	}
	entries := map[key]bool{}
	current := rec != nil && rec.Spec.HostUID == hostUID
	if current {
		for _, e := range rec.Spec.Entries {
			entries[key{string(e.MachineUID), e.Epoch}] = true
		}
	}
	var explained int32
	var foreign []runtimev1alpha1.ForeignMachine
	for _, m := range machines {
		ref := m.GetRef()
		if entries[key{ref.GetMachineId(), ref.GetEpoch()}] {
			explained++
			continue
		}
		reason := "NoEntry"
		if rec != nil && !current {
			reason = "OtherIncarnation"
		}
		foreign = append(foreign, runtimev1alpha1.ForeignMachine{ID: ref.GetId(), Name: ref.GetMachineId(), Reason: reason})
	}
	return explained, foreign
}
