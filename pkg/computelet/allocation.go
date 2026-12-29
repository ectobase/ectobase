// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// allocation is what the cell holds of this host's incarnation, read past
// the cache before a gated call (cell allocation and fencing design §4.8):
// the Host's current UID, and its HostAllocation record (nil: none).
type allocation struct {
	hostUID types.UID
	record  *runtimev1alpha1.HostAllocation
	// host is the Host as read, its inventory with it (nil: none).
	host *runtimev1alpha1.Host
	// over is why nothing is started for the instance any more ("" if it may be;
	// see overNow).
	over string
}

// readAllocation reads the host's Host and record uncached, and whether inst
// is still there (overNow). A Host that is absent has no UID: no copy is its own.
func (r *instanceReconciler) readAllocation(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (allocation, error) {
	var a allocation
	why, err := r.overNow(ctx, inst)
	if err != nil {
		return a, err
	}
	a.over = why
	host := &runtimev1alpha1.Host{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); {
	case apierrors.IsNotFound(err):
		return a, nil
	case err != nil:
		return a, fmt.Errorf("reading the host: %w", err)
	}
	a.hostUID, a.host = host.UID, host
	rec := &runtimev1alpha1.HostAllocation{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, rec); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return a, fmt.Errorf("reading the host's allocation record: %w", err)
	default:
		a.record = rec
	}
	return a, nil
}

// overNow says why nothing is started for inst any more, "" if it may be: inst, read
// past the cache, must still be the one the pass works on (its UID) and not be
// deleted. The cell takes an execution from a host by deleting it, so a deleted one
// is never started, whatever the cache still shows. What may start it is asked
// elsewhere: its grants (see authorizeStart).
func (r *instanceReconciler) overNow(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (string, error) {
	live := &runtimev1alpha1.MachineInstance{}
	switch err := r.reader.Get(ctx, client.ObjectKeyFromObject(inst), live); {
	case apierrors.IsNotFound(err):
		return "the instance copy is gone", nil
	case err != nil:
		return "", fmt.Errorf("reading the instance copy: %w", err)
	case live.UID != inst.UID:
		return "the instance copy was replaced", nil
	case !live.DeletionTimestamp.IsZero():
		return "the instance copy is being deleted", nil
	}
	return "", nil
}

// entryOf returns inst's entry in the record when the record and inst are
// both of the host's current incarnation and the entry matches inst's
// demand (design §4.8, "The check"): the record's hostUID is the Host's
// current UID and inst's recorded one, inst is bound under the host's present
// generation, the host is not Lost, the record has an entry for inst's
// UID and epoch, Reserved or Bound, and the entry's Machine and resources
// are inst's. Otherwise it returns nil and why.
func (a allocation) entryOf(inst *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.AllocationEntry, string) {
	rec := a.record
	switch {
	case a.hostUID == "":
		return nil, "the host has no current incarnation"
	case inst.Spec.HostRef == nil || inst.Spec.HostRef.UID != a.hostUID:
		return nil, fmt.Sprintf("the instance is recorded with another incarnation of the host than %s", a.hostUID)
	case hosteligibility.Lost(a.host):
		return nil, "the host is declared lost, and has not returned yet"
	case hosteligibility.Over(a.host, *inst.Spec.HostRef):
		return nil, fmt.Sprintf("the instance is bound under generation %s of the host, which is over", inst.Spec.HostRef.Generation)
	case rec == nil:
		return nil, "the host has no allocation record"
	case rec.Spec.HostUID != a.hostUID:
		return nil, fmt.Sprintf("the allocation record is of incarnation %s, not the host's %s", rec.Spec.HostUID, a.hostUID)
	}
	for i := range rec.Spec.Entries {
		e := &rec.Spec.Entries[i]
		if e.InstanceUID != inst.UID || e.Epoch != inst.Spec.Epoch {
			continue
		}
		switch {
		case e.State != runtimev1alpha1.AllocationReserved && e.State != runtimev1alpha1.AllocationBound:
			return nil, fmt.Sprintf("the instance's entry is %s", e.State)
		case string(e.MachineUID) != inst.Labels[runtimev1alpha1.LabelMachineUID]:
			return nil, fmt.Sprintf("the instance's entry names Machine %s", e.MachineUID)
		case !maps.Equal(canonical(e.Resources), canonical(inst.Spec.Class.Resources)):
			return nil, "the instance's entry holds other resources than its class"
		}
		return e, ""
	}
	return nil, fmt.Sprintf("the allocation record has no entry for the instance at epoch %d", inst.Spec.Epoch)
}

// canonical is rl by name, each quantity in its canonical form, as the
// cell compares them.
func canonical(rl corev1.ResourceList) map[string]string {
	out := make(map[string]string, len(rl))
	for k, q := range rl {
		out[string(k)] = q.String()
	}
	return out
}

// gateRetry is how soon an instance a gate refused is looked at again
// (design §4.8: none of the refusals rejects or releases it).
const gateRetry = 5 * time.Second

// gatedOp is an operation of the D-C9 classification that needs the
// allocation check (design §4.8, "Gated operations").
type gatedOp int

const (
	// opCreate: CreateMachine when the host has no machine of the ref at
	// its epoch.
	opCreate gatedOp = iota
	// opAttach: Attach of an interface the existing machine does not have.
	opAttach
	// opStage: Stage of a volume the existing machine does not have, or any
	// Stage when there is no machine.
	opStage
	// opPowerOn: UpdatePower to POWER_ON of a machine that is off.
	opPowerOn
	// opPlug: AttachVolume of a volume that a guest gets while it runs.
	opPlug
	// opPlugCard: AttachInterface of an interface that a guest gets while it runs.
	opPlugCard
	// opPrepare: a target's PrepareMigration.
	opPrepare
	// opPromote: a Promote (network, volume or runtime).
	opPromote
)

func (o gatedOp) String() string {
	return [...]string{"CreateMachine", "Attach", "Stage", "UpdatePower on", "AttachVolume", "AttachInterface", "PrepareMigration", "Promote"}[o]
}

// gateRefusal is a gated operation the gate refused: the instance reports
// Ready=False with Reason, and is looked at again after gateRetry.
type gateRefusal struct {
	Reason  string
	Message string
	// Waits: the operation lacks what is on its way, and nothing refused it.
	Waits bool
}

func (g *gateRefusal) Error() string { return g.Message }

// check decides the gated operation op on inst against a, per design §4.8
// ("The check" and N2's table): nil when it may be made. iface and plugin
// name the interface of an Attach or a network Promote, and its grant's
// plugin; "" otherwise.
//   - no record of the host's current incarnation, or inst recorded with
//     another: AllocationMissing;
//   - an inventory quarantine or restorePending: AllocationQuarantined,
//     whatever the operation, a committed migration's Promote included;
//   - no matching entry, or (an interface) no slot on the grant's plugin:
//     AllocationMissing. An allocation quarantine admits a matching entry;
//   - an Overcommitted record admits only what keeps established execution
//     or completes a committed migration: never CreateMachine, a power-on,
//     a new interface, a PrepareMigration, or anything on a migration
//     target central has not advanced (a Promote of an instance that
//     became the execution is admitted).
func (a allocation) check(inst *runtimev1alpha1.MachineInstance, op gatedOp, iface, plugin string) *gateRefusal {
	retryOnly, refusal := a.decide(inst, op, iface, plugin)
	if retryOnly {
		// Only gate.check's context lets the session tell a repeat.
		return &gateRefusal{Reason: runtimev1alpha1.ReasonAllocationQuarantined,
			Message: fmt.Sprintf("%s is not made: the host's allocation record is quarantined (%s)", op, runtimev1alpha1.QuarantineUnresolvedOperations)}
	}
	return refusal
}

// decide is check, and says whether op may be made only as a repeat that
// leads to the end of an unresolved operation (retryOnly): under an
// UnresolvedOperations quarantine (reconciliation).
//   - the inventory quarantine admits nothing else, and that only when it
//     is UnresolvedOperations alone (no ForeignMachines, no
//     InventoryPending or JournalMissing: the journal is not trusted yet),
//     the record is not restorePending, and the host's current, complete
//     inventory of its incarnation reports no foreign machine: none of
//     them gains a bypass;
//   - only for an execution's Attach, Stage, CreateMachine,
//     AttachVolume, AttachInterface or power-on: a migration target's calls belong to
//     their attempt, and wait;
//   - every other check (the entry, its epoch, the slot, Overcommitted)
//     still applies: a repeat that may create what is absent is an
//     activation;
//   - the session makes the call only as the exact repeat (op and journal
//     key) of an uncertain one, or of an Attach or a Stage that inst's VM has
//     here already while a call for it is uncertain, at an endpoint promising
//     its safe retry (sessionConn.retryOnly): anything new, a reservation, a
//     machine or an attachment, is refused. The AttachVolume and the AttachInterface
//     before a power-on are such calls of their own (repeatOf).
func (a allocation) decide(inst *runtimev1alpha1.MachineInstance, op gatedOp, iface, plugin string) (retryOnly bool, refusal *gateRefusal) {
	refuse := func(reason, format string, args ...any) *gateRefusal {
		return &gateRefusal{Reason: reason, Message: fmt.Sprintf("%s is not made: ", op) + fmt.Sprintf(format, args...)}
	}
	// Nothing is started for an instance that is over, whatever the allocation
	// admits: not even a repeat.
	if a.over != "" {
		return false, refuse(runtimev1alpha1.ReasonReleasing, "%s", a.over)
	}
	rec := a.record
	if rec != nil && rec.Spec.HostUID == a.hostUID && a.hostUID != "" {
		switch q := rec.Spec.Quarantine; {
		case rec.Spec.RestorePending:
			return false, refuse(runtimev1alpha1.ReasonAllocationQuarantined, "the host's allocation record awaits the restore procedure")
		case q != nil && slices.ContainsFunc(q.All(), inventoryQuarantine):
			if why := a.reconciliation(inst, op, q); why != "" {
				return false, refuse(runtimev1alpha1.ReasonAllocationQuarantined, "the host's allocation record is quarantined (%s): %s",
					strings.Join(reasonNames(q.All()), ", "), why)
			}
			retryOnly = true
		}
	}
	e, why := a.entryOf(inst)
	if e == nil {
		return false, refuse(runtimev1alpha1.ReasonAllocationMissing, "%s", why)
	}
	if iface != "" {
		i := slices.IndexFunc(e.Interfaces, func(s runtimev1alpha1.AllocationInterface) bool { return s.Name == iface })
		switch {
		case i < 0:
			return false, refuse(runtimev1alpha1.ReasonAllocationMissing, "the instance's entry holds no slot for interface %s", iface)
		case e.Interfaces[i].Plugin != plugin:
			return false, refuse(runtimev1alpha1.ReasonAllocationMissing, "the instance's entry holds interface %s on plugin %s, its grant is on %s",
				iface, e.Interfaces[i].Plugin, plugin)
		}
	}
	if meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted) {
		target := inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget
		if target || op == opCreate || op == opAttach || op == opPlugCard || op == opPowerOn || op == opPrepare {
			return false, refuse(runtimev1alpha1.ReasonOvercommitted, "the host's allocation record is Overcommitted")
		}
	}
	return retryOnly, nil
}

// reconciliation is why the inventory quarantine q admits not even the
// repeat of an unresolved operation op on inst (see decide), "" if it
// admits it.
func (a allocation) reconciliation(inst *runtimev1alpha1.MachineInstance, op gatedOp, q *runtimev1alpha1.AllocationQuarantine) string {
	for _, r := range q.All() {
		if inventoryQuarantine(r) && r != runtimev1alpha1.QuarantineUnresolvedOperations {
			return "no gated operation is made"
		}
	}
	if _, ok := retryOps[op]; !ok || !isExecution(inst) {
		return "only an execution's repeat of an unresolved Attach, Stage, CreateMachine, AttachVolume, AttachInterface or power-on is made"
	}
	var inv *runtimev1alpha1.HostInventory
	if a.host != nil {
		inv = a.host.Status.Inventory
	}
	switch {
	case inv == nil || inv.HostUID != a.hostUID:
		return "the host reports no inventory of its incarnation"
	case !meta.IsStatusConditionTrue(a.host.Status.Conditions, runtimev1alpha1.ConditionInventoryComplete):
		return "the host's inventory is not complete"
	case len(inv.ForeignMachines) > 0 || !meta.IsStatusConditionFalse(a.host.Status.Conditions, runtimev1alpha1.ConditionForeignMachines):
		return "the host's inventory reports a foreign machine"
	}
	return ""
}

// retryOps are the gated operations an UnresolvedOperations quarantine
// admits as the exact repeat of an unresolved one, with their journal op.
var retryOps = map[gatedOp]JournalOp{opAttach: JournalAttach, opStage: JournalStage, opCreate: JournalCreateMachine, opPowerOn: JournalUpdatePower,
	opPlug: JournalAttachVolume, opPlugCard: JournalAttachInterface}

// reasonNames are reasons as strings.
func reasonNames(reasons []runtimev1alpha1.QuarantineReason) []string {
	out := make([]string, len(reasons))
	for i, r := range reasons {
		out[i] = string(r)
	}
	return out
}

// inventoryQuarantine says whether reason is an inventory quarantine, under
// which no gated operation is made, rather than an allocation one, under
// which a matching entry still is (design §4.8).
func inventoryQuarantine(reason runtimev1alpha1.QuarantineReason) bool {
	switch reason {
	case runtimev1alpha1.QuarantineInventoryPending, runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineUnresolvedOperations,
		runtimev1alpha1.QuarantineJournalMissing:
		return true
	}
	return false
}

// gate decides an instance's gated operations of one pass: it reads the
// allocation past the cache at its first check, after the finalizers went
// on (design §4.8, "Stability"), and before the operation; later checks of
// the pass use that read.
type gate struct {
	r    *instanceReconciler
	inst *runtimev1alpha1.MachineInstance
	read bool
	a    allocation
	// attachments are the ERI ids of inst's attachments.
	attachments []string
}

// check returns the context to make op with when it may be made, the
// *gateRefusal that refuses it, or the error of the read. Under an
// UnresolvedOperations quarantine the context admits op only as a repeat
// (see allocation.decide).
func (g *gate) check(ctx context.Context, op gatedOp, iface, plugin string) (context.Context, error) {
	if !g.read {
		a, err := g.r.readAllocation(ctx, g.inst)
		if err != nil {
			return ctx, err
		}
		g.a, g.read = a, true
	} else {
		// Whether it is over is read anew before every operation, not once a pass.
		why, err := g.r.overNow(ctx, g.inst)
		if err != nil {
			return ctx, err
		}
		g.a.over = why
	}
	retryOnly, refusal := g.a.decide(g.inst, op, iface, plugin)
	if refusal != nil {
		return ctx, refusal
	}
	if retryOnly {
		return context.WithValue(ctx, retryOnlyKey{}, retryOf{op: retryOps[op], vm: vmCalls{
			machine:     JournalKey{Machine: machineID(g.inst), MachineUID: string(g.inst.Spec.MachineRef.UID), Epoch: g.inst.Spec.Epoch},
			attachments: g.attachments}}), nil
	}
	return ctx, nil
}

// retryOnlyKey marks a context whose journaled call is made only as the repeat
// that its retryOf names (sessionConn.retryOnly).
type retryOnlyKey struct{}

// retryOf is the op that a gate admitted as a repeat, and the VM that it is for.
type retryOf struct {
	op JournalOp
	vm vmCalls
}

// repeatOf is ctx, a gate's, for a call of op that is made before the one that the gate
// admitted: if that one may only be a repeat, op may only be one too, of its own.
func repeatOf(ctx context.Context, op JournalOp) context.Context {
	of, ok := ctx.Value(retryOnlyKey{}).(retryOf)
	if !ok {
		return ctx
	}
	of.op = op
	return context.WithValue(ctx, retryOnlyKey{}, of)
}
