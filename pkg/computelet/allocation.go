// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// allocation is what the cell holds of this host's incarnation, read past
// the cache before a gated call (cell allocation and fencing design §4.8):
// the Host's current UID, and its HostAllocation record (nil: none).
type allocation struct {
	hostUID types.UID
	record  *runtimev1alpha1.HostAllocation
}

// readAllocation reads the host's Host and record uncached. A Host that is
// absent has no UID: no copy is its own.
func (r *instanceReconciler) readAllocation(ctx context.Context) (allocation, error) {
	var a allocation
	host := &runtimev1alpha1.Host{}
	switch err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); {
	case apierrors.IsNotFound(err):
		return a, nil
	case err != nil:
		return a, fmt.Errorf("reading the host: %w", err)
	}
	a.hostUID = host.UID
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

// entryOf returns inst's entry in the record when the record and inst are
// both of the host's current incarnation and the entry matches inst's
// demand (design §4.8, "The check"): the record's hostUID is the Host's
// current UID and inst's recorded one, the record has an entry for inst's
// UID and epoch, Reserved or Bound, and the entry's Machine and resources
// are inst's. Otherwise it returns nil and why.
func (a allocation) entryOf(inst *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.AllocationEntry, string) {
	rec := a.record
	switch {
	case a.hostUID == "":
		return nil, "the host has no current incarnation"
	case inst.Spec.HostRef == nil || inst.Spec.HostRef.UID != a.hostUID:
		return nil, fmt.Sprintf("the instance is recorded with another incarnation of the host than %s", a.hostUID)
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
	// opPrepare: a target's PrepareMigration.
	opPrepare
	// opPromote: a Promote (network, volume or runtime).
	opPromote
)

func (o gatedOp) String() string {
	return [...]string{"CreateMachine", "Attach", "Stage", "UpdatePower on", "PrepareMigration", "Promote"}[o]
}

// gateRefusal is a gated operation the gate refused: the instance reports
// Ready=False with Reason, and is looked at again after gateRetry.
type gateRefusal struct {
	Reason  string
	Message string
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
//     target central has not advanced (a Promote of an instance whose role
//     turned Active is admitted).
func (a allocation) check(inst *runtimev1alpha1.MachineInstance, op gatedOp, iface, plugin string) *gateRefusal {
	refuse := func(reason, format string, args ...any) *gateRefusal {
		return &gateRefusal{Reason: reason, Message: fmt.Sprintf("%s is not made: ", op) + fmt.Sprintf(format, args...)}
	}
	rec := a.record
	if rec != nil && rec.Spec.HostUID == a.hostUID && a.hostUID != "" {
		switch {
		case rec.Spec.RestorePending:
			return refuse(runtimev1alpha1.ReasonAllocationQuarantined, "the host's allocation record awaits the restore procedure")
		case rec.Spec.Quarantine != nil && inventoryQuarantine(rec.Spec.Quarantine.Reason):
			return refuse(runtimev1alpha1.ReasonAllocationQuarantined, "the host's allocation record is quarantined (%s)", rec.Spec.Quarantine.Reason)
		}
	}
	e, why := a.entryOf(inst)
	if e == nil {
		return refuse(runtimev1alpha1.ReasonAllocationMissing, "%s", why)
	}
	if iface != "" {
		i := slices.IndexFunc(e.Interfaces, func(s runtimev1alpha1.AllocationInterface) bool { return s.Name == iface })
		switch {
		case i < 0:
			return refuse(runtimev1alpha1.ReasonAllocationMissing, "the instance's entry holds no slot for interface %s", iface)
		case e.Interfaces[i].Plugin != plugin:
			return refuse(runtimev1alpha1.ReasonAllocationMissing, "the instance's entry holds interface %s on plugin %s, its grant is on %s",
				iface, e.Interfaces[i].Plugin, plugin)
		}
	}
	if meta.IsStatusConditionTrue(rec.Status.Conditions, runtimev1alpha1.ConditionOvercommitted) {
		target := inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget
		if target || op == opCreate || op == opAttach || op == opPowerOn || op == opPrepare {
			return refuse(runtimev1alpha1.ReasonOvercommitted, "the host's allocation record is Overcommitted")
		}
	}
	return nil
}

// inventoryQuarantine says whether reason is an inventory quarantine, under
// which no gated operation is made, rather than an allocation one, under
// which a matching entry still is (design §4.8).
func inventoryQuarantine(reason runtimev1alpha1.QuarantineReason) bool {
	switch reason {
	case runtimev1alpha1.QuarantineInventoryPending, runtimev1alpha1.QuarantineForeignMachines, runtimev1alpha1.QuarantineUnresolvedOperations:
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
}

// check returns nil when op may be made, the *gateRefusal that refuses it,
// or the error of the read.
func (g *gate) check(ctx context.Context, op gatedOp, iface, plugin string) error {
	if !g.read {
		a, err := g.r.readAllocation(ctx)
		if err != nil {
			return err
		}
		g.a, g.read = a, true
	}
	if refusal := g.a.check(g.inst, op, iface, plugin); refusal != nil {
		return refusal
	}
	return nil
}
