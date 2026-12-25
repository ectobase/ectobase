// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Validate implements apiserver-kit's Validater (create).
func (o *MachineInstance) Validate(_ context.Context) field.ErrorList {
	return validateMachineInstance(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update). spec.cellRef and the placed-at annotation are set once:
// the commit of central's scheduler (cell-controllers spec §3.4).
func (o *MachineInstance) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateMachineInstance(o)
	prev, ok := old.(*MachineInstance)
	if !ok {
		return errs
	}
	errs = append(errs, validateCellRefSetOnce(o.Spec.CellRef, prev.Spec.CellRef, field.NewPath("spec", "cellRef"))...)
	if !apiequality.Semantic.DeepEqual(o.Spec.Reservation, prev.Spec.Reservation) && o.Spec.Reservation != nil {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "reservation"), "is set when the instance is made, and only removed after that"))
	}
	if was, now := prev.Spec.Migration, o.Spec.Migration; was != nil && now != nil && was.TargetEndpoint != "" &&
		now.TargetEndpoint == was.TargetEndpoint && was.AttemptID != "" && now.AttemptID != was.AttemptID {
		errs = append(errs, field.Invalid(field.NewPath("spec", "migration", "attemptID"), now.AttemptID,
			"is set once per target endpoint: "+was.TargetEndpoint+" was handed as attempt "+was.AttemptID))
	}
	if was, now := receiveAttempt(prev), receiveAttempt(o); now != was {
		errs = append(errs, field.Invalid(field.NewPath("spec", "migration", "receiveAttemptID"), now,
			"is set when the target is created and never changes (it was "+strconv.Quote(was)+")"))
	}
	// The target's host decides by it once, as soon as the instance is Active.
	if was, now := durableWrites(prev), durableWrites(o); now != was && holdsActive(prev) {
		errs = append(errs, field.Invalid(field.NewPath("spec", "migration", "durableWrites"), now, "is set together with the role Active or Execution, and never changes after that"))
	}
	placedAt := field.NewPath("metadata", "annotations").Key(AnnotationPlacedAt)
	was, had := prev.Annotations[AnnotationPlacedAt]
	_, has := o.Annotations[AnnotationPlacedAt]
	switch {
	case had && o.Annotations[AnnotationPlacedAt] != was:
		errs = append(errs, field.Forbidden(placedAt, "is set once and never changes"))
	case !had && has && (prev.Spec.CellRef != nil || o.Spec.CellRef == nil):
		// Only the commit carries its time: a placed-at added later could
		// backdate it.
		errs = append(errs, field.Forbidden(placedAt, "is set only in the update that sets spec.cellRef"))
	}
	errs = append(errs, validateInstanceRoleUpdate(o, prev)...)
	// Whenever the stored or the written instance is bound (review minor
	// 1): the bind itself is checked against the reservation of the stored
	// demand, so it changes none of it.
	if prev.Spec.HostRef != nil || o.Spec.HostRef != nil {
		errs = append(errs, validateFrozenWhileBound(o, prev)...)
	}
	return errs
}

// validateFrozenWhileBound: B-frozen (cell allocation and fencing design
// §4.16). While the stored instance is bound, and in the write that binds
// it, the fields its host's allocation entry keys on and counts never
// change, whoever writes: the epoch, the Machine's UID and its label
// (sibling exclusion), the class's resources, an existing interface's
// attachment, and the binding itself (it is unbound, never moved).
// Interfaces may be added (a NIC grow reserves their slots) or removed. A
// resize is a future explicit delta reservation; until then the freeze
// stands.
func validateFrozenWhileBound(cur, prev *MachineInstance) field.ErrorList {
	var errs field.ErrorList
	const why = "frozen while the instance is bound; a resize reserves its delta first"
	spec := field.NewPath("spec")
	if cur.Spec.Epoch != prev.Spec.Epoch {
		errs = append(errs, field.Forbidden(spec.Child("epoch"), why))
	}
	if cur.Spec.MachineRef.UID != prev.Spec.MachineRef.UID {
		errs = append(errs, field.Forbidden(spec.Child("machineRef", "uid"), why))
	}
	if cur.Labels[LabelMachineUID] != prev.Labels[LabelMachineUID] {
		errs = append(errs, field.Forbidden(field.NewPath("metadata", "labels").Key(LabelMachineUID), why))
	}
	if !apiequality.Semantic.DeepEqual(cur.Spec.Class.Resources, prev.Spec.Class.Resources) {
		errs = append(errs, field.Forbidden(spec.Child("class", "resources"), why))
	}
	byName, byAttachment := map[string]string{}, map[string]string{}
	for _, f := range prev.Spec.Interfaces {
		byName[f.Name], byAttachment[f.AttachmentName] = f.AttachmentName, f.Name
	}
	for i, f := range cur.Spec.Interfaces {
		a, named := byName[f.Name]
		n, attached := byAttachment[f.AttachmentName]
		if (named && a != f.AttachmentName) || (attached && n != f.Name) {
			errs = append(errs, field.Forbidden(spec.Child("interfaces").Index(i), why+": an existing interface keeps its name and attachment"))
		}
	}
	if cur.Spec.HostRef != nil && prev.Spec.HostRef != nil && *cur.Spec.HostRef != *prev.Spec.HostRef {
		errs = append(errs, field.Forbidden(spec.Child("hostRef"), "a bound instance is unbound, never moved to another host, incarnation or generation"))
	}
	return errs
}

func validateMachineInstance(inst *MachineInstance) field.ErrorList {
	errs := validateCellLabel(inst.Labels, inst.Spec.CellRef)
	spec, status := field.NewPath("spec"), field.NewPath("status")
	errs = append(errs, validateCellRef(inst.Spec.PreviousCellRef, spec.Child("previousCellRef"))...)
	errs = append(errs, validateInstanceRole(inst)...)
	if v, ok := inst.Annotations[AnnotationPlacedAt]; ok {
		if _, err := time.Parse(time.RFC3339, v); err != nil {
			errs = append(errs, field.Invalid(field.NewPath("metadata", "annotations").Key(AnnotationPlacedAt), v, "must be an RFC 3339 time"))
		}
	}

	if n := len(inst.Spec.Interfaces); n > MaxInstanceInterfaces {
		errs = append(errs, field.TooMany(spec.Child("interfaces"), n, MaxInstanceInterfaces))
	}
	switch inst.Spec.Power {
	case "", PowerOn, PowerOff:
	default:
		errs = append(errs, field.NotSupported(spec.Child("power"), inst.Spec.Power, []Power{PowerOn, PowerOff}))
	}
	if ref := inst.Spec.HostRef; ref != nil {
		errs = append(errs, validateHostRef(*ref, spec.Child("hostRef"))...)
	}
	if r := inst.Spec.Class.Recovery; r != nil {
		switch r.Policy {
		case "", RecoveryPolicyFenceAndRecover, RecoveryPolicyWait, RecoveryPolicyManual:
		default:
			errs = append(errs, field.NotSupported(spec.Child("class", "recovery", "policy"), r.Policy,
				[]RecoveryPolicy{RecoveryPolicyFenceAndRecover, RecoveryPolicyWait, RecoveryPolicyManual}))
		}
	}

	if inst.Status.Host != "" {
		errs = append(errs, validateHostName(inst.Status.Host, status.Child("host"))...)
	}
	if ref := inst.Status.HostRef; ref != nil {
		errs = append(errs, validateHostRef(*ref, status.Child("hostRef"))...)
	}
	switch inst.Status.State {
	case "", InstanceStatePending, InstanceStateRunning, InstanceStateStopped, InstanceStateTerminated, InstanceStatePaused:
	default:
		errs = append(errs, field.NotSupported(status.Child("state"), inst.Status.State,
			[]InstanceState{InstanceStatePending, InstanceStateRunning, InstanceStateStopped, InstanceStateTerminated, InstanceStatePaused}))
	}
	if r := inst.Spec.Reservation; r != nil {
		path := spec.Child("reservation")
		interfaces, volumes := sets.New[string](), sets.New[string]()
		for _, f := range inst.Spec.Interfaces {
			interfaces.Insert(f.Name)
		}
		for _, v := range inst.Spec.Volumes {
			if v.AttachmentName != "" {
				volumes.Insert(v.Name)
			}
		}
		reserved := sets.New[string]()
		for _, f := range r.Interfaces {
			reserved.Insert(f.Name)
		}
		if !reserved.Equal(interfaces) {
			errs = append(errs, field.Invalid(path.Child("interfaces"), sets.List(reserved), "must name exactly the interfaces of spec.interfaces"))
		}
		reserved = sets.New[string]()
		for _, v := range r.Volumes {
			reserved.Insert(v.Name)
		}
		if !reserved.Equal(volumes) {
			errs = append(errs, field.Invalid(path.Child("volumes"), sets.List(reserved), "must name exactly the volumes of spec.volumes that have an attachment"))
		}
	}
	if ref := inst.Spec.TargetHostRef; ref != nil {
		errs = append(errs, validateHostName(ref.Name, spec.Child("targetHostRef", "name"))...)
	}
	if mig := inst.Spec.Migration; mig != nil {
		if mig.Withdrawn && mig.TargetEndpoint == "" {
			errs = append(errs, field.Invalid(spec.Child("migration", "withdrawn"), mig.Withdrawn, "only a target endpoint is withdrawn"))
		}
		switch {
		case mig.TargetEndpoint != "" && mig.AttemptID == "":
			errs = append(errs, field.Required(spec.Child("migration", "attemptID"), "a target endpoint is handed with its attempt id"))
		case mig.TargetEndpoint == "" && mig.AttemptID != "":
			errs = append(errs, field.Invalid(spec.Child("migration", "attemptID"), mig.AttemptID, "only a target endpoint has an attempt id"))
		case mig.AttemptID != "":
			errs = append(errs, validateAttemptID(mig.AttemptID, spec.Child("migration", "attemptID"))...)
		}
		if mig.ReceiveAttemptID != "" {
			errs = append(errs, validateAttemptID(mig.ReceiveAttemptID, spec.Child("migration", "receiveAttemptID"))...)
		}
		if mig.DurableWrites && (inst.Spec.Role == RoleAssignment || mig.ReceiveAttemptID == "" || !holdsActive(inst)) {
			errs = append(errs, field.Invalid(spec.Child("migration", "durableWrites"), mig.DurableWrites, "only a live migration's target has it, once it is Active or an Execution"))
		}
	}
	// The migration groups are a Host label's value (the source's, copied).
	if g := inst.Spec.MigrationGroup; g != "" {
		errs = append(errs, validateLabelValue(g, spec.Child("migrationGroup"))...)
	}
	if g := inst.Status.HostMigrationGroup; g != "" {
		errs = append(errs, validateLabelValue(g, status.Child("hostMigrationGroup"))...)
	}
	errs = append(errs, validateHostAddresses(inst.Status.HostAddresses, status.Child("hostAddresses"))...)
	if g := inst.Status.EndedHostGeneration; g != "" {
		errs = append(errs, validateGenerationName(g, status.Child("endedHostGeneration"))...)
	}
	if mig := inst.Spec.Class.Migration; mig != nil {
		modes, seen := []MigrationMode{MigrationModeLive, MigrationModeOffline}, map[MigrationMode]bool{}
		for i, mode := range mig.Modes {
			path := spec.Child("class", "migration", "modes").Index(i)
			if !slices.Contains(modes, mode) {
				errs = append(errs, field.NotSupported(path, mode, modes))
			}
			if seen[mode] {
				errs = append(errs, field.Duplicate(path, mode))
			}
			seen[mode] = true
		}
	}
	if mig := inst.Status.Migration; mig != nil {
		phases := []InstanceMigrationPhase{InstanceMigrationRunning, InstanceMigrationCancelRequested, InstanceMigrationSucceeded, InstanceMigrationFailed, InstanceMigrationCancelled}
		if mig.Phase != "" && !slices.Contains(phases, mig.Phase) {
			errs = append(errs, field.NotSupported(status.Child("migration", "phase"), mig.Phase, phases))
		}
		if mig.DurableWrites && mig.Phase != InstanceMigrationSucceeded {
			errs = append(errs, field.Invalid(status.Child("migration", "durableWrites"), mig.DurableWrites, "only a migration that Succeeded has it"))
		}
		if mig.AttemptID != "" {
			errs = append(errs, validateAttemptID(mig.AttemptID, status.Child("migration", "attemptID"))...)
		}
	}
	return errs
}

// validateHostName checks a reference to a Host by name: a DNS-1123 label,
// as Host names are.
func validateHostName(name string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	return errs
}

// validateLabelValue checks a value copied from or matched against a label:
// a valid label value.
func validateLabelValue(v string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsValidLabelValue(v) {
		errs = append(errs, field.Invalid(p, v, msg))
	}
	return errs
}

// validateAttemptID checks a migration attempt id: 1 to 64 letters, digits
// and dashes, as the ERI takes it (a UUID is one).
func validateAttemptID(id string, p *field.Path) field.ErrorList {
	if id == "" || len(id) > 64 || strings.Trim(id, "-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" {
		return field.ErrorList{field.Invalid(p, id, "must be 1 to 64 letters, digits and dashes")}
	}
	return nil
}

// holdsActive: o is the instance that its epoch's Machine runs in, no target.
func holdsActive(o *MachineInstance) bool {
	return o.Spec.Role == RoleActive || o.Spec.Role == RoleExecution
}

// durableWrites is spec.migration.durableWrites of the target o.
func durableWrites(o *MachineInstance) bool {
	return o.Spec.Migration != nil && o.Spec.Migration.DurableWrites
}

// receiveAttempt is the attempt the target o receives, "" for none.
func receiveAttempt(o *MachineInstance) string {
	if o.Spec.Migration == nil {
		return ""
	}
	return o.Spec.Migration.ReceiveAttemptID
}
