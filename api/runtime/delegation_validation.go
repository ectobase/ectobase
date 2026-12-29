// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

var instanceRoles = []Role{RoleMigrationTarget, RoleAssignment, RoleExecution, RoleReservation}

// forbidden collects a Forbidden error for each field that is set.
type forbidden struct {
	errs field.ErrorList
	why  string
}

func (f *forbidden) when(set bool, p *field.Path) {
	if set {
		f.errs = append(f.errs, field.Forbidden(p, f.why))
	}
}

// validateInstanceRole checks what each role of an instance requires and
// forbids. The role is explicit: no field stands in for it.
//   - Assignment: a range, and never a host;
//   - Execution: an assignment and a cell; it delegates nothing;
//   - MigrationTarget: as an Execution, which it becomes;
//   - Reservation: what it holds a place for, and nothing that is for a run.
func validateInstanceRole(inst *MachineInstance) field.ErrorList {
	spec, status := field.NewPath("spec"), field.NewPath("status")
	hostLabel := field.NewPath("metadata", "labels").Key(LabelHost)
	switch inst.Spec.Role {
	case RoleReservation:
		f := forbidden{errs: validateInstanceName(inst), why: "it only holds a place, and nothing ever runs for it"}
		if inst.Spec.Reservation == nil {
			f.errs = append(f.errs, field.Required(spec.Child("reservation"), "what it holds a place for"))
		}
		f.when(inst.Spec.Delegation != nil, spec.Child("delegation"))
		f.when(inst.Spec.AssignmentRef != nil, spec.Child("assignmentRef"))
		f.when(inst.Spec.TargetHostRef != nil, spec.Child("targetHostRef"))
		f.when(inst.Spec.Migration != nil, spec.Child("migration"))
		f.when(inst.Status.Delegation != nil, status.Child("delegation"))
		f.when(inst.Status.Execution != nil, status.Child("execution"))
		f.when(inst.Status.Migration != nil, status.Child("migration"))
		return f.errs

	case RoleAssignment:
		f := forbidden{errs: validateInstanceName(inst), why: "an assignment runs on no host: its cell runs executions of it"}
		f.when(inst.Spec.HostRef != nil, spec.Child("hostRef"))
		f.when(inst.Labels[LabelHost] != "", hostLabel)
		f.when(inst.Spec.TargetHostRef != nil, spec.Child("targetHostRef"))
		f.when(inst.Spec.Reservation != nil, spec.Child("reservation"))
		f.why = "only on role " + string(RoleExecution)
		f.when(inst.Spec.AssignmentRef != nil, spec.Child("assignmentRef"))
		if inst.Spec.Delegation == nil || inst.Spec.Delegation.From == nil {
			f.why = "only on an assignment that a live migration goes to (spec.delegation.from)"
			f.when(receiveAttempt(inst) != "", spec.Child("migration", "receiveAttemptID"))
			f.when(inst.Spec.MigrationGroup != "", spec.Child("migrationGroup"))
		} else {
			from := spec.Child("delegation", "from")
			if inst.Spec.Delegation.From.AssignmentUID == "" {
				f.errs = append(f.errs, field.Required(from.Child("assignmentUID"), ""))
			}
			if receiveAttempt(inst) == "" {
				f.errs = append(f.errs, field.Required(spec.Child("migration", "receiveAttemptID"), "the attempt it receives"))
			}
			f.why = "only on a grant"
			f.when(inst.Spec.Delegation.From.GrantUID != "", from.Child("grantUID"))
		}
		if inst.Spec.Delegation == nil {
			f.errs = append(f.errs, field.Required(spec.Child("delegation"), "an assignment gives its cell a range of epochs"))
			return f.errs
		}
		f.why = "only on a grant"
		f.when(inst.Spec.Delegation.Withdrawn, spec.Child("delegation", "withdrawn"))
		f.errs = append(f.errs, validateDelegation(inst.Spec.Delegation, inst.Spec.Epoch, MaxDelegatedMachineEpoch)...)
		f.errs = append(f.errs, validateDelegationStatus(inst, status.Child("delegation"))...)
		return append(f.errs, validateExecutionRecord(inst, status.Child("execution"))...)

	case RoleExecution, RoleMigrationTarget:
		f := forbidden{errs: validateInstanceName(inst), why: "an execution delegates nothing: only on role " + string(RoleAssignment)}
		f.when(inst.Spec.Delegation != nil, spec.Child("delegation"))
		f.when(inst.Status.Delegation != nil, status.Child("delegation"))
		f.when(inst.Status.Execution != nil, status.Child("execution"))
		f.why = "only on role " + string(RoleAssignment)
		f.when(inst.Spec.EvictionStrategy != "", spec.Child("evictionStrategy"))
		f.why = "the cell's host scheduler picks the host"
		f.when(inst.Spec.TargetHostRef != nil && inst.Spec.Role == RoleMigrationTarget, spec.Child("targetHostRef"))
		f.why = "an execution stays in its assignment's cell"
		f.when(inst.Spec.CellSelector != nil, spec.Child("cellSelector"))
		f.when(inst.Spec.PreviousCellRef != nil, spec.Child("previousCellRef"))
		f.when(len(inst.Spec.AvoidCells) > 0, spec.Child("avoidCells"))
		if inst.Spec.CellRef == nil {
			f.errs = append(f.errs, field.Required(spec.Child("cellRef"), "the assignment's cell"))
		}
		if inst.Spec.Role == RoleMigrationTarget && receiveAttempt(inst) == "" {
			f.errs = append(f.errs, field.Required(spec.Child("migration", "receiveAttemptID"), "the attempt it receives"))
		}
		return append(f.errs, validateAssignmentRef(inst.Spec.AssignmentRef, spec.Child("assignmentRef"))...)
	}
	return field.ErrorList{field.NotSupported(spec.Child("role"), inst.Spec.Role, instanceRoles)}
}

// validateInstanceName: an instance of a delegated Machine is named after
// its epoch, so no epoch has two.
func validateInstanceName(inst *MachineInstance) field.ErrorList {
	if want := fmt.Sprintf("%s.e%d", inst.Spec.MachineRef.Name, inst.Spec.Epoch); inst.Name != want {
		return field.ErrorList{field.Invalid(field.NewPath("metadata", "name"), inst.Name, "must be <spec.machineRef.name>.e<spec.epoch>, "+want)}
	}
	return nil
}

// validateInstanceRoleUpdate: the role of an instance never changes, nor what goes
// with it, and its delegation and its execution only move forward. A live migration's
// target becomes an execution, once.
func validateInstanceRoleUpdate(cur, old *MachineInstance) field.ErrorList {
	spec, status := field.NewPath("spec"), field.NewPath("status")
	reached := old.Spec.Role == RoleMigrationTarget && old.Spec.Reservation == nil && cur.Spec.Role == RoleExecution
	if cur.Spec.Role != old.Spec.Role && !reached {
		return field.ErrorList{field.Forbidden(spec.Child("role"), fmt.Sprintf("is %q for good: only a live migration's target changes it, to %s", old.Spec.Role, RoleExecution))}
	}
	errs := apimachineryvalidation.ValidateImmutableField(cur.Spec.Epoch, old.Spec.Epoch, spec.Child("epoch"))
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(cur.Spec.MachineRef, old.Spec.MachineRef, spec.Child("machineRef"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(cur.Spec.Delegation, old.Spec.Delegation, spec.Child("delegation"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(cur.Spec.AssignmentRef, old.Spec.AssignmentRef, spec.Child("assignmentRef"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(cur.Spec.MigrationGroup, old.Spec.MigrationGroup, spec.Child("migrationGroup"))...)
	errs = append(errs, validateDelegationStatusUpdate(cur, old, status.Child("delegation"))...)

	return append(errs, validateExecutionRecordUpdate(cur, old, status.Child("execution"))...)
}

// validateDelegation checks a range after epoch: DelegatedEpochs long, and
// ending at limit at most.
func validateDelegation(d *EpochDelegation, epoch, limit int64) field.ErrorList {
	if d == nil {
		return nil
	}
	p := field.NewPath("spec", "delegation", "upToEpoch")
	want, err := DelegatedRangeEnd(epoch, limit)
	switch {
	case err != nil:
		return field.ErrorList{field.Invalid(p, d.UpToEpoch, err.Error())}
	case d.UpToEpoch != want:
		return field.ErrorList{field.Invalid(p, d.UpToEpoch, fmt.Sprintf("must be spec.epoch+%d, %d", DelegatedEpochs, want))}
	}
	return nil
}

func validateAssignmentRef(ref *AssignmentReference, p *field.Path) field.ErrorList {
	if ref == nil {
		return field.ErrorList{field.Required(p, "the assignment it belongs to")}
	}
	var errs field.ErrorList
	if ref.Name == "" {
		errs = append(errs, field.Required(p.Child("name"), ""))
	}
	if ref.UID == "" {
		errs = append(errs, field.Required(p.Child("uid"), "the central instance's UID"))
	}
	return errs
}

var delegationPhases = []DelegationPhase{DelegationPhasePreparing, DelegationPhaseActive, DelegationPhaseRevoking, DelegationPhaseRevoked}

// revokeReasons are the reasons of central's Fence of a whole range.
var revokeReasons = []FenceReason{FenceReasonCellLost, FenceReasonManual}

func validateDelegationStatus(inst *MachineInstance, p *field.Path) field.ErrorList {
	s := inst.Status.Delegation
	if s == nil {
		return nil
	}
	var errs field.ErrorList
	if !slices.Contains(delegationPhases, s.Phase) {
		errs = append(errs, field.NotSupported(p.Child("phase"), s.Phase, delegationPhases))
	}
	if isCopy(inst) {
		f := forbidden{errs: errs, why: "only on central's assignment: the cell agent delivers the phase alone"}
		f.when(s.RevokeReason != "", p.Child("revokeReason"))
		f.when(s.Subjects != nil, p.Child("subjects"))
		return f.errs
	}
	switch {
	case s.RevokeReason == "":
	case s.Phase != DelegationPhaseRevoking && s.Phase != DelegationPhaseRevoked:
		errs = append(errs, field.Forbidden(p.Child("revokeReason"), "only once the delegation is being revoked"))
	case !slices.Contains(revokeReasons, s.RevokeReason):
		errs = append(errs, field.NotSupported(p.Child("revokeReason"), s.RevokeReason, revokeReasons))
	}
	errs = append(errs, validateSubjects(s.Subjects, DelegatedEpochs, p.Child("subjects"))...)
	if !s.Subjects.empty() {
		switch {
		case s.Phase == DelegationPhaseRevoked && s.RevokeReason == "":
			errs = append(errs, field.Forbidden(p.Child("subjects"), "a delegation is Revoked without a Fence (revokeReason) only once every subject was released"))
		case s.Phase != DelegationPhaseRevoked && !slices.Contains(inst.Finalizers, FinalizerDelegation):
			errs = append(errs, errRecordUnheld())
		}
	}
	return errs
}

// validateDelegationStatusUpdate: a delegation's phase never goes back, and
// central takes every step of it: Revoked only after Revoking, which is
// written before anything is fenced. A cell copy may skip a phase its agent
// did not see.
func validateDelegationStatusUpdate(cur, old *MachineInstance, p *field.Path) field.ErrorList {
	was, now := old.Status.Delegation, cur.Status.Delegation
	if was == nil {
		was = &InstanceDelegationStatus{Phase: DelegationPhasePreparing}
	} else if now == nil {
		return field.ErrorList{field.Forbidden(p, "is never removed")}
	}
	if now == nil {
		return nil
	}
	var errs field.ErrorList
	from, to := slices.Index(delegationPhases, was.Phase), slices.Index(delegationPhases, now.Phase)
	switch {
	case to < from:
		errs = append(errs, field.Forbidden(p.Child("phase"), fmt.Sprintf("is %s and never goes back to %s", was.Phase, now.Phase)))
	case now.Phase == DelegationPhaseRevoked && from < slices.Index(delegationPhases, DelegationPhaseRevoking) && !isCopy(cur):
		errs = append(errs, field.Forbidden(p.Child("phase"), fmt.Sprintf("is %s: it is Revoking before it is Revoked", was.Phase)))
	}
	if was.RevokeReason != "" && now.RevokeReason != was.RevokeReason {
		errs = append(errs, field.Forbidden(p.Child("revokeReason"), "is set once and never changes"))
	}
	added, changed := subjectChanges(now.Subjects, was.Subjects)
	switch sp := p.Child("subjects"); {
	case len(added)+len(changed) > 0 && from >= slices.Index(delegationPhases, DelegationPhaseRevoking):
		errs = append(errs, field.Forbidden(sp, fmt.Sprintf("is frozen since the delegation is %s: %s", was.Phase, strings.Join(append(added, changed...), ", "))))
	case len(changed) > 0:
		errs = append(errs, field.Forbidden(sp, "a recorded subject stays as it is until it is released: "+strings.Join(changed, ", ")))
	}
	return errs
}

// validateExecutionRecord checks an assignment's status.execution: an epoch
// of its range, never the assignment's own; on the cell's copy, where it is
// the record its Fence is made of, also that record.
func validateExecutionRecord(inst *MachineInstance, p *field.Path) field.ErrorList {
	e := inst.Status.Execution
	if e == nil {
		return nil
	}
	var errs field.ErrorList
	if e.Epoch <= inst.Spec.Epoch || e.Epoch > inst.Spec.Delegation.UpToEpoch {
		errs = append(errs, field.Invalid(p.Child("epoch"), e.Epoch,
			fmt.Sprintf("must be an epoch of the delegated range, %d to %d", inst.Spec.Epoch+1, inst.Spec.Delegation.UpToEpoch)))
	}
	if e.HostRef != nil {
		errs = append(errs, validateHostRef(*e.HostRef, p.Child("hostRef"))...)
	}
	errs = append(errs, validateHandover(inst, p.Child("handover"))...)
	errs = append(errs, validateMissingWrites(e.MissingWrites, p.Child("missingWrites"))...)
	if !isCopy(inst) {
		f := forbidden{errs: errs, why: "only on the cell's copy: central has the epoch, the host and that the cell gave the Machine back as a report"}
		f.when(e.FenceReason != "", p.Child("fenceReason"))
		f.when(e.Release != nil && !e.GivenBack(), p.Child("release"))
		f.when(e.Previous != nil, p.Child("previous"))
		f.when(e.Subjects != nil, p.Child("subjects"))
		f.when(e.LastEpoch != 0, p.Child("lastEpoch"))
		f.when(e.Migration != nil, p.Child("migration"))
		return f.errs
	}
	if e.LastEpoch != 0 && (e.LastEpoch <= e.Epoch || e.LastEpoch > inst.Spec.Delegation.UpToEpoch) {
		errs = append(errs, field.Invalid(p.Child("lastEpoch"), e.LastEpoch,
			fmt.Sprintf("must be an epoch of the delegated range above the current one, %d to %d", e.Epoch+1, inst.Spec.Delegation.UpToEpoch)))
	}
	if m := e.Migration; m != nil {
		mp := p.Child("migration")
		if e.LastEpoch == 0 {
			errs = append(errs, field.Required(p.Child("lastEpoch"), "the epoch the migration goes to"))
		}
		if m.AttemptID == "" {
			errs = append(errs, field.Required(mp.Child("attemptID"), ""))
		}
		if m.StartedAt.IsZero() {
			errs = append(errs, field.Required(mp.Child("startedAt"), ""))
		}
		if e.Release != nil || e.FenceReason != "" {
			errs = append(errs, field.Forbidden(mp, "ends with the epoch (release, fenceReason)"))
		}
	}
	if r := e.Release; r != nil {
		rp := p.Child("release")
		errs = append(errs, validateExecutionEnd(r.Reason, append([]ExecutionEndReason{ExecutionNoRoom}, releaseReasons...), map[string]metav1.Time{"since": r.Since}, rp)...)
		if e.Used() == inst.Spec.Delegation.UpToEpoch && !e.GivenBack() {
			errs = append(errs, field.Forbidden(rp, "the last epoch of the range has no successor: only central ends it"))
		}
	}
	if l := e.Previous; l != nil {
		errs = append(errs, validateExecutionEnd(l.Reason, append([]ExecutionEndReason{ExecutionHostLost}, releaseReasons...),
			map[string]metav1.Time{"endedAt": l.EndedAt, "advancedAt": l.AdvancedAt}, p.Child("previous"))...)
		if l.HostRef != nil {
			errs = append(errs, validateHostRef(*l.HostRef, p.Child("previous", "hostRef"))...)
		}
	}
	switch why := p.Child("fenceReason"); {
	case e.FenceReason == "":
	case !slices.Contains(cellFenceReasons, e.FenceReason):
		errs = append(errs, field.NotSupported(why, e.FenceReason, cellFenceReasons))
	case e.Used() == inst.Spec.Delegation.UpToEpoch:
		errs = append(errs, field.Forbidden(why, "the last epoch of the range has no successor: only central ends it"))
	case e.FenceReason == FenceReasonHostLost && e.HostRef == nil:
		errs = append(errs, field.Required(p.Child("hostRef"), "the lost host"))
	case e.FenceReason == FenceReasonReleaseUnsure && e.Release == nil && inactive(inst) == "":
		errs = append(errs, field.Forbidden(why, "only of an epoch that was given up (release), or whose assignment ends"))
	}
	// The offset is the same for every subject, and every base epoch is at
	// least 1.
	errs = append(errs, validateSubjects(e.Subjects, e.Epoch-inst.Spec.Epoch, p.Child("subjects"))...)
	if !e.Subjects.empty() && !slices.Contains(inst.Finalizers, FinalizerDelegation) {
		errs = append(errs, errRecordUnheld())
	}
	return errs
}

// validateMissingWrites checks that each entry names a volume, once, and an epoch.
func validateMissingWrites(list []MissingWrites, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	seen := map[types.UID]bool{}
	for i, m := range list {
		switch at := p.Index(i); {
		case m.VolumeUID == "":
			errs = append(errs, field.Required(at.Child("volumeUID"), ""))
		case seen[m.VolumeUID]:
			errs = append(errs, field.Duplicate(at.Child("volumeUID"), m.VolumeUID))
		case m.Epoch <= 0:
			errs = append(errs, field.Invalid(at.Child("epoch"), m.Epoch, "must be greater than zero"))
		case len(m.Host) > validation.DNS1123SubdomainMaxLength:
			errs = append(errs, field.TooLong(at.Child("host"), "", validation.DNS1123SubdomainMaxLength))
		}
		seen[m.VolumeUID] = true
	}
	return errs
}

// Used is the last epoch that the cell used: the next one is above it.
func (e *InstanceExecution) Used() int64 { return max(e.Epoch, e.LastEpoch) }

// GivenBack: the cell had no room for the Machine, and does not start it any more.
func (e *InstanceExecution) GivenBack() bool {
	return e.Release != nil && e.Release.Reason == ExecutionNoRoom
}

// inactive is why asg gives its cell no more epochs, "" while it does.
func inactive(asg *MachineInstance) string {
	switch d := asg.Status.Delegation; {
	case !asg.DeletionTimestamp.IsZero():
		return "the assignment is being deleted"
	case d == nil || d.Phase != DelegationPhaseActive:
		return "the delegation is not Active"
	}
	return ""
}

// handoverStates are those of the cell that a live migration leaves (false), and of the
// one that it goes to (true).
var handoverStates = map[HandoverState]bool{HandoverSending: false, HandoverStayed: false, HandoverLeft: false, HandoverLost: false,
	HandoverReceiving: true, HandoverNoGuest: true, HandoverTookOver: true}

// validateHandover checks a cell's part in a live migration between cells. While it is
// not settled whose the Machine is, the epoch neither ends nor migrates inside the cell.
// Once the assignment ends, a target without a guest has nothing to wait for: if its host is
// lost, the cell cuts it off like any other, or its interfaces would be held until the host
// is back. That such an end is final is what makes it safe: neither the deletion nor the
// phase is ever undone, and no epoch follows (validateDelegationStatusUpdate,
// validateExecutionRecordUpdate). A phase that is not Active is Revoking or Revoked here, as
// the first execution needs an Active one: a handover never meets Preparing.
// So no execution starts here any more, also if a promotion that was on its way arrives
// later. The backend settles that against the end of the range, by its own record, and central
// starts the Machine anew only after that end.
func validateHandover(inst *MachineInstance, p *field.Path) field.ErrorList {
	e := inst.Status.Execution
	h := e.Handover
	if h == nil {
		return nil
	}
	receives, known := handoverStates[h.State]
	if !known {
		return field.ErrorList{field.NotSupported(p.Child("state"), h.State, slices.Sorted(maps.Keys(handoverStates)))}
	}
	errs := validateAttemptID(h.AttemptID, p.Child("attemptID"))
	if receives && inst.Spec.Delegation.From == nil {
		errs = append(errs, field.Forbidden(p.Child("state"), "only an assignment with spec.delegation.from receives a Machine from another cell"))
	}
	switch h.State {
	case HandoverSending, HandoverReceiving, HandoverNoGuest:
		if e.Release != nil || e.FenceReason != "" && (h.State != HandoverNoGuest || inactive(inst) == "") {
			errs = append(errs, field.Forbidden(p.Child("state"), fmt.Sprintf("is %s: the epoch does not end meanwhile (release, fenceReason)", h.State)))
		}
		if e.Migration != nil {
			errs = append(errs, field.Forbidden(p.Child("state"), fmt.Sprintf("is %s: there is no migration inside the cell meanwhile", h.State)))
		}
	}
	if h.State == HandoverSending && h.Endpoint == "" {
		errs = append(errs, field.Required(p.Child("endpoint"), "where the source sends the guest"))
	}
	return errs
}

// validateHandoverUpdate: a cell gives the Machine up only once per attempt, on the
// order of central that its copy has, and what is settled stays. The epoch rises only in
// the cell that has the Machine, and what it knows of the last migration goes along.
// That the source's host and the backend said what the new state says is the cell's
// admission's to check.
func validateHandoverUpdate(cur *MachineInstance, now, was *InstanceExecution, first bool, inactive string, p *field.Path) field.ErrorList {
	h, prev := now.Handover, was.Handover
	if first {
		switch from := cur.Spec.Delegation.From != nil; {
		case from && (h == nil || h.State != HandoverReceiving || h.AttemptID != receiveAttempt(cur)):
			return field.ErrorList{field.Invalid(p, h, "the first execution of a prepared range receives the guest of the assignment's attempt")}
		case !from && h != nil:
			return field.ErrorList{field.Forbidden(p, "is set once a live migration begins")}
		}
		return nil
	}
	gone := func(s HandoverState) bool { return s == HandoverLeft || s == HandoverLost }
	open := prev != nil && slices.Contains([]HandoverState{HandoverSending, HandoverLeft, HandoverLost, HandoverReceiving, HandoverNoGuest}, prev.State)
	if now.Epoch > was.Epoch {
		switch {
		case open:
			return field.ErrorList{field.Forbidden(p, fmt.Sprintf("is %s: no epoch follows, as the Machine is not this cell's", prev.State))}
		case !apiequality.Semantic.DeepEqual(h, prev):
			return field.ErrorList{field.Forbidden(p, "goes along with the epoch as it is")}
		}
		return nil
	}
	if prev != nil && open && !gone(prev.State) && !apiequality.Semantic.DeepEqual(recorded(now.Subjects), recorded(was.Subjects)) &&
		(prev.State != HandoverNoGuest || inactive == "") {
		return field.ErrorList{field.Forbidden(p, fmt.Sprintf("is %s: no subject comes or goes meanwhile", prev.State))}
	}
	if apiequality.Semantic.DeepEqual(h, prev) {
		return nil
	}
	if h == nil {
		return field.ErrorList{field.Forbidden(p, "is never removed")}
	}
	if !open {
		m := cur.Spec.Migration
		switch {
		case h.State != HandoverSending && h.State != HandoverStayed:
			return field.ErrorList{field.Forbidden(p.Child("state"), fmt.Sprintf("does not begin with %s", h.State))}
		case prev != nil && prev.AttemptID == h.AttemptID:
			return field.ErrorList{field.Forbidden(p.Child("attemptID"), "of an attempt that is settled: nothing changes any more")}
		case m == nil || m.AttemptID != h.AttemptID || m.TargetEndpoint != h.Endpoint:
			return field.ErrorList{field.Invalid(p, h.AttemptID, "must be the attempt and the endpoint that central ordered (spec.migration)")}
		case h.State == HandoverSending && (m.Withdrawn || inactive != "" || now.Release != nil || now.FenceReason != ""):
			return field.ErrorList{field.Forbidden(p.Child("state"), "the cell gives the Machine up only for an order that stands, and while the epoch and the delegation go on")}
		}
		return nil
	}
	next := map[HandoverState][]HandoverState{
		HandoverSending:   {HandoverStayed, HandoverLeft, HandoverLost},
		HandoverReceiving: {HandoverReceiving, HandoverNoGuest, HandoverTookOver},
		HandoverNoGuest:   {HandoverNoGuest, HandoverTookOver},
	}[prev.State]
	switch {
	case !slices.Contains(next, h.State):
		return field.ErrorList{field.Forbidden(p.Child("state"), fmt.Sprintf("is %s and does not become %s", prev.State, h.State))}
	case h.AttemptID != prev.AttemptID:
		return field.ErrorList{field.Forbidden(p.Child("attemptID"), "is set with the attempt")}
	case prev.Endpoint != "" && h.Endpoint != prev.Endpoint:
		return field.ErrorList{field.Forbidden(p.Child("endpoint"), "is set once")}
	case gone(h.State) && now.Release == nil && now.FenceReason == "" && inactive == "":
		return field.ErrorList{field.Required(p.Child("state"), "a cell that the Machine left ends its epoch in the same write (release, fenceReason)")}
	}
	return nil
}

// releaseReasons are those for which a cell ends an epoch by its own host, and takes the
// next one.
var releaseReasons = []ExecutionEndReason{ExecutionMigration, ExecutionTerminated, ExecutionMemoryDropped, ExecutionBindingChanged}

func validateExecutionEnd(why ExecutionEndReason, allowed []ExecutionEndReason, times map[string]metav1.Time, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	if !slices.Contains(allowed, why) {
		errs = append(errs, field.NotSupported(p.Child("reason"), why, allowed))
	}
	for _, name := range slices.Sorted(maps.Keys(times)) {
		if t := times[name]; t.IsZero() {
			errs = append(errs, field.Required(p.Child(name), ""))
		}
	}
	return errs
}

// validateExecutionRecordUpdate: the cell moves its Machine by this record
// alone. On its copy
//   - the first execution, a later one and an added subject need an Active
//     delegation, and an assignment that is not being deleted;
//   - the epoch rises to the next unused one, from a released or a frozen epoch, and
//     starts as neither; or, at the switchover of a live migration whose endpoint was
//     handed off, to the epoch that goes to, with the same subjects;
//   - no epoch follows one with which the cell gave the Machine back (GivenBack);
//   - a live migration takes the next unused epoch, which stays used. Its start and
//     its endpoint are set once, it is never resumed once it is given up, and
//     no subject comes, changes or goes meanwhile;
//   - a live migration to another cell leaves the epoch as it is until it is settled
//     (validateHandoverUpdate);
//   - an epoch that is released or frozen stays so and gets no subject, and
//     keeps its reason and its host. A released one may still be frozen, as its
//     host may be lost before it let go; that write, or the order to end the
//     host's generation before it, names the host if the release named none. A
//     frozen one is not released.
//
// That nothing is left of a released epoch, that the host is the execution's own,
// that a migration ends as its source says, and that the Fence of a frozen one is Complete and of its record, is the cell's
// admission's to check.
//
// Central's is a report of it, which may miss steps but not go back.
func validateExecutionRecordUpdate(cur, old *MachineInstance, p *field.Path) field.ErrorList {
	was, now := old.Status.Execution, cur.Status.Execution
	switch {
	case now == nil && was == nil:
		return nil
	case now == nil:
		return field.ErrorList{field.Forbidden(p, "is never removed: its epochs would be used again")}
	case was != nil && now.Epoch < was.Epoch:
		return field.ErrorList{field.Invalid(p.Child("epoch"), now.Epoch, fmt.Sprintf("may not decrease below %d", was.Epoch))}
	case !isCopy(cur):
		return nil
	case was == nil:
		was = &InstanceExecution{Epoch: cur.Spec.Epoch}
	}
	inactive := inactive(cur)
	errs := validateHandoverUpdate(cur, now, was, old.Status.Execution == nil, inactive, p.Child("handover"))
	added, changed := subjectChanges(now.Subjects, was.Subjects)
	epoch, why, subjects := p.Child("epoch"), p.Child("fenceReason"), p.Child("subjects")
	if now.Epoch > was.Epoch {
		over := was.Migration != nil && now.Epoch == was.LastEpoch
		switch {
		case over && was.Migration.HandedOff == "":
			errs = append(errs, field.Forbidden(epoch, "the migration to it has not handed off its endpoint"))
		case over && !apiequality.Semantic.DeepEqual(recorded(now.Subjects), recorded(was.Subjects.shifted(now.Epoch-was.Epoch))):
			errs = append(errs, field.Forbidden(subjects, "are those of the epoch before, at the new one: a live migration changes none"))
		case !over && now.Epoch != was.Used()+1:
			errs = append(errs, field.Invalid(epoch, now.Epoch, fmt.Sprintf("must be %d: a cell takes one epoch after the other", was.Used()+1)))
		}
		if now.LastEpoch != 0 {
			errs = append(errs, field.Forbidden(p.Child("lastEpoch"), "a new epoch is the last one"))
		}
		if !over && old.Status.Execution != nil && was.FenceReason == "" && was.Release == nil {
			errs = append(errs, field.Forbidden(epoch, fmt.Sprintf("epoch %d is neither released (release) nor frozen for its Fence (fenceReason)", was.Epoch)))
		}
		if was.GivenBack() {
			errs = append(errs, field.Forbidden(epoch, fmt.Sprintf("the cell gave the Machine back with epoch %d: only central starts it again", was.Epoch)))
		}
		if inactive != "" {
			errs = append(errs, field.Forbidden(epoch, inactive))
		}
		if now.FenceReason != "" {
			errs = append(errs, field.Forbidden(why, "a new epoch starts unfrozen"))
		}
		if now.Release != nil {
			errs = append(errs, field.Forbidden(p.Child("release"), "a new epoch starts unreleased"))
		}
		return errs
	}
	if !apiequality.Semantic.DeepEqual(now.Previous, was.Previous) {
		errs = append(errs, field.Forbidden(p.Child("previous"), "is set with the epoch"))
	}
	ended := was.FenceReason != "" || was.Release != nil
	errs = append(errs, validateExecutionMigrationUpdate(now, was, ended, inactive, p)...)
	if was.FenceReason != "" && now.FenceReason != was.FenceReason {
		errs = append(errs, field.Forbidden(why, "is set once, and goes only with the next epoch"))
	}
	if ended && !apiequality.Semantic.DeepEqual(now.Release, was.Release) {
		errs = append(errs, field.Forbidden(p.Child("release"), "is set once, and goes only with the next epoch; an epoch frozen for its Fence is not released"))
	}
	// The execution may have been bound while its release was written.
	named := was.HostRef == nil && was.FenceReason == "" && now.FenceReason != ""
	if ended && !named && !apiequality.Semantic.DeepEqual(now.HostRef, was.HostRef) {
		errs = append(errs, field.Forbidden(p.Child("hostRef"), "is frozen with release and fenceReason"))
	}
	switch what := strings.Join(append(added, changed...), ", "); {
	case what == "":
	case ended:
		errs = append(errs, field.Forbidden(subjects, "is frozen with release and fenceReason: "+what))
	case len(changed) > 0:
		errs = append(errs, field.Forbidden(subjects, "a recorded subject stays as it is until it is released: "+what))
	case inactive != "":
		errs = append(errs, field.Forbidden(subjects, inactive+": "+what))
	}
	return errs
}

// validateExecutionMigrationUpdate checks what an update of the same epoch does to
// its live migration.
func validateExecutionMigrationUpdate(now, was *InstanceExecution, ended bool, inactive string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	last, mp := p.Child("lastEpoch"), p.Child("migration")
	begins := now.Migration != nil && was.Migration == nil
	switch {
	case begins && now.LastEpoch != was.Used()+1:
		errs = append(errs, field.Invalid(last, now.LastEpoch, fmt.Sprintf("must be %d: a migration takes the next unused epoch", was.Used()+1)))
	case !begins && now.LastEpoch != was.LastEpoch:
		errs = append(errs, field.Forbidden(last, "changes only with the next epoch or the next migration: a used epoch is never used again"))
	}
	if now.Migration == nil {
		return errs
	}
	if !apiequality.Semantic.DeepEqual(recorded(now.Subjects), recorded(was.Subjects)) {
		errs = append(errs, field.Forbidden(p.Child("subjects"), "stay as they are while a migration is under way"))
	}
	if begins {
		switch {
		case ended:
			errs = append(errs, field.Forbidden(mp, "the epoch has ended"))
		case inactive != "":
			errs = append(errs, field.Forbidden(mp, inactive))
		}
		return errs
	}
	if !now.Migration.StartedAt.Equal(&was.Migration.StartedAt) {
		errs = append(errs, field.Forbidden(mp.Child("startedAt"), "is set with the migration"))
	}
	if now.Migration.AttemptID != was.Migration.AttemptID {
		errs = append(errs, field.Forbidden(mp.Child("attemptID"), "is set with the migration"))
	}
	if now.Migration.HandedOff != was.Migration.HandedOff && (was.Migration.HandedOff != "" || was.Migration.RollingBack != "") {
		errs = append(errs, field.Forbidden(mp.Child("handedOff"), "is set once, and not once the migration is given up"))
	}
	if was.Migration.RollingBack != "" && now.Migration.RollingBack == "" {
		errs = append(errs, field.Forbidden(mp.Child("rollingBack"), "a migration that is given up is not resumed"))
	}
	return errs
}

// shifted is s as the execution k epochs up has it.
func (s *DelegatedSubjects) shifted(k int64) *DelegatedSubjects {
	out := s.DeepCopy()
	if out != nil {
		for i := range out.Volumes {
			out.Volumes[i].UpToEpoch += k
		}
		for i := range out.Plugins {
			for j := range out.Plugins[i].Interfaces {
				out.Plugins[i].Interfaces[j].UpToEpoch += k
			}
		}
	}
	return out
}

// isCopy reports whether inst is a cell's copy of a central instance.
func isCopy(inst *MachineInstance) bool { return inst.Labels[LabelCentralUID] != "" }

func errRecordUnheld() *field.Error {
	return field.Required(field.NewPath("metadata", "finalizers"), FinalizerDelegation+": it holds the record of what is to be fenced or released")
}

func (s *DelegatedSubjects) empty() bool { return s == nil || len(s.Volumes)+len(s.Plugins) == 0 }

// validateSubjects checks a record: each volume and each interface once, each
// at the epoch of its assignment grant plus offset.
func validateSubjects(s *DelegatedSubjects, offset int64, p *field.Path) field.ErrorList {
	if s == nil {
		return nil
	}
	var errs field.ErrorList
	volumes, plugins, interfaces := sets.New[types.UID](), sets.New[string](), sets.New[string]()
	for i, v := range s.Volumes {
		vp := p.Child("volumes").Index(i)
		switch {
		case v.VolumeUID == "":
			errs = append(errs, field.Required(vp.Child("volumeUID"), ""))
		case volumes.Has(v.VolumeUID):
			errs = append(errs, field.Duplicate(vp.Child("volumeUID"), v.VolumeUID))
		}
		volumes.Insert(v.VolumeUID)
		for _, msg := range validation.IsDNS1123Label(v.Pool) {
			errs = append(errs, field.Invalid(vp.Child("pool"), v.Pool, msg))
		}
		if v.UpToEpoch <= offset {
			errs = append(errs, field.Invalid(vp.Child("upToEpoch"), v.UpToEpoch, fmt.Sprintf("must be the epoch of the volume's assignment grant+%d", offset)))
		}
	}
	for i, n := range s.Plugins {
		np := p.Child("plugins").Index(i)
		for _, msg := range validation.IsQualifiedName(n.Plugin) {
			errs = append(errs, field.Invalid(np.Child("plugin"), n.Plugin, msg))
		}
		if plugins.Has(n.Plugin) {
			errs = append(errs, field.Duplicate(np.Child("plugin"), n.Plugin))
		}
		plugins.Insert(n.Plugin)
		if len(n.Interfaces) == 0 {
			errs = append(errs, field.Required(np.Child("interfaces"), "a plugin without one is not recorded"))
		}
		for j, iface := range n.Interfaces {
			ip := np.Child("interfaces").Index(j)
			switch {
			case iface.Name == "":
				errs = append(errs, field.Required(ip.Child("name"), ""))
			case interfaces.Has(iface.Name):
				errs = append(errs, field.Duplicate(ip.Child("name"), iface.Name))
			}
			interfaces.Insert(iface.Name)
			if iface.UpToEpoch <= offset {
				errs = append(errs, field.Invalid(ip.Child("upToEpoch"), iface.UpToEpoch, fmt.Sprintf("must be the epoch of the interface's assignment grant+%d", offset)))
			}
		}
	}
	return errs
}

// subjectChanges names the subjects of now that was does not have, and those
// it has otherwise. A subject was has and now has not was released.
func subjectChanges(now, was *DelegatedSubjects) (added, changed []string) {
	before := recorded(was)
	for name, entry := range recorded(now) {
		switch prev, ok := before[name]; {
		case !ok:
			added = append(added, name)
		case prev != entry:
			changed = append(changed, name)
		}
	}
	slices.Sort(added)
	slices.Sort(changed)
	return added, changed
}

// recorded maps each subject of s to what is recorded of it.
func recorded(s *DelegatedSubjects) map[string]string {
	out := map[string]string{}
	if s == nil {
		return out
	}
	for _, v := range s.Volumes {
		out["volume "+string(v.VolumeUID)] = fmt.Sprintf("%s up to %d", v.Pool, v.UpToEpoch)
	}
	for _, n := range s.Plugins {
		for _, iface := range n.Interfaces {
			out["interface "+iface.Name] = fmt.Sprintf("%s up to %d", n.Plugin, iface.UpToEpoch)
		}
	}
	return out
}

// grantDelegation is what validateGrantDelegation needs of either grant kind.
type grantDelegation struct {
	delegation  *EpochDelegation
	ref         *GrantAssignmentReference
	epoch       int64
	limit       int64
	mode        GrantMode
	cellRef     *CellObjectReference
	promoted    int64
	labels      map[string]string
	annotations map[string]string
	// held are the status fields a grant has once a host holds it, by name.
	held map[string]bool
}

// validateGrantDelegation checks the grant of an assignment (delegation is
// set), which no host ever holds, and that of an execution (ref is set). There is
// no other.
func validateGrantDelegation(g grantDelegation) field.ErrorList {
	spec, status, meta := field.NewPath("spec"), field.NewPath("status"), field.NewPath("metadata")
	const either = "a grant is an assignment's (spec.delegation) or an execution's (spec.assignmentRef)"
	switch {
	case g.delegation == nil && g.ref == nil:
		return field.ErrorList{field.Required(spec.Child("assignmentRef"), either)}
	case g.delegation != nil && g.ref != nil:
		return field.ErrorList{field.Forbidden(spec.Child("assignmentRef"), either+", never both")}
	}
	var errs field.ErrorList
	if g.delegation != nil {
		if g.mode != GrantModeActive {
			errs = append(errs, field.Invalid(spec.Child("mode"), g.mode, "an assignment's grant is Active: its executions migrate"))
		}
		if g.promoted != 0 {
			errs = append(errs, field.Forbidden(status.Child("promotedEpoch"), "an assignment's grant is never promoted"))
		}
		if from := g.delegation.From; from != nil {
			if from.AssignmentUID == "" {
				errs = append(errs, field.Required(spec.Child("delegation", "from", "assignmentUID"), ""))
			}
			if from.GrantUID == "" {
				errs = append(errs, field.Required(spec.Child("delegation", "from", "grantUID"), "the grant there that it takes over from"))
			}
		}
		errs = append(errs, validateDelegation(g.delegation, g.epoch, g.limit)...)
		f := forbidden{errs: errs, why: "no host holds an assignment's grant: its executions have grants of their own"}
		f.when(g.labels[LabelHost] != "", meta.Child("labels").Key(LabelHost))
		f.when(g.annotations[AnnotationHostUID] != "", meta.Child("annotations").Key(AnnotationHostUID))
		for _, name := range slices.Sorted(maps.Keys(g.held)) {
			f.when(g.held[name], status.Child(name))
		}
		return f.errs
	}
	if modes := []GrantMode{GrantModeActive, GrantModeMigrationTarget}; !slices.Contains(modes, g.mode) {
		errs = append(errs, field.NotSupported(spec.Child("mode"), g.mode, modes))
	}
	p := spec.Child("assignmentRef")
	errs = append(errs, validateAssignmentRef(&AssignmentReference{Name: g.ref.Name, UID: g.ref.UID}, p)...)
	if g.ref.GrantUID == "" {
		errs = append(errs, field.Required(p.Child("grantUID"), "the UID of the assignment's grant"))
	}
	if g.cellRef == nil {
		errs = append(errs, field.Required(spec.Child("cellRef"), "the assignment's cell"))
	}
	return errs
}

// validateGrantDelegationUpdate: what makes a grant an assignment's or an
// execution's never changes, but for central taking a delegation back
// (EpochDelegation.Withdrawn). An execution's grant that was made for a live
// migration's target becomes Active, once.
func validateGrantDelegationUpdate(d, oldD *EpochDelegation, ref, oldRef *GrantAssignmentReference, mode, oldMode GrantMode) field.ErrorList {
	spec := field.NewPath("spec")
	if d != nil && oldD != nil && d.Withdrawn != oldD.Withdrawn {
		was := *oldD
		was.Withdrawn = d.Withdrawn
		oldD = &was
	}
	errs := apimachineryvalidation.ValidateImmutableField(d, oldD, spec.Child("delegation"))
	if ref != nil && mode != oldMode && (oldMode != GrantModeMigrationTarget || mode != GrantModeActive) {
		errs = append(errs, field.Forbidden(spec.Child("mode"), fmt.Sprintf("only %s becomes %s", GrantModeMigrationTarget, GrantModeActive)))
	}
	return append(errs, apimachineryvalidation.ValidateImmutableField(ref, oldRef, spec.Child("assignmentRef"))...)
}

// cellFenceReasons are the reasons of a cell's own Fence of an execution: a host
// that is alive lets go of it itself (release), and is only fenced for what it does not
// know of its writes.
var cellFenceReasons = []FenceReason{FenceReasonHostLost, FenceReasonReleaseUnsure}

// validateFenceDelegation checks a Fence of a delegated Machine: central's
// (delegatedUpToEpoch is set) covers the whole range of the assignment it
// fences; a cell's fences one execution.
func validateFenceDelegation(f *Fence) field.ErrorList {
	spec := field.NewPath("spec")
	upTo, ref := f.Spec.DelegatedUpToEpoch, f.Spec.AssignmentRef
	if upTo == 0 && ref == nil {
		return nil
	}
	errs := validateAssignmentRef(ref, spec.Child("assignmentRef"))
	inst := fmt.Sprintf("%s.e%d", f.Spec.MachineRef.Name, f.Spec.Epoch) // the instance that f fences
	switch {
	case upTo != 0:
		if ref != nil && ref.Name != inst {
			errs = append(errs, field.Invalid(spec.Child("assignmentRef", "name"), ref.Name, "must be the assignment of the fenced epoch, "+inst))
		}
		p := spec.Child("delegatedUpToEpoch")
		if want, err := DelegatedRangeEnd(f.Spec.Epoch, MaxDelegatedMachineEpoch); err != nil {
			errs = append(errs, field.Invalid(p, upTo, err.Error()))
		} else if upTo != want {
			errs = append(errs, field.Invalid(p, upTo, fmt.Sprintf("must be spec.epoch+%d, %d", DelegatedEpochs, want)))
		}
		if !slices.Contains(revokeReasons, f.Spec.Reason) {
			errs = append(errs, field.NotSupported(spec.Child("reason"), f.Spec.Reason, revokeReasons))
		}
		for i, v := range f.Spec.Volumes {
			if v.UpToEpoch <= DelegatedEpochs {
				errs = append(errs, field.Invalid(spec.Child("volumes").Index(i).Child("upToEpoch"), v.UpToEpoch,
					fmt.Sprintf("must be the end of the volume's range, its grant's epoch+%d", DelegatedEpochs)))
			}
		}
	default:
		if ref.Name == inst {
			errs = append(errs, field.Invalid(spec.Child("assignmentRef", "name"), ref.Name, "a cell fences an execution: only central fences the assignment, with spec.delegatedUpToEpoch"))
		}
		if !slices.Contains(cellFenceReasons, f.Spec.Reason) {
			errs = append(errs, field.NotSupported(spec.Child("reason"), f.Spec.Reason, cellFenceReasons))
		}
		if f.Spec.BurnedUpToEpoch != 0 {
			errs = append(errs, field.Forbidden(spec.Child("burnedUpToEpoch"), "a cell's Fence covers one execution"))
		}
	}
	return errs
}

// BackendAttachmentID is the identity a grant has at its provider's backend
// and on its host, the attachment_id of every ERI call: of an execution's
// grant, the UID of the assignment's central grant and the grant's own epoch,
// joined by a dot (core.Delegation); of any other, the UID of the central
// grant, which is its own unless it is a cell copy.
func BackendAttachmentID(labels map[string]string, uid types.UID, ref *GrantAssignmentReference, epoch int64) string {
	if ref != nil {
		return fmt.Sprintf("%s.%d", ref.GrantUID, epoch)
	}
	if central := labels[LabelCentralUID]; central != "" {
		return central
	}
	return string(uid)
}
