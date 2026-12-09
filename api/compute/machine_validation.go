// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"fmt"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateName implements apiserver-kit's NameValidator. A Machine's name is
// stored as a label value on its runtime objects, so it must be a DNS-1123
// label (at most 63 characters).
func (o *Machine) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *Machine) Validate(_ context.Context) field.ErrorList {
	return validateMachine(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update).
func (o *Machine) ValidateUpdate(_ context.Context, old runtime.Object) field.ErrorList {
	errs := validateMachine(o)
	if prev, ok := old.(*Machine); ok {
		errs = append(errs, validateBootVolumeUpdate(o, prev)...)
		errs = append(errs, validateEpochUpdate(o, prev)...)
		errs = append(errs, validateLastAttemptUpdate(o, prev)...)
		errs = append(errs, validateAttemptStart(o, prev)...)
	}
	return errs
}

// validateEpochUpdate keeps status.epoch from going down. An epoch the
// Machine left was fenced; going back to it would hand the fenced epoch out
// again. Since status applies remove what their manager leaves out, this
// also rejects an apply that would drop the epoch.
func validateEpochUpdate(m, old *Machine) field.ErrorList {
	if m.Status.Epoch < old.Status.Epoch {
		return field.ErrorList{field.Invalid(field.NewPath("status", "epoch"), m.Status.Epoch,
			fmt.Sprintf("may not decrease below %d", old.Status.Epoch))}
	}
	return nil
}

// validateBootVolumeUpdate keeps a Machine's boot volume, the first entry of
// spec.volumes, as it was: its name and source may not change, and it may not
// be removed, replaced or moved. A boot volume cannot be hot-unplugged from a
// running machine. Volumes after the first may be added and removed; a
// removed one is hot-unplugged. A Machine that had no volume may get one.
func validateBootVolumeUpdate(m, old *Machine) field.ErrorList {
	if len(old.Spec.Volumes) == 0 {
		return nil
	}
	p := field.NewPath("spec", "volumes")
	if len(m.Spec.Volumes) == 0 {
		return field.ErrorList{field.Forbidden(p, "the boot volume (the first entry) may not be removed")}
	}
	if !apiequality.Semantic.DeepEqual(m.Spec.Volumes[0], old.Spec.Volumes[0]) {
		return field.ErrorList{field.Forbidden(p.Index(0), fmt.Sprintf(
			"the boot volume (the first entry, %s) may not be removed, replaced or moved, and its source may not change", old.Spec.Volumes[0].Name))}
	}
	return nil
}

func validateMachine(m *Machine) field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")

	if m.Spec.MachineClassRef.Name == "" {
		errs = append(errs, field.Required(spec.Child("machineClassRef", "name"), ""))
	}
	if sel := m.Spec.MachinePoolSelector; sel != nil {
		errs = append(errs, metav1validation.ValidateLabelSelector(sel, metav1validation.LabelSelectorValidationOptions{}, spec.Child("machinePoolSelector"))...)
	}

	seen := sets.New[string]()
	for i, iface := range m.Spec.Interfaces {
		p := spec.Child("interfaces").Index(i)
		errs = append(errs, validateChildName(iface.Name, seen, p.Child("name"))...)

		classPath := p.Child("attachment", "className")
		if iface.Attachment.ClassName == "" {
			errs = append(errs, field.Required(classPath, ""))
			continue
		}
		for _, msg := range validation.IsDNS1123Label(iface.Attachment.ClassName) {
			errs = append(errs, field.Invalid(classPath, iface.Attachment.ClassName, msg))
		}
	}

	// A Volume may be named once: each volumeRef gets its own attachment, and
	// two of one Volume would be two writers within one Machine.
	seen, refs := sets.New[string](), sets.New[string]()
	for i, vol := range m.Spec.Volumes {
		p := spec.Child("volumes").Index(i)
		errs = append(errs, validateChildName(vol.Name, seen, p.Child("name"))...)

		switch {
		case vol.VolumeRef == nil && vol.EmptyDisk == nil:
			errs = append(errs, field.Required(p, "exactly one of volumeRef or emptyDisk must be set"))
		case vol.VolumeRef != nil && vol.EmptyDisk != nil:
			errs = append(errs, field.Forbidden(p, "volumeRef and emptyDisk are mutually exclusive"))
		case vol.VolumeRef != nil && vol.VolumeRef.Name == "":
			errs = append(errs, field.Required(p.Child("volumeRef", "name"), ""))
		case vol.VolumeRef != nil && refs.Has(vol.VolumeRef.Name):
			errs = append(errs, field.Duplicate(p.Child("volumeRef", "name"), vol.VolumeRef.Name))
		case vol.VolumeRef != nil:
			refs.Insert(vol.VolumeRef.Name)
		}
	}

	errs = append(errs, ValidateMachineAnnotations(m.Annotations, field.NewPath("metadata", "annotations"))...)
	errs = append(errs, validateMigrationStatus(m)...)
	return errs
}

// validateChildName checks an interface or volume name: a DNS-1123 label,
// unique within its list.
func validateChildName(name string, seen sets.Set[string], p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	if seen.Has(name) {
		errs = append(errs, field.Duplicate(p, name))
	}
	seen.Insert(name)
	return errs
}

// validateMigrationStatus checks status.migration (migration spec §2): the
// phase, mode and trigger of an attempt in progress, and its target epoch,
// which stays above status.epoch until the switchover advances the epoch to
// it. An ended attempt keeps its counters, never a target.
func validateMigrationStatus(m *Machine) field.ErrorList {
	st := m.Status.Migration
	if st == nil {
		return nil
	}
	var errs field.ErrorList
	p := field.NewPath("status", "migration")
	phases := []MigrationPhase{MigrationPhasePreparing, MigrationPhaseMigrating, MigrationPhaseSwitchingOver, MigrationPhaseRollingBack, MigrationPhaseStopping}
	if st.Phase != "" && !slices.Contains(phases, st.Phase) {
		errs = append(errs, field.NotSupported(p.Child("phase"), st.Phase, phases))
	}
	modes := []MigrationMode{MigrationModeLive, MigrationModeOffline}
	if st.Mode != "" && !slices.Contains(modes, st.Mode) {
		errs = append(errs, field.NotSupported(p.Child("mode"), st.Mode, modes))
	}
	triggers := []MigrationTrigger{MigrationTriggerManual, MigrationTriggerDrain}
	if st.Trigger != "" && !slices.Contains(triggers, st.Trigger) {
		errs = append(errs, field.NotSupported(p.Child("trigger"), st.Trigger, triggers))
	}
	if st.LiveAttempts < 0 {
		errs = append(errs, field.Invalid(p.Child("liveAttempts"), st.LiveAttempts, "must not be negative"))
	}
	// The hints name a Host and a MachinePool: DNS-1123 labels.
	if st.TargetHost != "" {
		errs = append(errs, validateLabelName(st.TargetHost, p.Child("targetHost"))...)
	}
	if st.TargetPool != "" {
		errs = append(errs, validateLabelName(st.TargetPool, p.Child("targetPool"))...)
	}
	if st.Phase == "" {
		if st.TargetEpoch != 0 {
			errs = append(errs, field.Invalid(p.Child("targetEpoch"), st.TargetEpoch, "must be 0 while no migration is in progress"))
		}
		if st.HandedOff != "" {
			errs = append(errs, field.Invalid(p.Child("handedOff"), st.HandedOff, "must be empty while no migration is in progress"))
		}
		if st.RollbackTime != nil {
			errs = append(errs, field.Invalid(p.Child("rollbackTime"), st.RollbackTime, "must be unset while no migration is in progress"))
		}
		if st.TargetLost {
			errs = append(errs, field.Invalid(p.Child("targetLost"), st.TargetLost, "must be unset while no migration is in progress"))
		}
		return errs
	}
	if st.HandedOff != "" && st.Mode != MigrationModeLive {
		errs = append(errs, field.Invalid(p.Child("handedOff"), st.HandedOff, "only a live attempt hands an endpoint off"))
	}
	if st.Mode == "" {
		errs = append(errs, field.Required(p.Child("mode"), "a migration in progress has a mode"))
	}
	if st.Trigger == "" {
		errs = append(errs, field.Required(p.Child("trigger"), "a migration in progress has a trigger"))
	}
	switch {
	case st.TargetEpoch > m.Status.Epoch:
	case st.TargetEpoch == m.Status.Epoch && st.Phase == MigrationPhaseSwitchingOver:
	default:
		errs = append(errs, field.Invalid(p.Child("targetEpoch"), st.TargetEpoch,
			fmt.Sprintf("must be above status.epoch %d, or equal to it once switching over", m.Status.Epoch)))
	}
	if st.LastAttemptEpoch < st.TargetEpoch {
		errs = append(errs, field.Invalid(p.Child("lastAttemptEpoch"), st.LastAttemptEpoch, fmt.Sprintf("must be at least targetEpoch %d", st.TargetEpoch)))
	}
	return errs
}

// validateLastAttemptUpdate keeps status.migration.lastAttemptEpoch from
// going down: an epoch an attempt took is never handed out again, by a later
// attempt or by recovery.
func validateLastAttemptUpdate(m, old *Machine) field.ErrorList {
	if old.Status.Migration == nil {
		return nil
	}
	var last int64
	if m.Status.Migration != nil {
		last = m.Status.Migration.LastAttemptEpoch
	}
	if last < old.Status.Migration.LastAttemptEpoch {
		return field.ErrorList{field.Invalid(field.NewPath("status", "migration", "lastAttemptEpoch"), last,
			fmt.Sprintf("may not decrease below %d", old.Status.Migration.LastAttemptEpoch))}
	}
	return nil
}

// validateAttemptStart keeps an attempt from starting at a burned epoch: an
// attempt that starts (old had none in progress, m has one) targets an epoch
// above every epoch an earlier attempt took, old's lastAttemptEpoch. Since
// lastAttemptEpoch may not go down, an update that keeps it while targeting
// below it would otherwise hand a burned epoch out again.
func validateAttemptStart(m, old *Machine) field.ErrorList {
	if migrationInProgress(old.Status.Migration) || !migrationInProgress(m.Status.Migration) {
		return nil
	}
	var last int64
	if old.Status.Migration != nil {
		last = old.Status.Migration.LastAttemptEpoch
	}
	if target := m.Status.Migration.TargetEpoch; target <= last {
		return field.ErrorList{field.Invalid(field.NewPath("status", "migration", "targetEpoch"), target,
			fmt.Sprintf("an attempt that starts must target an epoch above lastAttemptEpoch %d: earlier attempts burned it", last))}
	}
	return nil
}

// migrationInProgress reports whether st is an attempt in progress: its
// phase is set.
func migrationInProgress(st *MachineMigrationStatus) bool {
	return st != nil && st.Phase != ""
}
