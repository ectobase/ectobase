// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/api/internal/delegation"
	"github.com/ectobase/ectobase/api/internal/guest"
)

// MaxMachineInterfaces is the most interfaces a Machine has: its instance
// copies carry them, and each holds a NIC slot in its host's allocation
// record (the runtime API's MaxInstanceInterfaces, the same number).
const MaxMachineInterfaces = 16

// MaxMachineDevices is the most volumes and interfaces a Machine has together. Each takes a
// slot of the VM's one PCI bus. Cloud Hypervisor has 32, and takes three for itself; one is
// left over.
const MaxMachineDevices = 28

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
		// Once written, an observation can go stale. It must not hold up
		// a change of spec or execution.
		if p := o.Status.GuestActivationPending; p != nil && !apiequality.Semantic.DeepEqual(p, prev.Status.GuestActivationPending) {
			errs = append(errs, o.validateGuestActivation(p)...)
		}
		errs = append(errs, validateBootVolumeUpdate(o, prev)...)
		errs = append(errs, validateEpochUpdate(o, prev)...)
		errs = append(errs, validateDelegatedUpdate(o, prev)...)
		errs = append(errs, validateLastAttemptUpdate(o, prev)...)
		errs = append(errs, validateAttemptStart(o, prev)...)
		errs = append(errs, validateAttemptIDUpdate(o, prev)...)
		errs = append(errs, validateInterfaceUpdate(o, prev)...)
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

func (o *Machine) validateGuestActivation(p *MachineGuestActivation) field.ErrorList {
	e := guest.Execution{Generation: o.Generation, Volumes: sets.New[string](), Interfaces: sets.New[string]()}
	for _, v := range o.Spec.Volumes {
		e.Volumes.Insert(v.Name)
	}
	for _, i := range o.Spec.Interfaces {
		e.Interfaces.Insert(i.Name)
	}
	if o.Status.ExecutionEpoch > o.Status.Epoch && o.Status.ExecutionEpoch <= o.Status.DelegatedUpToEpoch {
		e.Epoch = o.Status.ExecutionEpoch
	}
	return guest.Report[string](*p).Validate(e, func(name string) string { return name })
}

// validateDelegated checks the epochs the Machine's status names of a
// delegation: the range is the current epoch's, or one of an earlier epoch.
func validateDelegated(m *Machine) field.ErrorList {
	status := field.NewPath("status")
	st, p := m.Status, status.Child("delegatedUpToEpoch")
	var errs field.ErrorList
	switch end, err := delegation.RangeEnd(st.Epoch, delegation.MaxMachineEpoch); {
	case st.DelegatedUpToEpoch < 0:
		errs = append(errs, field.Invalid(p, st.DelegatedUpToEpoch, "must not be negative"))
	case st.DelegatedUpToEpoch == 0 || st.DelegatedUpToEpoch < st.Epoch:
	case err != nil:
		errs = append(errs, field.Invalid(p, st.DelegatedUpToEpoch, err.Error()))
	case st.DelegatedUpToEpoch != end:
		errs = append(errs, field.Invalid(p, st.DelegatedUpToEpoch, fmt.Sprintf("must be status.epoch+%d, %d, or below status.epoch", delegation.Epochs, end)))
	}
	if e := st.InterfacesUpToEpoch; e != 0 && (e <= delegation.Epochs || e > delegation.MaxMachineEpoch) {
		errs = append(errs, field.Invalid(status.Child("interfacesUpToEpoch"), e, fmt.Sprintf("must be the end of a range, an epoch+%d of at most %d", delegation.Epochs, delegation.MaxMachineEpoch)))
	}
	if e := st.ExecutionEpoch; e < 0 || e > max(0, st.DelegatedUpToEpoch) {
		errs = append(errs, field.Invalid(status.Child("executionEpoch"), e, "must be an epoch of a delegated range (status.delegatedUpToEpoch)"))
	}
	return errs
}

// validateDelegatedUpdate keeps every epoch a cell may have used from being
// handed out again: the end of the last range never goes down, a new epoch is
// above it, and a range is taken only with a new epoch, in one write. The same goes for the
// ranges that single interfaces got. Such a range is above all epochs that the Machine used,
// and it is taken while the Machine does not migrate: it would be above the epochs that the
// migration goes to.
func validateDelegatedUpdate(m, old *Machine) field.ErrorList {
	status := field.NewPath("status")
	p := status.Child("delegatedUpToEpoch")
	was, now := old.Status.DelegatedUpToEpoch, m.Status.DelegatedUpToEpoch
	switch {
	case now < was:
		return field.ErrorList{field.Invalid(p, now, fmt.Sprintf("may not decrease below %d", was))}
	case m.Status.Epoch != old.Status.Epoch && m.Status.Epoch <= was:
		return field.ErrorList{field.Invalid(status.Child("epoch"), m.Status.Epoch, fmt.Sprintf("must be above %d, the last epoch delegated to a cell", was))}
	case m.Status.Epoch == old.Status.Epoch && now != was:
		return field.ErrorList{field.Forbidden(p, "is set only with a new status.epoch")}
	}
	return validateInterfaceEpochs(m, old)
}

func validateInterfaceEpochs(m, old *Machine) field.ErrorList {
	status := field.NewPath("status")
	p := status.Child("interfacesUpToEpoch")
	was, now := old.Status.InterfacesUpToEpoch, m.Status.InterfacesUpToEpoch
	used := max(old.Status.Epoch, old.Status.DelegatedUpToEpoch, was)
	if st := old.Status.Migration; st != nil {
		used = max(used, st.LastAttemptEpoch)
	}
	switch {
	case now < was:
		return field.ErrorList{field.Invalid(p, now, fmt.Sprintf("may not decrease below %d", was))}
	case m.Status.Epoch != old.Status.Epoch && m.Status.Epoch <= was:
		return field.ErrorList{field.Invalid(status.Child("epoch"), m.Status.Epoch, fmt.Sprintf("must be above %d, the last epoch of an interface", was))}
	case now == was:
	case now-delegation.Epochs <= used:
		return field.ErrorList{field.Invalid(p, now, fmt.Sprintf("must be the end of a range that begins above %d, the last epoch used", used))}
	case m.Status.Epoch != old.Status.Epoch || migrationInProgress(m.Status.Migration):
		return field.ErrorList{field.Forbidden(p, "an interface gets no range while its Machine migrates or takes a new epoch")}
	}
	return nil
}

// validateBootVolumeUpdate keeps a Machine's boot volume, the first entry of
// spec.volumes, as it was: its name and source may not change, and it may not
// be removed, replaced or moved. A boot volume cannot be hot-unplugged from a
// running machine. Volumes after the first may be added and removed; a
// removed one is hot-unplugged. That there is one, validateMachine checks.
func validateBootVolumeUpdate(m, old *Machine) field.ErrorList {
	if len(old.Spec.Volumes) == 0 || len(m.Spec.Volumes) == 0 {
		return nil
	}
	p := field.NewPath("spec", "volumes")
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
	if sel := m.Spec.CellSelector; sel != nil {
		errs = append(errs, metav1validation.ValidateLabelSelector(sel, metav1validation.LabelSelectorValidationOptions{}, spec.Child("cellSelector"))...)
	}

	if n := len(m.Spec.Interfaces); n > MaxMachineInterfaces {
		errs = append(errs, field.TooMany(spec.Child("interfaces"), n, MaxMachineInterfaces))
	}
	if n := len(m.Spec.Volumes) + len(m.Spec.Interfaces); n > MaxMachineDevices {
		errs = append(errs, field.Invalid(spec.Child("volumes"), n, fmt.Sprintf("a Machine has at most %d volumes and interfaces together", MaxMachineDevices)))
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

	if s := m.Spec.EvictionStrategy; s != "" && s != EvictionStrategyExternal {
		errs = append(errs, field.NotSupported(spec.Child("evictionStrategy"), s, []EvictionStrategy{EvictionStrategyExternal}))
	}

	// The volumes keep two runs of a Machine apart: their backends let one of them write.
	if len(m.Spec.Volumes) == 0 {
		errs = append(errs, field.Required(spec.Child("volumes"), "a Machine boots from its first volume"))
	}
	// A Volume may be named once: each volumeRef gets its own attachment, and
	// two of one Volume would be two writers within one Machine.
	seen, refs := sets.New[string](), sets.New[string]()
	for i, vol := range m.Spec.Volumes {
		p := spec.Child("volumes").Index(i)
		errs = append(errs, validateChildName(vol.Name, seen, p.Child("name"))...)

		switch {
		case vol.VolumeRef.Name == "":
			errs = append(errs, field.Required(p.Child("volumeRef", "name"), ""))
		case refs.Has(vol.VolumeRef.Name):
			errs = append(errs, field.Duplicate(p.Child("volumeRef", "name"), vol.VolumeRef.Name))
		}
		refs.Insert(vol.VolumeRef.Name)
		if vol.VolumeUID != "" && !uidForm.MatchString(string(vol.VolumeUID)) {
			errs = append(errs, field.Invalid(p.Child("volumeUID"), vol.VolumeUID, "must be the metadata.uid of a Volume: a UUID in lower case"))
		}
	}

	errs = append(errs, ValidateMachineAnnotations(m.Annotations, field.NewPath("metadata", "annotations"))...)
	errs = append(errs, validateMigrationStatus(m)...)
	errs = append(errs, validateDelegated(m)...)
	return errs
}

// uidForm is how the API server writes a UID.
var uidForm = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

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

// validateMigrationStatus checks status.migration: the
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
	// The hint names a ComputeCell: a DNS-1123 label.
	if st.Phase == "" {
		if st.TargetEpoch != 0 {
			errs = append(errs, field.Invalid(p.Child("targetEpoch"), st.TargetEpoch, "must be 0 while no migration is in progress"))
		}
		if st.HandedOff != "" {
			errs = append(errs, field.Invalid(p.Child("handedOff"), st.HandedOff, "must be empty while no migration is in progress"))
		}
		if st.AttemptID != "" {
			errs = append(errs, field.Invalid(p.Child("attemptID"), st.AttemptID, "must be empty while no migration is in progress"))
		}
		if st.OfflineReason != "" {
			errs = append(errs, field.Invalid(p.Child("offlineReason"), st.OfflineReason, "must be empty while no migration is in progress"))
		}
		return errs
	}
	if st.HandedOff != "" && st.Mode != MigrationModeLive {
		errs = append(errs, field.Invalid(p.Child("handedOff"), st.HandedOff, "only a live attempt hands an endpoint off"))
	}
	if st.AttemptID != "" {
		if st.Mode != MigrationModeLive {
			errs = append(errs, field.Invalid(p.Child("attemptID"), st.AttemptID, "only a live attempt has an attempt id"))
		}
		errs = append(errs, ValidateAttemptID(st.AttemptID, p.Child("attemptID"))...)
	}
	if st.HandedOff != "" && st.AttemptID == "" {
		errs = append(errs, field.Required(p.Child("attemptID"), "a hand-off records the attempt id with the endpoint"))
	}
	if st.OfflineReason != "" && st.Mode != MigrationModeOffline {
		errs = append(errs, field.Invalid(p.Child("offlineReason"), st.OfflineReason, "only an offline attempt has an offline reason"))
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
	case m.Status.DelegatedUpToEpoch > m.Status.Epoch && st.Phase == MigrationPhaseSwitchingOver:
		// The next range starts above the epoch that holds its place.
	default:
		errs = append(errs, field.Invalid(p.Child("targetEpoch"), st.TargetEpoch,
			fmt.Sprintf("must be above status.epoch %d, or equal to it once switching over, or below it once a delegated Machine is", m.Status.Epoch)))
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

// validateInterfaceUpdate keeps each interface's class: an
// interface of the same name keeps its className. Changing an interface's
// network means removing it and adding a new one.
func validateInterfaceUpdate(m, old *Machine) field.ErrorList {
	var errs field.ErrorList
	for i, iface := range m.Spec.Interfaces {
		for _, prev := range old.Spec.Interfaces {
			if prev.Name == iface.Name {
				errs = append(errs, apimachineryvalidation.ValidateImmutableField(iface.Attachment.ClassName, prev.Attachment.ClassName,
					field.NewPath("spec", "interfaces").Index(i).Child("attachment", "className"))...)
			}
		}
	}
	return errs
}

// ValidateNetworkClasses checks that every interface m adds names an
// existing NetworkAttachmentClass: on create (old nil) every
// interface, on update only those whose name old does not have, so a
// Machine whose class was deleted later keeps running. exists looks a
// class up; its error is an internal error. The apiserver's
// NetworkAttachmentClassExists admission plugin calls it.
func ValidateNetworkClasses(ctx context.Context, m, old *Machine, exists func(ctx context.Context, name string) (bool, error)) field.ErrorList {
	var errs field.ErrorList
	for i, iface := range m.Spec.Interfaces {
		if old != nil && slices.ContainsFunc(old.Spec.Interfaces, func(o MachineInterface) bool { return o.Name == iface.Name }) {
			continue
		}
		if iface.Attachment.ClassName == "" {
			continue // validateMachine reports it
		}
		p := field.NewPath("spec", "interfaces").Index(i).Child("attachment", "className")
		ok, err := exists(ctx, iface.Attachment.ClassName)
		switch {
		case err != nil:
			errs = append(errs, field.InternalError(p, fmt.Errorf("looking up NetworkAttachmentClass %q: %w", iface.Attachment.ClassName, err)))
		case !ok:
			errs = append(errs, field.NotFound(p, iface.Attachment.ClassName))
		}
	}
	return errs
}

// ValidateAttemptID checks a migration attempt id: 1 to 64 letters, digits
// and dashes, as the ERI takes it (a UUID is one).
func ValidateAttemptID(id string, p *field.Path) field.ErrorList {
	if id == "" || len(id) > 64 || strings.Trim(id, "-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" {
		return field.ErrorList{field.Invalid(p, id, "must be 1 to 64 letters, digits and dashes")}
	}
	return nil
}

// validateAttemptIDUpdate keeps an attempt's id: set once per attempt, it
// never changes while the attempt (its target epoch) is in progress.
func validateAttemptIDUpdate(m, old *Machine) field.ErrorList {
	was, now := old.Status.Migration, m.Status.Migration
	if !migrationInProgress(was) || !migrationInProgress(now) || was.TargetEpoch != now.TargetEpoch || was.AttemptID == "" {
		return nil
	}
	if now.AttemptID != was.AttemptID {
		return field.ErrorList{field.Invalid(field.NewPath("status", "migration", "attemptID"), now.AttemptID,
			fmt.Sprintf("is set once per attempt: the attempt in progress is %s", was.AttemptID))}
	}
	return nil
}
