// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"slices"

	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Validate implements apiserver-kit's Validater (create).
func (o *MachineInstance) Validate(_ context.Context) field.ErrorList {
	return validateMachineInstance(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status update).
func (o *MachineInstance) ValidateUpdate(_ context.Context, _ kruntime.Object) field.ErrorList {
	return validateMachineInstance(o)
}

func validateMachineInstance(inst *MachineInstance) field.ErrorList {
	var errs field.ErrorList
	spec, status := field.NewPath("spec"), field.NewPath("status")

	switch inst.Spec.Power {
	case "", PowerOn, PowerOff:
	default:
		errs = append(errs, field.NotSupported(spec.Child("power"), inst.Spec.Power, []Power{PowerOn, PowerOff}))
	}
	if ref := inst.Spec.HostRef; ref != nil {
		errs = append(errs, validateHostName(ref.Name, spec.Child("hostRef", "name"))...)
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
	switch inst.Status.State {
	case "", InstanceStatePending, InstanceStateRunning, InstanceStateStopped, InstanceStateTerminated:
	default:
		errs = append(errs, field.NotSupported(status.Child("state"), inst.Status.State,
			[]InstanceState{InstanceStatePending, InstanceStateRunning, InstanceStateStopped, InstanceStateTerminated}))
	}
	if ref := inst.Spec.TargetHostRef; ref != nil {
		errs = append(errs, validateHostName(ref.Name, spec.Child("targetHostRef", "name"))...)
	}
	if mig := inst.Spec.Migration; mig != nil && mig.Withdrawn && mig.TargetEndpoint == "" {
		errs = append(errs, field.Invalid(spec.Child("migration", "withdrawn"), mig.Withdrawn, "only a target endpoint is withdrawn"))
	}
	// The migration groups are a Host label's value (the source's, copied).
	if g := inst.Spec.MigrationGroup; g != "" {
		errs = append(errs, validateLabelValue(g, spec.Child("migrationGroup"))...)
	}
	if g := inst.Status.HostMigrationGroup; g != "" {
		errs = append(errs, validateLabelValue(g, status.Child("hostMigrationGroup"))...)
	}
	errs = append(errs, validateHostAddresses(inst.Status.HostAddresses, status.Child("hostAddresses"))...)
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
		phases := []InstanceMigrationPhase{InstanceMigrationRunning, InstanceMigrationSucceeded, InstanceMigrationFailed, InstanceMigrationCancelled}
		if mig.Phase != "" && !slices.Contains(phases, mig.Phase) {
			errs = append(errs, field.NotSupported(status.Child("migration", "phase"), mig.Phase, phases))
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
