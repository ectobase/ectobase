// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"regexp"
	"strconv"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// The annotations that ask the lifecycle controller to act on a Machine. The
// v1alpha1 package re-exports them; their meaning is documented there.
const (
	AnnotationMigrate     = "compute.ectobase.dev/migrate"
	AnnotationMigrateCell = "compute.ectobase.dev/migrate-cell"
	AnnotationMigrateHost = "compute.ectobase.dev/migrate-host"
	AnnotationMigrateMode = "compute.ectobase.dev/migrate-mode"
	AnnotationRecover     = "compute.ectobase.dev/recover"
	AnnotationReschedule  = "compute.ectobase.dev/reschedule"
)

// maxRescheduleValue is the length of a reschedule annotation's value, which the
// Machine's status repeats.
const maxRescheduleValue = 253

// epochValue is an epoch as the migrate and recover annotations name it: a
// positive decimal integer without a sign or leading zeros, so that one
// epoch has exactly one spelling. reschedule names none: its value is any
// text.
var epochValue = regexp.MustCompile(`^[1-9][0-9]*$`)

// ValidateMachineAnnotations checks the annotations a Machine asks the lifecycle
// controller with: migrate and recover name an epoch (a positive integer without
// leading zeros), migrate-mode is Live, Offline or Auto, reschedule is not empty
// and not too long, and the migrate-host and migrate-cell hints are DNS-1123
// labels, as Host and ComputeCell names are. A hint becomes a MachineInstance's
// spec.targetHostRef; one that is no name would fail every apply of the target.
// Other annotations are not looked at.
func ValidateMachineAnnotations(annotations map[string]string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, key := range []string{AnnotationMigrate, AnnotationRecover} {
		if v, ok := annotations[key]; ok {
			errs = append(errs, validateEpochValue(v, p.Key(key))...)
		}
	}
	if v, ok := annotations[AnnotationReschedule]; ok {
		switch {
		case v == "":
			errs = append(errs, field.Required(p.Key(AnnotationReschedule), "any text: one that was not used before asks again"))
		case len(v) > maxRescheduleValue:
			errs = append(errs, field.TooLong(p.Key(AnnotationReschedule), "", maxRescheduleValue))
		}
	}
	if v, ok := annotations[AnnotationMigrateMode]; ok {
		modes := []string{string(MigrationModeLive), string(MigrationModeOffline), string(MigrationModeAuto)}
		switch MigrationMode(v) {
		case MigrationModeLive, MigrationModeOffline, MigrationModeAuto:
		default:
			errs = append(errs, field.NotSupported(p.Key(AnnotationMigrateMode), v, modes))
		}
	}
	for _, key := range []string{AnnotationMigrateHost, AnnotationMigrateCell} {
		if v, ok := annotations[key]; ok {
			errs = append(errs, validateLabelName(v, p.Key(key))...)
		}
	}
	return errs
}

func validateEpochValue(v string, p *field.Path) field.ErrorList {
	if !epochValue.MatchString(v) {
		return field.ErrorList{field.Invalid(p, v, "must be an epoch: a positive integer without a sign or leading zeros")}
	}
	if _, err := strconv.ParseInt(v, 10, 64); err != nil {
		return field.ErrorList{field.Invalid(p, v, "must be an epoch: a positive 64-bit integer")}
	}
	return nil
}

// validateLabelName checks a Host or ComputeCell name: a DNS-1123 label.
func validateLabelName(name string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	return errs
}
