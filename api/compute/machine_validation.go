// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// derivedNameOverhead is the room reserved for "-e<epoch>-" in the names of
// runtime objects derived from a Machine: "-e", up to 19 int64 digits, "-".
const derivedNameOverhead = len("-e") + 19 + len("-")

// Validate implements apiserver-kit's Validater (create).
func (o *Machine) Validate(_ context.Context) field.ErrorList {
	return validateMachine(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update).
func (o *Machine) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateMachine(o)
}

func validateMachine(m *Machine) field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")

	seen := sets.New[string]()
	for i, iface := range m.Spec.Interfaces {
		p := spec.Child("interfaces").Index(i)
		errs = append(errs, validateChildName(m.Name, iface.Name, seen, p.Child("name"))...)

		classPath := p.Child("attachment", "className")
		if iface.Attachment.ClassName == "" {
			errs = append(errs, field.Required(classPath, ""))
			continue
		}
		for _, msg := range validation.IsDNS1123Label(iface.Attachment.ClassName) {
			errs = append(errs, field.Invalid(classPath, iface.Attachment.ClassName, msg))
		}
	}

	seen = sets.New[string]()
	for i, vol := range m.Spec.Volumes {
		p := spec.Child("volumes").Index(i)
		errs = append(errs, validateChildName(m.Name, vol.Name, seen, p.Child("name"))...)

		switch {
		case vol.VolumeRef == nil && vol.EmptyDisk == nil:
			errs = append(errs, field.Required(p, "exactly one of volumeRef or emptyDisk must be set"))
		case vol.VolumeRef != nil && vol.EmptyDisk != nil:
			errs = append(errs, field.Forbidden(p, "volumeRef and emptyDisk are mutually exclusive"))
		case vol.VolumeRef != nil && vol.VolumeRef.Name == "":
			errs = append(errs, field.Required(p.Child("volumeRef", "name"), ""))
		}
	}

	return errs
}

// validateChildName checks an interface or volume name: a DNS-1123 label,
// unique within its list, that still fits into the derived
// "<machine>-e<epoch>-<name>" object name.
func validateChildName(machineName, name string, seen sets.Set[string], p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	if seen.Has(name) {
		errs = append(errs, field.Duplicate(p, name))
	}
	seen.Insert(name)
	if limit := validation.DNS1123SubdomainMaxLength - len(machineName) - derivedNameOverhead; len(name) > limit {
		errs = append(errs, field.TooLong(p, name, limit))
	}
	return errs
}
