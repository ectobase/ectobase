// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"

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

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update).
func (o *Machine) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateMachine(o)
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
