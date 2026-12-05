// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Validate implements apiserver-kit's Validater (create).
func (o *MachineClass) Validate(_ context.Context) field.ErrorList {
	return validateMachineClass(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update).
func (o *MachineClass) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateMachineClass(o)
}

func validateMachineClass(c *MachineClass) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("spec", "resources")
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		q, ok := c.Spec.Resources[name]
		switch {
		case !ok:
			errs = append(errs, field.Required(p.Key(string(name)), ""))
		case q.Sign() <= 0:
			errs = append(errs, field.Invalid(p.Key(string(name)), q.String(), "must be greater than zero"))
		}
	}
	return errs
}

// Validate implements apiserver-kit's Validater (create).
func (o *MachinePool) Validate(_ context.Context) field.ErrorList {
	return validateMachinePool(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status update).
func (o *MachinePool) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateMachinePool(o)
}

func validateMachinePool(p *MachinePool) field.ErrorList {
	var errs field.ErrorList
	seen := sets.New[string]()
	for i, c := range p.Status.Classes {
		path := field.NewPath("status", "classes").Index(i)
		switch {
		case c.Name == "":
			errs = append(errs, field.Required(path.Child("name"), ""))
		case seen.Has(c.Name):
			errs = append(errs, field.Duplicate(path.Child("name"), c.Name))
		}
		seen.Insert(c.Name)
		if c.Allocatable < 0 {
			errs = append(errs, field.Invalid(path.Child("allocatable"), c.Allocatable, "must not be negative"))
		}
		if c.Allocated < 0 {
			errs = append(errs, field.Invalid(path.Child("allocated"), c.Allocated, "must not be negative"))
		}
	}
	return errs
}
