// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"slices"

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
	if r := c.Spec.Recovery; r != nil {
		errs = append(errs, validateRecoveryPolicy(r.Policy, field.NewPath("spec", "recovery", "policy"))...)
	}
	if mig := c.Spec.Migration; mig != nil {
		modes, seen := []MigrationMode{MigrationModeLive, MigrationModeOffline}, sets.New[MigrationMode]()
		for i, mode := range mig.Modes {
			path := field.NewPath("spec", "migration", "modes").Index(i)
			if !slices.Contains(modes, mode) {
				errs = append(errs, field.NotSupported(path, mode, modes))
			}
			if seen.Has(mode) {
				errs = append(errs, field.Duplicate(path, mode))
			}
			seen.Insert(mode)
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

// validateRecoveryPolicy accepts an empty policy (FenceAndRecover) and the
// three named ones.
func validateRecoveryPolicy(p RecoveryPolicy, path *field.Path) field.ErrorList {
	switch p {
	case "", RecoveryPolicyFenceAndRecover, RecoveryPolicyWait, RecoveryPolicyManual:
		return nil
	default:
		return field.ErrorList{field.NotSupported(path, p, []RecoveryPolicy{RecoveryPolicyFenceAndRecover, RecoveryPolicyWait, RecoveryPolicyManual})}
	}
}
