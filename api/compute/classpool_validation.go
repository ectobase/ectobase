// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package compute

import (
	"context"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/eri/capability"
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
	errs = append(errs, validateNetworkProfiles(p.Status.NetworkProfiles, field.NewPath("status", "networkProfiles"))...)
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

// networkDeviceKinds are the API device kind names a profile may list.
var networkDeviceKinds = []string{"TAP", "VHOST_USER", "VF", "VDPA", "MACVTAP"}

// validateNetworkProfiles checks the pool's profiles: each lists a plugin
// once, by a valid name, with known device kinds and valid typed
// attributes (as a Host's networkPlugins).
func validateNetworkProfiles(profiles []MachinePoolNetworkProfile, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for i, prof := range profiles {
		seen := map[string]bool{}
		for j, np := range prof.Plugins {
			pp := p.Index(i).Child("plugins").Index(j)
			if err := capability.ValidName(np.Name); err != nil {
				errs = append(errs, field.Invalid(pp.Child("name"), np.Name, err.Error()))
			} else if seen[np.Name] {
				errs = append(errs, field.Duplicate(pp.Child("name"), np.Name))
			}
			seen[np.Name] = true
			for k, kind := range np.DeviceKinds {
				if !slices.Contains(networkDeviceKinds, kind) {
					errs = append(errs, field.NotSupported(pp.Child("deviceKinds").Index(k), kind, networkDeviceKinds))
				}
			}
			for _, key := range slices.Sorted(maps.Keys(np.Attributes)) {
				a, kp := np.Attributes[key], pp.Child("attributes").Key(key)
				if err := capability.ValidKey(key); err != nil {
					errs = append(errs, field.Invalid(kp, key, err.Error()))
				}
				set := 0
				for _, isSet := range []bool{a.String != nil, a.Int != nil, a.Bool != nil, a.Version != nil} {
					if isSet {
						set++
					}
				}
				if set != 1 {
					errs = append(errs, field.Invalid(kp, set, "exactly one of string, int, bool or version must be set"))
				}
				if a.Version != nil {
					if err := capability.ValidVersion(*a.Version); err != nil {
						errs = append(errs, field.Invalid(kp.Child("version"), *a.Version, err.Error()))
					}
				}
			}
		}
	}
	return errs
}
