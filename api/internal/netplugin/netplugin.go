// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package netplugin holds the validation the API groups share for network
// plugins: a Host's advertised plugins (runtime), a ComputeCell's network profiles
// (compute), a NetworkAttachmentClass and the grants that pin it
// (networking, runtime). Each group has its own Go types; the checks live
// here once so that they cannot drift.
package netplugin

import (
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/eri/capability"
)

const (
	// MaxSelectors bounds the selectors of a class and of a grant.
	MaxSelectors = 8
	// MaxExpressionLength bounds one CEL expression.
	MaxExpressionLength = 10 * 1024
)

// Attribute is a group's typed attribute struct: exactly the fields of
// capability.Value, so a change to either fails to compile here.
type Attribute interface {
	~struct {
		String  *string
		Int     *int64
		Bool    *bool
		Version *string
	}
}

// ValidateAttributes checks a plugin's typed attributes: at most
// capability.MaxAttributes, each key a qualified name, exactly one value
// set, a string at most capability.MaxValueLength characters, a version
// semver 2.0.0.
func ValidateAttributes[A Attribute](attrs map[string]A, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	if len(attrs) > capability.MaxAttributes {
		errs = append(errs, field.TooMany(p, len(attrs), capability.MaxAttributes))
	}
	for _, key := range slices.Sorted(maps.Keys(attrs)) {
		a, kp := capability.Value(attrs[key]), p.Key(key)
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
		if a.String != nil && len(*a.String) > capability.MaxValueLength {
			errs = append(errs, field.TooLong(kp.Child("string"), *a.String, capability.MaxValueLength))
		}
		if a.Version != nil {
			if err := capability.ValidVersion(*a.Version); err != nil {
				errs = append(errs, field.Invalid(kp.Child("version"), *a.Version, err.Error()))
			}
		}
	}
	return errs
}

// ValidateDeviceKinds checks a set of device kinds: each one of
// capability.DeviceKindNames, none twice.
func ValidateDeviceKinds[K ~string](kinds []K, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[K]bool, len(kinds))
	for i, k := range kinds {
		switch {
		case !slices.Contains(capability.DeviceKindNames, string(k)):
			errs = append(errs, field.NotSupported(p.Index(i), k, capability.DeviceKindNames))
		case seen[k]:
			errs = append(errs, field.Duplicate(p.Index(i), k))
		}
		seen[k] = true
	}
	return errs
}

// ValidateHostFencing checks a hostFencing: Required, NotRequired, or empty,
// which means Required.
func ValidateHostFencing[F ~string](f F, p *field.Path) field.ErrorList {
	if f == "" || f == "Required" || f == "NotRequired" {
		return nil
	}
	return field.ErrorList{field.NotSupported(p, f, []F{"Required", "NotRequired"})}
}
