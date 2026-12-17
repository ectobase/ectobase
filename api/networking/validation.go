// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	"context"
	"slices"

	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/pkg/netclass"
)

const (
	// MaxSelectors bounds a class's selectors.
	MaxSelectors = 8
	// MaxExpressionLength bounds one CEL expression.
	MaxExpressionLength = 10 * 1024
)

// deviceKinds are every DeviceKind.
var deviceKinds = []DeviceKind{"TAP", "VHOST_USER", "VF", "VDPA", "MACVTAP"}

// ValidateName implements apiserver-kit's NameValidator: a class name is a
// Machine interface's className, a DNS-1123 label.
func (o *NetworkAttachmentClass) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *NetworkAttachmentClass) Validate(_ context.Context) field.ErrorList {
	return validateClass(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater: the plugin is
// immutable; selectors, liveMigration and deviceKinds may change (grants
// pinned the old ones).
func (o *NetworkAttachmentClass) ValidateUpdate(_ context.Context, old runtime.Object) field.ErrorList {
	errs := validateClass(o)
	if prev, ok := old.(*NetworkAttachmentClass); ok {
		errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.Plugin, prev.Spec.Plugin, field.NewPath("spec", "plugin"))...)
	}
	return errs
}

func validateClass(c *NetworkAttachmentClass) field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")
	if c.Spec.Plugin == "" {
		errs = append(errs, field.Required(spec.Child("plugin"), "the plugin name hosts advertise"))
	} else if err := capability.ValidName(c.Spec.Plugin); err != nil {
		errs = append(errs, field.Invalid(spec.Child("plugin"), c.Spec.Plugin, err.Error()))
	}
	if len(c.Spec.Selectors) > MaxSelectors {
		errs = append(errs, field.TooMany(spec.Child("selectors"), len(c.Spec.Selectors), MaxSelectors))
	}
	for i, s := range c.Spec.Selectors {
		p := spec.Child("selectors").Index(i).Child("cel")
		switch {
		case s.CEL == nil:
			errs = append(errs, field.Required(p, ""))
		case s.CEL.Expression == "":
			errs = append(errs, field.Required(p.Child("expression"), ""))
		case len(s.CEL.Expression) > MaxExpressionLength:
			errs = append(errs, field.TooLong(p.Child("expression"), "", MaxExpressionLength))
		default:
			if _, err := netclass.Compile(s.CEL.Expression); err != nil {
				errs = append(errs, field.Invalid(p.Child("expression"), s.CEL.Expression, err.Error()))
			}
		}
	}
	seen := map[DeviceKind]bool{}
	for i, k := range c.Spec.DeviceKinds {
		p := spec.Child("deviceKinds").Index(i)
		switch {
		case !slices.Contains(deviceKinds, k):
			errs = append(errs, field.NotSupported(p, k, deviceKinds))
		case seen[k]:
			errs = append(errs, field.Duplicate(p, k))
		}
		seen[k] = true
	}
	return errs
}
