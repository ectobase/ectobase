// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networking

import (
	"context"

	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/api/internal/netplugin"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/pkg/netclass"
)

const (
	// MaxSelectors bounds a class's selectors (and its grants').
	MaxSelectors = netplugin.MaxSelectors
	// MaxExpressionLength bounds one CEL expression.
	MaxExpressionLength = netplugin.MaxExpressionLength
)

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
	errs = append(errs, netplugin.ValidateDeviceKinds(c.Spec.DeviceKinds, spec.Child("deviceKinds"))...)
	return errs
}

// ValidateName implements apiserver-kit's NameValidator: a NetworkPlugin is
// named after its plugin, the name hosts advertise.
func (o *NetworkPlugin) ValidateName(name string, prefix bool) []string {
	if prefix {
		return []string{"a NetworkPlugin is named after its plugin: no generated names"}
	}
	if err := capability.ValidName(name); err != nil {
		return []string{err.Error()}
	}
	return nil
}

// Validate implements apiserver-kit's Validater (create).
func (o *NetworkPlugin) Validate(_ context.Context) field.ErrorList {
	return validatePlugin(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update). The identity may change: that replaces the provider's
// identity, which central's admission then refuses.
func (o *NetworkPlugin) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validatePlugin(o)
}

// validatePlugin: the identity names a ServiceAccount by name and UID; the
// status holds Ready only, once.
func validatePlugin(o *NetworkPlugin) field.ErrorList {
	ref := field.NewPath("spec", "identityRef")
	var errs field.ErrorList
	for _, msg := range apimachineryvalidation.ValidateServiceAccountName(o.Spec.IdentityRef.Name, false) {
		errs = append(errs, field.Invalid(ref.Child("name"), o.Spec.IdentityRef.Name, msg))
	}
	if o.Spec.IdentityRef.UID == "" {
		errs = append(errs, field.Required(ref.Child("uid"), "the ServiceAccount's UID: one recreated under the name is another identity"))
	}
	if r := o.Spec.HostReadiness; r != "" && r != HostReadinessRequired {
		errs = append(errs, field.NotSupported(field.NewPath("spec", "hostReadiness"), r, []HostReadinessPolicy{HostReadinessRequired}))
	}
	seen := sets.New[string]()
	for i, c := range o.Status.Capabilities {
		p := field.NewPath("status", "capabilities").Index(i)
		switch {
		case c == "":
			errs = append(errs, field.Required(p, ""))
		case seen.Has(c):
			errs = append(errs, field.Duplicate(p, c))
		}
		seen.Insert(c)
	}
	conds := field.NewPath("status", "conditions")
	errs = append(errs, metav1validation.ValidateConditions(o.Status.Conditions, conds)...)
	for i, c := range o.Status.Conditions {
		if c.Type != ConditionNetworkPluginReady || i > 0 {
			errs = append(errs, field.NotSupported(conds.Index(i).Child("type"), c.Type, []string{ConditionNetworkPluginReady}))
		}
	}
	return errs
}
