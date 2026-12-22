// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"

	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/api/internal/netplugin"
	"github.com/ectobase/ectobase/eri/capability"
)

// Validate implements apiserver-kit's Validater (create).
func (o *NetworkAttachment) Validate(_ context.Context) field.ErrorList {
	return o.validate()
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update). The pinned plugin, selectors, device kinds and
// liveMigration are immutable, and spec.cellRef is set once.
func (o *NetworkAttachment) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := o.validate()
	prev, ok := old.(*NetworkAttachment)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.Plugin, prev.Spec.Plugin, spec.Child("plugin"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.Selectors, prev.Spec.Selectors, spec.Child("selectors"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.DeviceKinds, prev.Spec.DeviceKinds, spec.Child("deviceKinds"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.LiveMigration, prev.Spec.LiveMigration, spec.Child("liveMigration"))...)
	if p := prev.Spec.PluginRef; p != nil && (o.Spec.PluginRef == nil || *o.Spec.PluginRef != *p) {
		errs = append(errs, field.Forbidden(spec.Child("pluginRef"), "is set once and never changes"))
	}
	errs = append(errs, validateHostBindingUpdate(o.Status.HostBinding, prev.Status.HostBinding)...)
	errs = append(errs, validateCellRefSetOnce(o.Spec.CellRef, prev.Spec.CellRef, spec.Child("cellRef"))...)
	errs = append(errs, validateInstanceImmutable(o.Spec.InstanceName, prev.Spec.InstanceName, o.Spec.InstanceUID, prev.Spec.InstanceUID)...)
	errs = append(errs, validateHostUIDFrozen(o.Annotations, prev.Annotations, o.Labels, prev.Labels)...)
	return errs
}

func (o *NetworkAttachment) validate() field.ErrorList {
	errs := append(o.validateStatus(), o.validatePins()...)
	errs = append(errs, validateCellLabel(o.Labels, o.Spec.CellRef)...)
	return append(errs, validateInstanceUID(o.Spec.InstanceUID)...)
}

// validatePins checks what the grant pinned of its class: a plugin name
// (optional: a grant without one fits no host), at most
// netplugin.MaxSelectors selectors with a CEL expression each of at most
// netplugin.MaxExpressionLength, and known device kinds without
// duplicates: the class's bounds. The expressions compiled when their
// class was written; they are not compiled again here.
func (o *NetworkAttachment) validatePins() field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")
	if o.Spec.Plugin != "" {
		if err := capability.ValidName(o.Spec.Plugin); err != nil {
			errs = append(errs, field.Invalid(spec.Child("plugin"), o.Spec.Plugin, err.Error()))
		}
	}
	if ref := o.Spec.PluginRef; ref != nil {
		if ref.Name != o.Spec.Plugin {
			errs = append(errs, field.Invalid(spec.Child("pluginRef", "name"), ref.Name, "must name spec.plugin, "+o.Spec.Plugin))
		}
		if ref.UID == "" {
			errs = append(errs, field.Required(spec.Child("pluginRef", "uid"), "the NetworkPlugin's UID"))
		}
	}
	if len(o.Spec.Selectors) > netplugin.MaxSelectors {
		errs = append(errs, field.TooMany(spec.Child("selectors"), len(o.Spec.Selectors), netplugin.MaxSelectors))
	}
	for i, s := range o.Spec.Selectors {
		p := spec.Child("selectors").Index(i).Child("cel")
		switch {
		case s.CEL == nil:
			errs = append(errs, field.Required(p, ""))
		case s.CEL.Expression == "":
			errs = append(errs, field.Required(p.Child("expression"), ""))
		case len(s.CEL.Expression) > netplugin.MaxExpressionLength:
			errs = append(errs, field.TooLong(p.Child("expression"), "", netplugin.MaxExpressionLength))
		}
	}
	errs = append(errs, netplugin.ValidateDeviceKinds(o.Spec.DeviceKinds, spec.Child("deviceKinds"))...)
	return errs
}

// validateStatus checks the epochs the status names against the grant's:
// promotedEpoch, committedEpoch and committedBinding's (see
// validateGrantEpoch), and the binding's, which is the grant's own.
func (o *NetworkAttachment) validateStatus() field.ErrorList {
	status := field.NewPath("status")
	errs := validatePromotedEpoch(o.Status.PromotedEpoch, o.Spec.Epoch)
	errs = append(errs, validateGrantEpoch(status.Child("committedEpoch"), o.Status.CommittedEpoch, o.Spec.Epoch)...)
	errs = append(errs, validateHostBinding(o.Status.HostBinding, o.Spec.InstanceUID)...)
	if b := o.Status.CommittedBinding; b != nil {
		errs = append(errs, validateGrantEpoch(status.Child("committedBinding", "epoch"), b.Epoch, o.Spec.Epoch)...)
	}
	if b := o.Status.Binding; b != nil {
		p := status.Child("binding")
		if b.Node == "" {
			errs = append(errs, field.Required(p.Child("node"), "the host's node Attach reported"))
		}
		if b.Mac == "" {
			errs = append(errs, field.Required(p.Child("mac"), "the interface's mac Attach reported"))
		}
		if len(b.Data) > MaxNetworkBindingSize {
			errs = append(errs, field.TooLong(p.Child("data"), "", MaxNetworkBindingSize))
		}
		if b.Epoch != o.Spec.Epoch {
			errs = append(errs, field.Invalid(p.Child("epoch"), b.Epoch, fmt.Sprintf("must equal spec.epoch %d", o.Spec.Epoch)))
		}
	}
	return errs
}

// validatePromotedEpoch checks a grant's status.promotedEpoch: 0 while it
// was never promoted, otherwise an epoch no later than the grant's own. A
// provider promotes a migration target's grant at its epoch, never at one
// the grant does not hold.
func validatePromotedEpoch(promoted, epoch int64) field.ErrorList {
	return validateGrantEpoch(field.NewPath("status", "promotedEpoch"), promoted, epoch)
}

// validateGrantEpoch checks an epoch a provider reports it acted on the
// grant at: 0 while it did not, otherwise an epoch no later than the
// grant's own.
func validateGrantEpoch(p *field.Path, value, epoch int64) field.ErrorList {
	switch {
	case value < 0:
		return field.ErrorList{field.Invalid(p, value, "must not be negative")}
	case value > epoch:
		return field.ErrorList{field.Invalid(p, value, fmt.Sprintf("must not be above spec.epoch %d", epoch))}
	}
	return nil
}
