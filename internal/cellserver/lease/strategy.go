// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lease

import (
	"context"

	coordinationv1 "k8s.io/api/coordination/v1"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage/names"
)

// maxHolderIdentityLength bounds spec.holderIdentity (cell-apiserver spec
// §3.3); client-go and controller-runtime identities are a host name plus a
// UUID.
const maxHolderIdentityLength = 253

// strategy is the Lease's create, update and delete strategy: namespaced,
// no status subresource, upstream-equivalent validation.
type strategy struct {
	runtime.ObjectTyper
	names.NameGenerator
}

func newStrategy(typer runtime.ObjectTyper) strategy {
	return strategy{ObjectTyper: typer, NameGenerator: names.SimpleNameGenerator}
}

func (strategy) NamespaceScoped() bool                                            { return true }
func (strategy) PrepareForCreate(context.Context, runtime.Object)                 {}
func (strategy) PrepareForUpdate(context.Context, runtime.Object, runtime.Object) {}
func (strategy) Canonicalize(runtime.Object)                                      {}
func (strategy) AllowCreateOnUpdate(context.Context) bool                         { return false }
func (strategy) AllowUnconditionalUpdate(context.Context) bool                    { return true }
func (strategy) WarningsOnCreate(context.Context, runtime.Object) []string        { return nil }
func (strategy) WarningsOnUpdate(context.Context, runtime.Object, runtime.Object) []string {
	return nil
}

func (strategy) Validate(_ context.Context, obj runtime.Object) field.ErrorList {
	return validate(obj.(*coordinationv1.Lease))
}

func (strategy) ValidateUpdate(_ context.Context, obj, old runtime.Object) field.ErrorList {
	l := obj.(*coordinationv1.Lease)
	errs := apimachineryvalidation.ValidateObjectMetaUpdate(&l.ObjectMeta, &old.(*coordinationv1.Lease).ObjectMeta, field.NewPath("metadata"))
	return append(errs, validate(l)...)
}

// validate is upstream's Lease validation (k8s.io/kubernetes
// pkg/apis/coordination/validation) plus a bound on holderIdentity.
func validate(l *coordinationv1.Lease) field.ErrorList {
	errs := apimachineryvalidation.ValidateObjectMeta(&l.ObjectMeta, true, apimachineryvalidation.NameIsDNSSubdomain, field.NewPath("metadata"))
	spec := field.NewPath("spec")
	if h := l.Spec.HolderIdentity; h != nil && len(*h) > maxHolderIdentityLength {
		errs = append(errs, field.TooLong(spec.Child("holderIdentity"), *h, maxHolderIdentityLength))
	}
	if d := l.Spec.LeaseDurationSeconds; d != nil && *d <= 0 {
		errs = append(errs, field.Invalid(spec.Child("leaseDurationSeconds"), *d, "must be greater than 0"))
	}
	if t := l.Spec.LeaseTransitions; t != nil && *t < 0 {
		errs = append(errs, field.Invalid(spec.Child("leaseTransitions"), *t, "must be greater than or equal to 0"))
	}
	strategySet := l.Spec.Strategy != nil && *l.Spec.Strategy != ""
	if strategySet && *l.Spec.Strategy != coordinationv1.OldestEmulationVersion {
		errs = append(errs, field.NotSupported(spec.Child("strategy"), *l.Spec.Strategy, []string{string(coordinationv1.OldestEmulationVersion)}))
	}
	if l.Spec.PreferredHolder != nil && *l.Spec.PreferredHolder != "" && !strategySet {
		errs = append(errs, field.Forbidden(spec.Child("strategy"), "must be set when spec.preferredHolder is set"))
	}
	return errs
}

// getAttrs is the Lease's label set and the metadata field set (metadata.name,
// metadata.namespace) for selectors.
func getAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	l := obj.(*coordinationv1.Lease)
	return l.Labels, generic.ObjectMetaFieldsSet(&l.ObjectMeta, true), nil
}
