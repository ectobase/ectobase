// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lease

import (
	"context"
	"strings"

	coordinationv1 "k8s.io/api/coordination/v1"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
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
	if s := l.Spec.Strategy; s != nil {
		errs = append(errs, validateStrategy(*s, spec.Child("strategy"))...)
	}
	if l.Spec.PreferredHolder != nil && *l.Spec.PreferredHolder != "" && (l.Spec.Strategy == nil || *l.Spec.Strategy == "") {
		errs = append(errs, field.Forbidden(spec.Child("preferredHolder"), "may only be specified if `strategy` is defined"))
	}
	return errs
}

// validateStrategy is upstream's ValidateCoordinatedLeaseStrategy
// (k8s.io/kubernetes pkg/apis/coordination/validation, which is not in this
// module graph): a name without a '/' must be one Kubernetes defines, a name
// with one is a custom strategy and must be a qualified name
// (example.com/Name). A strategy that is set but empty is rejected.
func validateStrategy(s coordinationv1.CoordinatedLeaseStrategy, p *field.Path) field.ErrorList {
	if !strings.Contains(string(s), "/") {
		if s != coordinationv1.OldestEmulationVersion {
			return field.ErrorList{field.NotSupported(p, s, []string{string(coordinationv1.OldestEmulationVersion)})}
		}
		return nil
	}
	var errs field.ErrorList
	for _, msg := range validation.IsQualifiedName(string(s)) {
		errs = append(errs, field.Invalid(p, s, msg))
	}
	return errs
}

// getAttrs is the Lease's label set and the metadata field set (metadata.name,
// metadata.namespace) for selectors.
func getAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	l := obj.(*coordinationv1.Lease)
	return l.Labels, generic.ObjectMetaFieldsSet(&l.ObjectMeta, true), nil
}
