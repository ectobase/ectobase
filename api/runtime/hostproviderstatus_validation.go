// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"go.opendefense.cloud/kit/apiserver/resource"
	"go.opendefense.cloud/kit/apiserver/rest"
)

var (
	_ resource.ObjectWithStatusSubResource = &HostProviderStatus{}
	_ rest.GenerationTracker               = &HostProviderStatus{}
)

func (o *HostProviderStatus) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *HostProviderStatus) NamespaceScoped() bool             { return false }
func (o *HostProviderStatus) New() kruntime.Object              { return &HostProviderStatus{} }
func (o *HostProviderStatus) NewList() kruntime.Object          { return &HostProviderStatusList{} }
func (o *HostProviderStatus) GetSingularName() string           { return "hostproviderstatus" }
func (o *HostProviderStatus) ShortNames() []string              { return []string{"hps"} }
func (o *HostProviderStatus) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("hostproviderstatuses").GroupResource()
}

// CopyStatusTo preserves status across spec-only updates (enables /status).
func (o *HostProviderStatus) CopyStatusTo(obj kruntime.Object) {
	obj.(*HostProviderStatus).Status = o.Status
}

// SpecChanged opts HostProviderStatus into generation tracking: a report is
// current only at its spec's generation (design §4.26 item 2).
func (o *HostProviderStatus) SpecChanged(old kruntime.Object) bool {
	p, ok := old.(*HostProviderStatus)
	return !ok || !apiequality.Semantic.DeepEqual(o.Spec, p.Spec)
}

// hostProviderConditions are the condition types a report carries.
var hostProviderConditions = sets.New(ConditionProviderReady, ConditionFenceIntegrityHealthy)

// Validate implements apiserver-kit's Validater (create).
func (o *HostProviderStatus) Validate(_ context.Context) field.ErrorList {
	return validateHostProviderStatus(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update): spec.hostRef, but for the host's generation, and
// spec.providerRef are immutable. A new generation is a new spec, so that the
// last assessment is out of date.
func (o *HostProviderStatus) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateHostProviderStatus(o)
	if prev, ok := old.(*HostProviderStatus); ok {
		spec := field.NewPath("spec")
		if !o.Spec.HostRef.SameHost(prev.Spec.HostRef) {
			errs = append(errs, field.Forbidden(spec.Child("hostRef"), "is immutable: a new Host incarnation gets a new report"))
		}
		if o.Spec.ProviderRef != prev.Spec.ProviderRef {
			errs = append(errs, field.Forbidden(spec.Child("providerRef"), "is immutable"))
		}
		if o.Spec.LivenessEpoch < prev.Spec.LivenessEpoch {
			errs = append(errs, field.Invalid(spec.Child("livenessEpoch"), o.Spec.LivenessEpoch, fmt.Sprintf("may not decrease below %d", prev.Spec.LivenessEpoch)))
		}
	}
	return errs
}

// validateHostProviderStatus: the name is one HostProviderStatusName gives the
// spec's references, which are complete, for some cell (which one, whoever
// creates the report knows); the addresses plain IPs;
// the status, once it names a Host incarnation, names the spec's, and holds
// only the two conditions, each at most once, and incidents with an ID and
// a scope.
func validateHostProviderStatus(o *HostProviderStatus) field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")
	host, provider := spec.Child("hostRef"), spec.Child("providerRef")
	errs = append(errs, validateHostName(o.Spec.HostRef.Name, host.Child("name"))...)
	errs = append(errs, validateNameUID(o.Spec.HostRef.UID, host.Child("uid"), "the Host incarnation")...)
	errs = append(errs, validateGenerationName(o.Spec.HostRef.Generation, host.Child("generation"))...)
	if !slices.Contains(ProviderKinds, o.Spec.ProviderRef.Kind) {
		errs = append(errs, field.NotSupported(provider.Child("kind"), o.Spec.ProviderRef.Kind, ProviderKinds))
	}
	for _, msg := range apimachineryvalidation.NameIsDNSSubdomain(o.Spec.ProviderRef.Name, false) {
		errs = append(errs, field.Invalid(provider.Child("name"), o.Spec.ProviderRef.Name, msg))
	}
	errs = append(errs, validateNameUID(o.Spec.ProviderRef.UID, provider.Child("uid"), "the provider's UID")...)
	if o.Spec.ProviderRef.Kind == ProviderMachineRuntime && o.Spec.ProviderRef.UID != o.Spec.HostRef.UID {
		errs = append(errs, field.Invalid(provider.Child("uid"), o.Spec.ProviderRef.UID, "a MachineRuntime's report names the Host's UID"))
	}
	name := field.NewPath("metadata", "name")
	suffix := reportSuffix(o.Spec.HostRef.UID, o.Spec.ProviderRef.Kind, o.Spec.ProviderRef.UID)
	if cell, ok := strings.CutSuffix(o.Name, suffix); !ok {
		errs = append(errs, field.Invalid(name, o.Name, "must be <cell UID>"+suffix+": <cell UID>.<host UID>.<provider kind, lowercase>.<provider UID>"))
	} else {
		errs = append(errs, validateNameUID(types.UID(cell), name, "the cell's UID")...)
	}
	errs = append(errs, validateHostAddresses(o.Spec.Addresses, spec.Child("addresses"))...)

	if o.Spec.LivenessEpoch < 0 {
		errs = append(errs, field.Invalid(spec.Child("livenessEpoch"), o.Spec.LivenessEpoch, "must not be negative"))
	}

	status := field.NewPath("status")
	if o.Status.ObservedHostUID != "" && o.Status.ObservedHostUID != o.Spec.HostRef.UID {
		errs = append(errs, field.Invalid(status.Child("observedHostUID"), o.Status.ObservedHostUID, "must be spec.hostRef.uid: a report is of its own Host incarnation"))
	}
	if o.Status.ObservedGeneration < 0 {
		errs = append(errs, field.Invalid(status.Child("observedGeneration"), o.Status.ObservedGeneration, "must not be negative"))
	}
	errs = append(errs, metav1validation.ValidateConditions(o.Status.Conditions, status.Child("conditions"))...)
	seen := sets.New[string]()
	for i, c := range o.Status.Conditions {
		p := status.Child("conditions").Index(i).Child("type")
		switch {
		case !hostProviderConditions.Has(c.Type):
			errs = append(errs, field.NotSupported(p, c.Type, sets.List(hostProviderConditions)))
		case seen.Has(c.Type):
			errs = append(errs, field.Duplicate(p, c.Type))
		}
		seen.Insert(c.Type)
	}
	if g := o.Status.ExclusionGuarantee; g != "" && !slices.Contains(ExclusionGuarantees, g) {
		errs = append(errs, field.NotSupported(status.Child("exclusionGuarantee"), g, ExclusionGuarantees))
	}
	if g := o.Status.EndedHostGeneration; g != "" {
		errs = append(errs, validateGenerationName(g, status.Child("endedHostGeneration"))...)
		if o.Spec.ProviderRef.Kind == ProviderMachineRuntime {
			errs = append(errs, field.Forbidden(status.Child("endedHostGeneration"), "a machine runtime is the host's own and ends no generation of it"))
		}
	}
	ids := sets.New[string]()
	scopes := []IncidentScope{IncidentScopeVolume, IncidentScopeHost, IncidentScopeProvider}
	for i, in := range o.Status.Incidents {
		p := status.Child("incidents").Index(i)
		switch {
		case in.ID == "":
			errs = append(errs, field.Required(p.Child("id"), "the incident's immutable ID"))
		case ids.Has(in.ID):
			errs = append(errs, field.Duplicate(p.Child("id"), in.ID))
		}
		ids.Insert(in.ID)
		if !slices.Contains(scopes, in.Scope) {
			errs = append(errs, field.NotSupported(p.Child("scope"), in.Scope, scopes))
		}
	}
	return errs
}

// validateNameUID holds a UID that is part of a report's name to a DNS
// label: a UID the apiserver assigns always is one, and the name stays
// bounded (HostProviderStatusName).
func validateNameUID(uid types.UID, p *field.Path, what string) field.ErrorList {
	if uid == "" {
		return field.ErrorList{field.Required(p, what)}
	}
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(string(uid)) {
		errs = append(errs, field.Invalid(p, uid, msg))
	}
	return errs
}
