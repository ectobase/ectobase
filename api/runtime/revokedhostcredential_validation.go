// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"regexp"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func (o *RevokedHostCredential) GetObjectMeta() *metav1.ObjectMeta { return &o.ObjectMeta }
func (o *RevokedHostCredential) NamespaceScoped() bool             { return false }
func (o *RevokedHostCredential) New() kruntime.Object              { return &RevokedHostCredential{} }
func (o *RevokedHostCredential) NewList() kruntime.Object          { return &RevokedHostCredentialList{} }
func (o *RevokedHostCredential) GetSingularName() string           { return "revokedhostcredential" }
func (o *RevokedHostCredential) GetGroupResource() schema.GroupResource {
	return SchemeGroupVersion.WithResource("revokedhostcredentials").GroupResource()
}

// fingerprintName is a RevokedHostCredential's name: "sha256-" and the
// lowercase hex SHA-256 of a certificate's DER encoding.
var fingerprintName = regexp.MustCompile(`^sha256-[0-9a-f]{64}$`)

// ValidateName implements apiserver-kit's NameValidator.
func (o *RevokedHostCredential) ValidateName(name string, prefix bool) []string {
	if prefix || !fingerprintName.MatchString(name) {
		return []string{"must be sha256- and the 64 lowercase hex digits of the certificate's SHA-256 fingerprint"}
	}
	return nil
}

// Validate implements apiserver-kit's Validater (create).
func (o *RevokedHostCredential) Validate(_ context.Context) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range o.ValidateName(o.Name, false) {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), o.Name, msg))
	}
	spec := field.NewPath("spec")
	switch host, provider := o.Spec.Host, o.Spec.Provider; {
	case host == "" && provider == "":
		errs = append(errs, field.Required(spec.Child("host"), "the host or the provider that the certificate authenticates"))
	case host != "" && provider != "":
		errs = append(errs, field.Forbidden(spec.Child("provider"), "a certificate is a host's or a provider's"))
	case host != "":
		errs = append(errs, validateHostName(host, spec.Child("host"))...)
	default:
		valid := validation.IsDNS1123Subdomain
		name, isPool := strings.CutPrefix(provider, volumePoolEnforcerPrefix)
		if isPool {
			valid = validation.IsDNS1123Label
		}
		for _, msg := range valid(name) {
			errs = append(errs, field.Invalid(spec.Child("provider"), provider, "must be volumepool/<pool> or a network plugin's name: "+msg))
		}
	}
	if o.Spec.NotAfter.IsZero() {
		errs = append(errs, field.Required(spec.Child("notAfter"), "the certificate's expiry"))
	}
	return errs
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater: the spec is
// immutable.
func (o *RevokedHostCredential) ValidateUpdate(ctx context.Context, old kruntime.Object) field.ErrorList {
	errs := o.Validate(ctx)
	if prev, ok := old.(*RevokedHostCredential); ok && !apiequality.Semantic.DeepEqual(o.Spec, prev.Spec) {
		errs = append(errs, field.Forbidden(field.NewPath("spec"), "is immutable"))
	}
	return errs
}
