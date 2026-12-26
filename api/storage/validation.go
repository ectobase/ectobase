// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/ectobase/ectobase/pkg/ociref"
)

// ValidateName implements apiserver-kit's NameValidator: Volume names are
// DNS-1123 labels.
func (o *Volume) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *Volume) Validate(_ context.Context) field.ErrorList {
	return validateVolume(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status
// update). The class, the access mode and the source's image reference are
// immutable (a source can be neither added nor removed; its pull Secret may
// change), and the size may only grow. Whether the class allows it to grow at
// all is the volumeprovider's to enforce: validation cannot read the class.
func (o *Volume) ValidateUpdate(_ context.Context, old runtime.Object) field.ErrorList {
	errs := validateVolume(o)
	prev, ok := old.(*Volume)
	if !ok {
		return errs
	}
	spec := field.NewPath("spec")
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(o.Spec.VolumeClassRef, prev.Spec.VolumeClassRef, spec.Child("volumeClassRef"))...)
	errs = append(errs, apimachineryvalidation.ValidateImmutableField(
		EffectiveAccessMode(o.Spec.AccessMode), EffectiveAccessMode(prev.Spec.AccessMode), spec.Child("accessMode"))...)
	errs = append(errs, validateVolumeSourceUpdate(o.Spec.Source, prev.Spec.Source, spec.Child("source"))...)
	if o.Spec.Size.Cmp(prev.Spec.Size) < 0 {
		errs = append(errs, field.Invalid(spec.Child("size"), o.Spec.Size.String(),
			fmt.Sprintf("may not shrink below %s", prev.Spec.Size.String())))
	}
	// The attachment epoch counter is monotonic (ERI §7.2): a lower value
	// would hand an epoch out again.
	if o.Status.AttachmentEpoch < prev.Status.AttachmentEpoch {
		errs = append(errs, field.Invalid(field.NewPath("status", "attachmentEpoch"), o.Status.AttachmentEpoch,
			fmt.Sprintf("may not decrease below %d", prev.Status.AttachmentEpoch)))
	}
	// A Volume goes from one Machine to another only through an empty holder, and the new
	// one takes higher epochs than all before it. So a write that a deposed controller
	// decided on does not take the Volume from its holder.
	holder := field.NewPath("status", "holder")
	switch now, was := o.Status.Holder, prev.Status.Holder; {
	case now == nil:
	case was != nil && *now != *was:
		errs = append(errs, field.Forbidden(holder, fmt.Sprintf("Machine %s (%s) has the Volume: a holder is cleared, not replaced", was.Name, was.UID)))
	case was == nil && o.Status.AttachmentEpoch <= prev.Status.AttachmentEpoch:
		errs = append(errs, field.Forbidden(holder, "is set only together with a higher attachmentEpoch"))
	}
	return errs
}

func validateVolume(v *Volume) field.ErrorList {
	var errs field.ErrorList
	spec, status := field.NewPath("spec"), field.NewPath("status")

	classPath := spec.Child("volumeClassRef", "name")
	if v.Spec.VolumeClassRef.Name == "" {
		errs = append(errs, field.Required(classPath, ""))
	} else {
		errs = append(errs, validateLabelName(v.Spec.VolumeClassRef.Name, classPath)...)
	}
	if v.Spec.Size.Sign() <= 0 {
		errs = append(errs, field.Invalid(spec.Child("size"), v.Spec.Size.String(), "must be greater than zero"))
	}
	if sel := v.Spec.VolumePoolSelector; sel != nil {
		errs = append(errs, metav1validation.ValidateLabelSelector(sel, metav1validation.LabelSelectorValidationOptions{}, spec.Child("volumePoolSelector"))...)
	}
	switch v.Spec.AccessMode {
	case "", AccessModeSingleWriter:
	default:
		errs = append(errs, field.NotSupported(spec.Child("accessMode"), v.Spec.AccessMode, []AccessMode{AccessModeSingleWriter}))
	}
	if src := v.Spec.Source; src != nil {
		errs = append(errs, validateVolumeSource(src, spec.Child("source"))...)
	}

	if ref := v.Status.VolumePoolRef; ref != nil {
		errs = append(errs, validateLabelName(ref.Name, status.Child("volumePoolRef", "name"))...)
	}
	switch v.Status.Phase {
	case "", VolumePhasePending, VolumePhaseProvisioning, VolumePhaseAvailable, VolumePhaseFailed:
	default:
		errs = append(errs, field.NotSupported(status.Child("phase"), v.Status.Phase,
			[]VolumePhase{VolumePhasePending, VolumePhaseProvisioning, VolumePhaseAvailable, VolumePhaseFailed}))
	}
	if v.Status.AttachmentEpoch < 0 {
		errs = append(errs, field.Invalid(status.Child("attachmentEpoch"), v.Status.AttachmentEpoch, "must not be negative"))
	}
	if h := v.Status.Holder; h != nil {
		if h.Name == "" {
			errs = append(errs, field.Required(status.Child("holder", "name"), ""))
		}
		if h.UID == "" {
			errs = append(errs, field.Required(status.Child("holder", "uid"), ""))
		}
	}
	if c := v.Status.Capacity; c != nil && c.Sign() < 0 {
		errs = append(errs, field.Invalid(status.Child("capacity"), c.String(), "must not be negative"))
	}
	return errs
}

// ValidateName implements apiserver-kit's NameValidator: VolumeClass names
// are DNS-1123 labels.
func (o *VolumeClass) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *VolumeClass) Validate(_ context.Context) field.ErrorList {
	return validateVolumeClass(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update).
func (o *VolumeClass) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateVolumeClass(o)
}

func validateVolumeClass(c *VolumeClass) field.ErrorList {
	var errs field.ErrorList
	if c.Spec.Provisioner == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "provisioner"), ""))
	}
	return errs
}

// ValidateName implements apiserver-kit's NameValidator. A VolumePool's name
// is the value of the storage.ectobase.dev/volume-pool label on its Volumes,
// so it must be a DNS-1123 label.
func (o *VolumePool) ValidateName(name string, prefix bool) []string {
	return apimachineryvalidation.NameIsDNSLabel(name, prefix)
}

// Validate implements apiserver-kit's Validater (create).
func (o *VolumePool) Validate(_ context.Context) field.ErrorList {
	return validateVolumePool(o)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and status update).
func (o *VolumePool) ValidateUpdate(_ context.Context, _ runtime.Object) field.ErrorList {
	return validateVolumePool(o)
}

func validateVolumePool(p *VolumePool) field.ErrorList {
	var errs field.ErrorList
	if ref := p.Spec.IdentityRef; ref != nil {
		errs = append(errs, ValidateProviderIdentity(ref.Name, ref.UID, field.NewPath("spec", "identityRef"))...)
	}
	status := field.NewPath("status")
	seen := sets.New[string]()
	for i, c := range p.Status.Classes {
		path := status.Child("classes").Index(i).Child("name")
		switch {
		case c.Name == "":
			errs = append(errs, field.Required(path, ""))
		case seen.Has(c.Name):
			errs = append(errs, field.Duplicate(path, c.Name))
		}
		seen.Insert(c.Name)
	}
	capacity := status.Child("capacity")
	for _, q := range []struct {
		name  string
		value resource.Quantity
	}{
		{"total", p.Status.Capacity.Total},
		{"allocated", p.Status.Capacity.Allocated},
		{"available", p.Status.Capacity.Available},
	} {
		if q.value.Sign() < 0 {
			errs = append(errs, field.Invalid(capacity.Child(q.name), q.value.String(), "must not be negative"))
		}
	}
	if sel := p.Status.ReachableFrom; sel != nil {
		errs = append(errs, metav1validation.ValidateLabelSelector(sel, metav1validation.LabelSelectorValidationOptions{}, status.Child("reachableFrom"))...)
	}
	capabilities := sets.New[string]()
	for i, c := range p.Status.Capabilities {
		path := status.Child("capabilities").Index(i)
		switch {
		case c == "":
			errs = append(errs, field.Required(path, ""))
		case capabilities.Has(c):
			errs = append(errs, field.Duplicate(path, c))
		}
		capabilities.Insert(c)
	}
	return errs
}

// validateLabelName checks a reference to an object whose name is a DNS-1123 label.
func validateLabelName(name string, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1123Label(name) {
		errs = append(errs, field.Invalid(p, name, msg))
	}
	return errs
}

// validateVolumeSource checks a Volume's source: an image whose reference
// parses as an OCI reference with a tag or a digest, and whose pull Secret,
// if named, has a Secret's name.
func validateVolumeSource(src *VolumeSource, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	img := src.Image
	if img == nil {
		return append(errs, field.Required(p.Child("image"), "a source names an image"))
	}
	refPath := p.Child("image", "reference")
	if img.Reference == "" {
		errs = append(errs, field.Required(refPath, ""))
	} else if _, err := ociref.Parse(img.Reference); err != nil {
		errs = append(errs, field.Invalid(refPath, img.Reference, err.Error()))
	}
	if ps := img.PullSecretRef; ps != nil {
		namePath := p.Child("image", "pullSecretRef", "name")
		if ps.Name == "" {
			errs = append(errs, field.Required(namePath, ""))
		} else {
			for _, msg := range validation.IsDNS1123Subdomain(ps.Name) {
				errs = append(errs, field.Invalid(namePath, ps.Name, msg))
			}
		}
	}
	return errs
}

// validateVolumeSourceUpdate checks that an update keeps the source: it can
// be neither added nor removed, and its image reference is immutable,
// compared as spelled. Its pull Secret may change, so that a mistyped name
// can be fixed without a new Volume.
func validateVolumeSourceUpdate(src, prev *VolumeSource, p *field.Path) field.ErrorList {
	if (src == nil) != (prev == nil) {
		return apimachineryvalidation.ValidateImmutableField(src, prev, p)
	}
	if src == nil || src.Image == nil || prev.Image == nil {
		// No source, or one without an image, which validateVolumeSource
		// refuses.
		return nil
	}
	return apimachineryvalidation.ValidateImmutableField(src.Image.Reference, prev.Image.Reference, p.Child("image", "reference"))
}

// ValidateProviderIdentity checks a provider's identity reference: a
// ServiceAccount's name and its UID.
func ValidateProviderIdentity(name string, uid types.UID, p *field.Path) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range apimachineryvalidation.ValidateServiceAccountName(name, false) {
		errs = append(errs, field.Invalid(p.Child("name"), name, msg))
	}
	if uid == "" {
		errs = append(errs, field.Required(p.Child("uid"), "the ServiceAccount's UID: one recreated under the name is another identity"))
	}
	return errs
}
