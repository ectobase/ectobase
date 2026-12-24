// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// validateHostBinding checks a grant's status.hostBinding: complete, and of
// the grant's own instance (instanceUID, its spec.instanceUID).
func validateHostBinding(b *HostBinding, instanceUID types.UID) field.ErrorList {
	if b == nil {
		return nil
	}
	p := field.NewPath("status", "hostBinding")
	errs := validateHostRef(b.HostRef, p.Child("hostRef"))
	if b.Revision < 1 {
		errs = append(errs, field.Invalid(p.Child("revision"), b.Revision, "must be at least 1"))
	}
	if b.InstanceUID != instanceUID {
		errs = append(errs, field.Invalid(p.Child("instanceUID"), b.InstanceUID, "must be spec.instanceUID"))
	}
	if b.MachineEpoch < 1 {
		errs = append(errs, field.Invalid(p.Child("machineEpoch"), b.MachineEpoch, "must be at least 1"))
	}
	return errs
}

// validateHostBindingUpdate: a revision names one binding forever. The
// binding is never removed (its revision would start again), its revision
// never decreases, and nothing of it changes without a higher one.
func validateHostBindingUpdate(cur, old *HostBinding) field.ErrorList {
	p := field.NewPath("status", "hostBinding")
	switch {
	case old == nil:
		return nil
	case cur == nil:
		return field.ErrorList{field.Forbidden(p, "is replaced by a higher revision, never removed")}
	case cur.Revision < old.Revision:
		return field.ErrorList{field.Invalid(p.Child("revision"), cur.Revision, fmt.Sprintf("may not decrease below %d", old.Revision))}
	case cur.Revision == old.Revision && *cur != *old:
		return field.ErrorList{field.Forbidden(p, "another binding takes a higher revision")}
	}
	return nil
}

// validateAuthorization checks a volume grant's status.authorization:
// complete, and of a revision the grant's hostBinding reached. While a cell copy
// is labelled for a host, which is what shows it to that host, it carries no
// other host's authorization: neither the label nor the authorization is written
// until the other is gone. An execution's grant, which its host may hold before the
// cell recorded their binding on it, has none until then.
func validateAuthorization(o *VolumeAttachment) field.ErrorList {
	a, b := o.Status.Authorization, o.Status.HostBinding
	if a == nil {
		return nil
	}
	p := field.NewPath("status", "authorization")
	errs := validateHostRef(a.HostRef, p.Child("hostRef"))
	if host := o.Labels[LabelHost]; host != "" && (a.HostRef.Name != host || string(a.HostRef.UID) != o.Annotations[AnnotationHostUID]) {
		errs = append(errs, field.Forbidden(p.Child("hostRef"),
			fmt.Sprintf("is host %s (%s): the copy is labelled for host %s (%s)", a.HostRef.Name, a.HostRef.UID, host, o.Annotations[AnnotationHostUID])))
	}
	switch {
	case b == nil && o.Spec.AssignmentRef != nil:
		errs = append(errs, field.Forbidden(p, "an execution's grant is authorized for the binding that status.hostBinding records, and it records none"))
	case a.BindingRevision < 1:
		errs = append(errs, field.Invalid(p.Child("bindingRevision"), a.BindingRevision, "must be at least 1"))
	case b != nil && a.BindingRevision > b.Revision:
		errs = append(errs, field.Invalid(p.Child("bindingRevision"), a.BindingRevision, fmt.Sprintf("must not be above status.hostBinding.revision %d", b.Revision)))
	}
	return errs
}

// validateAuthorizationUpdate: an authorization is written only for the
// hostBinding the same object shows, so a delayed answer for an earlier
// binding never lands on a newer one. One written before stays valid to
// keep, or to remove, when the hostBinding moves on. Without a hostBinding it
// never goes back to an earlier revision's.
func validateAuthorizationUpdate(cur, old *VolumeAuthorization, b *HostBinding) field.ErrorList {
	p := field.NewPath("status", "authorization")
	switch {
	case cur == nil || apiequality.Semantic.DeepEqual(cur, old):
		return nil
	case b == nil:
		if old != nil && cur.BindingRevision < old.BindingRevision {
			return field.ErrorList{field.Invalid(p.Child("bindingRevision"), cur.BindingRevision, fmt.Sprintf("may not decrease below %d", old.BindingRevision))}
		}
	case cur.BindingRevision != b.Revision || cur.HostRef != b.HostRef:
		return field.ErrorList{field.Forbidden(p,
			fmt.Sprintf("is of binding revision %d on host %s (%s); the grant is bound at revision %d to host %s (%s)",
				cur.BindingRevision, cur.HostRef.Name, cur.HostRef.UID, b.Revision, b.HostRef.Name, b.HostRef.UID))}
	}
	return nil
}

func validateHostRef(ref HostReference, p *field.Path) field.ErrorList {
	errs := validateHostName(ref.Name, p.Child("name"))
	if ref.UID == "" {
		errs = append(errs, field.Required(p.Child("uid"), "the Host incarnation"))
	}
	return append(errs, validateGenerationName(ref.Generation, p.Child("generation"))...)
}
