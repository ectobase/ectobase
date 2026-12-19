// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
)

// bindingTransitions keeps, for every writer (the broker, the host
// scheduler, other controllers and admins), the invariant the hypervisor
// watch boundary's revocations rest on (plan B, Deviations, Phase 4): every
// loss of a host's visibility of an object is an unbind, which revokes.
// It holds only while
//   - I1: a grant copy's host label is set to h only while its controller
//     owner, read afresh by UID, is bound to h in state Bound (on a create
//     as on an update, so a stale leader's label apply onto an unbound or
//     rebound owner is refused);
//   - I3: an instance's spec.hostRef changes from unset to a host or from a
//     host to unset, never from one host to another (a rebind is an unbind,
//     which revokes, then a bind); a grant copy's host label likewise;
//   - an instance's host label always names its spec.hostRef (a write that
//     makes them differ is refused), and an instance is created bound only
//     by the host scheduler (FieldManagerHostScheduler): placement is the
//     cell's, never a replica's;
//   - I4: a grant copy that carries a host label keeps its controller owner
//     reference (API version, kind, name and UID): the label was set for that owner's binding;
//   - the binding does not change while Bound or Releasing (cell-apiserver
//     spec §4.4): an instance that carries the computelet's finalizer keeps
//     its spec.hostRef, and a grant copy that carries it keeps its host
//     label (a label is never removed while a computelet finalizer is
//     present), so a copy mid-cleanup stays its host's. Only the hold's
//     release (its host's, or the cell controller manager's forced release
//     for a deleted Host) lets them change. Judged on the object itself, as
//     stored: no read. A bind of an unbound copy, or a label set on an
//     unlabelled one, is I1's and I3's.
func (p *Plugin) bindingTransitions(ctx context.Context, a admission.Attributes) error {
	op := a.GetOperation()
	if op != admission.Create && op != admission.Update {
		return nil
	}
	switch cur := a.GetObject().(type) {
	case *runtimeapi.MachineInstance:
		var old *runtimeapi.MachineInstance
		if op == admission.Update {
			if old, _ = a.GetOldObject().(*runtimeapi.MachineInstance); old == nil {
				return nil
			}
		}
		return instanceTransition(a, old, cur)
	case *runtimeapi.NetworkAttachment:
		var old *runtimeapi.NetworkAttachment
		if op == admission.Update {
			if old, _ = a.GetOldObject().(*runtimeapi.NetworkAttachment); old == nil {
				return nil
			}
			if err := grantTransition(old, cur); err != nil {
				return err
			}
			return p.grantLabel(ctx, old, cur)
		}
		return p.grantLabel(ctx, nil, cur)
	case *runtimeapi.VolumeAttachment:
		var old *runtimeapi.VolumeAttachment
		if op == admission.Update {
			if old, _ = a.GetOldObject().(*runtimeapi.VolumeAttachment); old == nil {
				return nil
			}
			if err := grantTransition(old, cur); err != nil {
				return err
			}
			return p.grantLabel(ctx, old, cur)
		}
		return p.grantLabel(ctx, nil, cur)
	}
	return nil
}

// instanceTransition: I3 for spec.hostRef, with the Host incarnation (name
// and UID) as one value, the host label naming it, and a bound create only
// by the host scheduler. old is nil for a create.
func instanceTransition(a admission.Attributes, old, cur *runtimeapi.MachineInstance) error {
	to, label := hostRefOf(cur), cur.Labels[runtimev1alpha1.LabelHost]
	if old == nil {
		if (to.Name != "" || label != "") && fieldManager(a) != runtimev1alpha1.FieldManagerHostScheduler {
			return fmt.Errorf("an instance is created bound (spec.hostRef or the %s label) only by the host scheduler", runtimev1alpha1.LabelHost)
		}
	} else if from := hostRefOf(old); from.Name != "" && from != to {
		if binding.Holds(old) {
			return fmt.Errorf("spec.hostRef stays host %s (%s) while the instance carries the finalizer %s: its host releases it first",
				from.Name, from.UID, runtimev1alpha1.FinalizerComputelet)
		}
		if to.Name != "" {
			return fmt.Errorf("spec.hostRef moves from host %s (%s) to host %s (%s): unbind first", from.Name, from.UID, to.Name, to.UID)
		}
	}
	// A write that leaves the label and hostRef as they were (a status
	// write, a finalizer) is not this rule's to refuse.
	changed := old == nil || hostRefOf(old) != to || old.Labels[runtimev1alpha1.LabelHost] != label
	if changed && label != to.Name {
		return fmt.Errorf("the %s label (%q) must name spec.hostRef (%q)", runtimev1alpha1.LabelHost, label, to.Name)
	}
	return nil
}

// fieldManager is the field manager a create names.
func fieldManager(a admission.Attributes) string {
	if o, ok := a.GetOperationOptions().(*metav1.CreateOptions); ok {
		return o.FieldManager
	}
	return ""
}

// grantTransition: I3 and I4 for a grant copy, with its host label and its
// host-uid annotation (the Host incarnation) as one value: set and removed
// together, never changed while set.
func grantTransition(old, cur metav1.Object) error {
	from, to := grantHost(old), grantHost(cur)
	if from != to && (to.Name == "") != (to.UID == "") {
		return fmt.Errorf("the %s label and the %s annotation are set and removed together", runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID)
	}
	if from.Name != "" && from != to && binding.Holds(old) {
		return fmt.Errorf("the host label stays host %s (%s) while the grant copy carries the finalizer %s: its host releases it first",
			from.Name, from.UID, runtimev1alpha1.FinalizerComputelet)
	}
	if from.Name != "" && to.Name != "" && from != to {
		return fmt.Errorf("the host label moves from host %s (%s) to host %s (%s): remove it first", from.Name, from.UID, to.Name, to.UID)
	}
	if from.Name == "" {
		return nil
	}
	if controller(old) != controller(cur) {
		return errors.New("a grant copy with a host label keeps its controller owner reference")
	}
	return nil
}

// grantLabel: I1. A grant copy's host label and host-uid annotation are set
// to the incarnation {h, u} (on a create, or an update that adds them) only
// while its controller owner, read afresh by UID (Options.Owner, on every
// validation), is bound to {h, u} in state Bound. old is nil for a create.
func (p *Plugin) grantLabel(ctx context.Context, old, cur metav1.Object) error {
	to := grantHost(cur)
	if to.Name == "" || (old != nil && grantHost(old) == to) {
		return nil
	}
	if to.UID == "" {
		return fmt.Errorf("the %s label is set only with the %s annotation", runtimev1alpha1.LabelHost, runtimev1alpha1.AnnotationHostUID)
	}
	owner, err := p.grantOwner(ctx, cur)
	if err != nil {
		return fmt.Errorf("reading the grant copy's owner: %w", err)
	}
	if owner == nil {
		return fmt.Errorf("the %s label is set only on a grant copy whose controller owner instance exists", runtimev1alpha1.LabelHost)
	}
	if f := binding.OfInternal(owner, false); f.Host != to.Name || f.HostUID != to.UID || f.State() != binding.Bound {
		return fmt.Errorf("the %s label is set to %s (%s) only while the grant copy's owner is bound to that Host incarnation",
			runtimev1alpha1.LabelHost, to.Name, to.UID)
	}
	return nil
}

// hostRefOf is i's spec.hostRef; the zero reference when unbound.
func hostRefOf(i *runtimeapi.MachineInstance) runtimeapi.HostReference {
	if i.Spec.HostRef == nil {
		return runtimeapi.HostReference{}
	}
	return *i.Spec.HostRef
}

// grantHost is the Host incarnation a grant copy's host label and host-uid
// annotation name.
func grantHost(g metav1.Object) runtimeapi.HostReference {
	return runtimeapi.HostReference{Name: g.GetLabels()[runtimev1alpha1.LabelHost],
		UID: types.UID(g.GetAnnotations()[runtimev1alpha1.AnnotationHostUID])}
}

// controller is o's controller reference as the boundary reads it: the
// owner's API version, kind, name and UID (GrantVisible checks each).
func controller(o metav1.Object) metav1.OwnerReference {
	if c := metav1.GetControllerOfNoCopy(o); c != nil {
		return metav1.OwnerReference{APIVersion: c.APIVersion, Kind: c.Kind, Name: c.Name, UID: c.UID}
	}
	return metav1.OwnerReference{}
}
