// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// grantOwner returns grant's controller instance as stored, read afresh
// (Options.Owner), if it is the instance named by the controller reference,
// with that UID; nil otherwise. A read error fails closed.
func (p *Plugin) grantOwner(ctx context.Context, grant metav1.Object) (*runtimeapi.MachineInstance, error) {
	ref := metav1.GetControllerOfNoCopy(grant)
	if ref == nil || ref.Kind != "MachineInstance" || ref.APIVersion != runtimev1alpha1.SchemeGroupVersion.String() {
		return nil, nil
	}
	inst, err := p.o.Owner(ctx, grant.GetNamespace(), ref.Name)
	if err != nil || inst == nil || inst.UID != ref.UID {
		return nil, err
	}
	return inst, nil
}

// grantBound reports whether grant's owner is bound to host in state Bound.
func (p *Plugin) grantBound(ctx context.Context, host string, grant metav1.Object) (bool, error) {
	inst, err := p.grantOwner(ctx, grant)
	if err != nil || inst == nil {
		return false, err
	}
	f := binding.OfInternal(inst, false)
	return f.Host == host && f.State() == binding.Bound, nil
}

func (p *Plugin) networkAttachment(ctx context.Context, host string, a admission.Attributes, cur *runtimeapi.NetworkAttachment) error {
	old, _ := a.GetOldObject().(*runtimeapi.NetworkAttachment)
	if old == nil {
		return errors.New("hosts create no grants")
	}
	switch a.GetSubresource() {
	case "":
		bound, err := p.grantBound(ctx, host, old)
		if err != nil {
			return ownerReadFailed(host, err)
		}
		return finalizersOnly(old, cur, bound, func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	case "status":
		owner, err := p.grantOwner(ctx, old)
		switch {
		case err != nil:
			return ownerReadFailed(host, err)
		case owner == nil || owner.Spec.HostRef == nil || owner.Spec.HostRef.Name != host:
			return fmt.Errorf("host %s binds only grants whose owner is bound to it", host)
		}
		if !apiequality.Semantic.DeepEqual(old.Status.Binding, cur.Status.Binding) &&
			(cur.Status.Binding == nil || cur.Status.Binding.Epoch != old.Spec.Epoch) {
			return fmt.Errorf("a network binding carries the grant's epoch %d", old.Spec.Epoch)
		}
		want := old.DeepCopy()
		want.Status.Binding = cur.Status.Binding
		if !fieldallow.SameAfter(want, cur) {
			return errors.New("a host writes only status.binding of a network grant")
		}
		return ownership(old, cur, []fieldpath.Path{fieldallow.Path("status", "binding")})
	}
	return fmt.Errorf("hosts write no networkattachments/%s", a.GetSubresource())
}

func (p *Plugin) volumeAttachment(ctx context.Context, host string, a admission.Attributes, cur *runtimeapi.VolumeAttachment) error {
	old, _ := a.GetOldObject().(*runtimeapi.VolumeAttachment)
	if old == nil {
		return errors.New("hosts create no grants")
	}
	if a.GetSubresource() != "" {
		return errors.New("hosts never write a volume grant's status: it carries connection credentials")
	}
	bound, err := p.grantBound(ctx, host, old)
	if err != nil {
		return ownerReadFailed(host, err)
	}
	released, err := holderReleased(old, cur)
	if err != nil {
		return err
	}
	if !released {
		return finalizersOnly(old, cur, bound, func() runtime.Object {
			want := old.DeepCopy()
			want.Finalizers = cur.Finalizers
			return want
		})
	}
	if f, ok := fieldallow.Twice(cur.Finalizers); ok {
		return fmt.Errorf("finalizer %s given twice", f)
	}
	want := old.DeepCopy()
	want.Finalizers = cur.Finalizers
	want.Annotations = maps.Clone(old.Annotations)
	if want.Annotations == nil {
		want.Annotations = map[string]string{}
	}
	want.Annotations[runtimev1alpha1.AnnotationHolderReleased] = "true"
	if !fieldallow.SameAfter(want, cur) {
		return fmt.Errorf("a host records %s only as it drops the finalizer %s, and changes nothing else", runtimev1alpha1.AnnotationHolderReleased, runtimev1alpha1.FinalizerComputelet)
	}
	return ownership(old, cur, []fieldpath.Path{fieldallow.FinalizerPath(runtimev1alpha1.FinalizerComputelet),
		fieldallow.Path("metadata", "annotations", runtimev1alpha1.AnnotationHolderReleased)})
}

// holderReleased judges a host's write of AnnotationHolderReleased on a
// volume grant copy, and reports whether the write records it: set to
// "true" only in the write that drops the computelet's finalizer (the
// holder's last word on the copy), never changed or removed afterwards,
// and no finalizer of the computelet's is added to a copy that carries it
// (no holder takes a released copy again).
func holderReleased(old, cur *runtimeapi.VolumeAttachment) (bool, error) {
	was, is := old.Annotations[runtimev1alpha1.AnnotationHolderReleased], cur.Annotations[runtimev1alpha1.AnnotationHolderReleased]
	added, ok := fieldallow.OnlyFinalizer(old.Finalizers, cur.Finalizers, runtimev1alpha1.FinalizerComputelet)
	switch {
	case was != "" && is != was:
		return false, fmt.Errorf("%s does not change once recorded", runtimev1alpha1.AnnotationHolderReleased)
	case was != "" && added:
		return false, fmt.Errorf("a host acquires no grant copy whose holder released it (%s)", runtimev1alpha1.AnnotationHolderReleased)
	case was != "" || is == "":
		return false, nil
	case is != "true":
		return false, fmt.Errorf("%s is recorded as \"true\"", runtimev1alpha1.AnnotationHolderReleased)
	case !ok || !slices.Contains(old.Finalizers, runtimev1alpha1.FinalizerComputelet) || slices.Contains(cur.Finalizers, runtimev1alpha1.FinalizerComputelet):
		return false, fmt.Errorf("a host records %s only in the write that drops its finalizer %s", runtimev1alpha1.AnnotationHolderReleased, runtimev1alpha1.FinalizerComputelet)
	}
	return true, nil
}

// ownerReadFailed refuses a host's write whose grant owner could not be
// read (fail closed): 503 with Retry-After (B7.4b review, I3). The cause
// goes to the server's log: a host learns nothing internal from the answer.
func ownerReadFailed(host string, err error) error {
	return refusal.ReadFailed(fmt.Sprintf("the grant's owner (host %s's write)", host), err)
}
