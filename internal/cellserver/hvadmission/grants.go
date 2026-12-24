// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"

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
	statements, err := hostStatements(host, old, cur)
	if err != nil {
		return err
	}
	want := func() runtime.Object {
		want := old.DeepCopy()
		want.Finalizers = cur.Finalizers
		for _, key := range statements {
			delete(want.Annotations, key)
			if text, ok := cur.Annotations[key]; ok {
				metav1.SetMetaDataAnnotation(&want.ObjectMeta, key, text)
			}
		}
		return want
	}
	paths := make([]fieldpath.Path, 0, len(statements))
	for _, key := range statements {
		paths = append(paths, fieldallow.Path("metadata", "annotations", key))
	}
	return finalizersOnly(old, cur, bound, want, paths...)
}

// hostStatements are the release statements (binding.Statements) that a host's
// write of a volume grant copy changes: it writes one, about its own binding, on
// a copy it holds, with or before the drop of its finalizer, and removes those
// nobody asks for any more. It takes no copy again that says that it let go.
func hostStatements(host string, old, cur *runtimeapi.VolumeAttachment) ([]string, error) {
	added, removed, err := binding.Statements(old, cur)
	if err != nil {
		return nil, err
	}
	b := old.Status.HostBinding
	switch {
	case len(added)+len(removed) > 0 && !binding.Holds(old):
		return nil, fmt.Errorf("a host says that it let go only of a grant copy it holds (finalizer %s)", runtimev1alpha1.FinalizerComputelet)
	case len(added) > 1 || len(added) == 1 && (b == nil || b.HostRef.Name != host || !b.HostRef.SameHost(grantHost(old)) || added[0] != runtimev1alpha1.ReleaseStatementKey(b.Revision)):
		return nil, errors.New("a host says that it let go only of its own binding (status.hostBinding)")
	case b != nil && b.HostRef.Name == host && old.Annotations[runtimev1alpha1.ReleaseStatementKey(b.Revision)] != "" && binding.Holds(cur) && !binding.Holds(old):
		return nil, errors.New("a host takes no grant copy again that it let go of")
	}
	return append(added, removed...), nil
}

// ownerReadFailed refuses a host's write whose grant owner could not be
// read (fail closed): 503 with Retry-After (B7.4b review, I3). The cause
// goes to the server's log: a host learns nothing internal from the answer.
func ownerReadFailed(host string, err error) error {
	return refusal.ReadFailed(fmt.Sprintf("the grant's owner (host %s's write)", host), err)
}
