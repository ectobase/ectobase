// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package apiservercmd

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/admission/providerprincipal"
)

// providerLookup is ProviderWrites' lookup through the loopback client:
// every read without a resourceVersion, from etcd, never a cache, so a
// replaced registration or a recreated provider object is seen at once.
type providerLookup struct{ cs versioned.Interface }

func (l providerLookup) VolumePool(ctx context.Context, name string) (*providerprincipal.Registration, error) {
	p, err := l.cs.StorageV1alpha1().VolumePools().Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	r := &providerprincipal.Registration{UID: p.UID}
	if ref := p.Spec.IdentityRef; ref != nil {
		r.Identity = &providerprincipal.Identity{Name: ref.Name, UID: ref.UID}
	}
	return r, nil
}

func (l providerLookup) NetworkPlugin(ctx context.Context, name string) (*providerprincipal.Registration, error) {
	p, err := l.cs.NetworkingV1alpha1().NetworkPlugins().Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, err
	}
	ref := p.Spec.IdentityRef
	return &providerprincipal.Registration{UID: p.UID, Identity: &providerprincipal.Identity{Name: ref.Name, UID: ref.UID}}, nil
}

// Obligations names a Fence that lists the provider as an enforcer, or a
// grant it serves: a VolumeAttachment labelled with the pool, a
// NetworkAttachment of the plugin. Withdrawals are rare, so the lists are
// whole.
func (l providerLookup) Obligations(ctx context.Context, kind runtimeapi.ProviderKind, name string) (string, error) {
	rt := l.cs.RuntimeV1alpha1()
	enforcer, selector := name, runtimev1alpha1.LabelProvider+"="+name
	if kind == runtimeapi.ProviderVolumePool {
		enforcer, selector = runtimev1alpha1.VolumePoolEnforcer(name), storagev1alpha1.LabelVolumePool+"="+name
	}
	fences, err := rt.Fences("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	for _, f := range fences.Items {
		for _, e := range f.Spec.Enforcers {
			if e == enforcer {
				return "the obligation of Fence " + f.Namespace + "/" + f.Name, nil
			}
		}
	}
	if kind == runtimeapi.ProviderVolumePool {
		grants, err := rt.VolumeAttachments("").List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 1})
		if err != nil {
			return "", err
		}
		if len(grants.Items) > 0 {
			return "the dependent grant " + grants.Items[0].Namespace + "/" + grants.Items[0].Name, nil
		}
		return "", nil
	}
	grants, err := rt.NetworkAttachments("").List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: 1})
	if err != nil {
		return "", err
	}
	if len(grants.Items) > 0 {
		return "the dependent grant " + grants.Items[0].Namespace + "/" + grants.Items[0].Name, nil
	}
	return "", nil
}
