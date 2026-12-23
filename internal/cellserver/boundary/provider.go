// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// providerFrom returns the provider of a provider's request.
func providerFrom(ctx context.Context) (policy.Provider, bool) {
	u, ok := genericapirequest.UserFrom(ctx)
	if !ok {
		return policy.Provider{}, false
	}
	p, ok, _ := policy.ProviderIdentity(u)
	return p, ok
}

// serves: a grant is p's only if it carries p's label and names p in its
// spec. Volume grants carry credentials, so a provider sees no other pool's.
// The authorizer pins a list's and a watch's label selector; a request by
// name is judged here, on the object. Nothing else the boundary covers is a
// provider's.
func serves(p policy.Provider, obj runtime.Object) bool {
	key, value := p.GrantLabel()
	switch g := obj.(type) {
	case *runtimeapi.VolumeAttachment:
		ref := g.Spec.StorageProviderRef
		return p.Kind == runtimeapi.ProviderVolumePool && g.Labels[key] == value && ref != nil && ref.Name == p.Name
	case *runtimeapi.NetworkAttachment:
		return p.Kind == runtimeapi.ProviderNetworkPlugin && g.Labels[key] == value && g.Spec.PluginName() == p.Name
	}
	return false
}

func (s *Store) providerGet(ctx context.Context, p policy.Provider, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	obj, err := s.Store.Get(ctx, name, opts)
	if err != nil {
		return nil, err
	}
	if !serves(p, obj) {
		return nil, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	return obj, nil
}

// providerUpdate checks the stored grant before anything of the request is
// applied to it (guardedInfo): the answer to a JSON patch "test" would
// otherwise tell a provider what another's grant holds.
func (s *Store) providerUpdate(ctx context.Context, p policy.Provider, name string, info rest.UpdatedObjectInfo,
	update rest.ValidateObjectUpdateFunc, forceAllowCreate bool, opts *metav1.UpdateOptions) (runtime.Object, bool, error) {
	absent := func() error { return apierrors.NewNotFound(s.DefaultQualifiedResource, name) }
	guarded := &guardedInfo{UpdatedObjectInfo: info, key: name, check: func(_ context.Context, old runtime.Object) error {
		if !serves(p, old) {
			return absent()
		}
		return nil
	}}
	// A create by apply answers as a grant that is not the provider's does.
	create := func(context.Context, runtime.Object) error { return absent() }
	return s.Store.Update(ctx, name, guarded, create, update, forceAllowCreate, opts)
}
