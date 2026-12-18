// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lease

import (
	"fmt"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/storage"

	kitrest "go.opendefense.cloud/kit/apiserver/rest"
)

// Resource is the Lease's group resource.
var Resource = schema.GroupResource{Group: coordinationv1.GroupName, Resource: "leases"}

// prefixed scopes every Lease key under the group, as the kit does for its
// resources (kitrest.GroupScopedResourcePrefix).
type prefixed struct{ generic.RESTOptionsGetter }

func (p prefixed) GetRESTOptions(gr schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	o, err := p.RESTOptionsGetter.GetRESTOptions(gr, example)
	o.ResourcePrefix = kitrest.GroupScopedResourcePrefix(gr)
	return o, err
}

// NewStore returns the Lease storage.
func NewStore(scheme *runtime.Scheme, optsGetter generic.RESTOptionsGetter) (*genericregistry.Store, error) {
	s := newStrategy(scheme)
	store := &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &coordinationv1.Lease{} },
		NewListFunc:               func() runtime.Object { return &coordinationv1.LeaseList{} },
		DefaultQualifiedResource:  Resource,
		SingularQualifiedResource: schema.GroupResource{Group: coordinationv1.GroupName, Resource: "lease"},
		PredicateFunc: func(l labels.Selector, f fields.Selector) storage.SelectionPredicate {
			return storage.SelectionPredicate{Label: l, Field: f, GetAttrs: getAttrs}
		},
		CreateStrategy: s,
		UpdateStrategy: s,
		DeleteStrategy: s,
		TableConvertor: rest.NewDefaultTableConvertor(Resource),
	}
	if err := store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: prefixed{optsGetter}, AttrFunc: getAttrs}); err != nil {
		return nil, err
	}
	return store, nil
}

// APIGroup is the kit's API-group hook (Builder.WithAPIGroupFn) for
// coordination.k8s.io/v1 leases.
func APIGroup(scheme *runtime.Scheme, codecs serializer.CodecFactory, c *genericapiserver.CompletedConfig) genericapiserver.APIGroupInfo {
	store, err := NewStore(scheme, c.RESTOptionsGetter)
	if err != nil {
		panic(fmt.Errorf("the Lease storage: %w", err)) // as the kit's Resource does
	}
	info := genericapiserver.NewDefaultAPIGroupInfo(coordinationv1.GroupName, scheme, metav1.ParameterCodec, codecs)
	info.VersionedResourcesStorageMap[coordinationv1.SchemeGroupVersion.Version] = map[string]rest.Storage{Resource.Resource: store}
	return info
}
