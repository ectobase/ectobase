// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package apiservercmd

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"go.opendefense.cloud/kit/apiserver"
	"go.opendefense.cloud/kit/apiserver/resource"
	kitrest "go.opendefense.cloud/kit/apiserver/rest"
)

// dropCreateStatus is a storage decorator: a kind with a status subresource is
// created without the status that the request carries, as Kubernetes does it for its
// own kinds, so that a saved manifest can be created again. It holds for every
// create of the main resource, by server-side apply too. The status subresource
// creates nothing: an apply to it of an object that does not exist answers NotFound.
//
// It changes the kit's stores in place, before another decorator wraps them.
func dropCreateStatus(scheme *runtime.Scheme) apiserver.StorageDecorator {
	return func(group, path string, s rest.Storage) (rest.Storage, error) {
		_, sub, _ := strings.Cut(path, "/")
		if p, ok := s.(interface{ New() runtime.Object }); !ok {
			return s, nil
		} else if _, ok := p.New().(resource.ObjectWithStatusSubResource); !ok {
			return s, nil
		}
		store := kitrest.Unwrap(s)
		switch sub {
		case "":
			store.CreateStrategy = withoutStatus{store.CreateStrategy}
			// The field manager records no owner of a status that is dropped.
			reset := kitrest.ResetFields{}
			for _, gv := range scheme.PrioritizedVersionsForGroup(group) {
				reset[fieldpath.APIVersion(gv.String())] = fieldpath.NewSet(fieldpath.MakePathOrDie("status"))
			}
			store.ResetFieldsStrategy = reset
		case "status":
			store.BeginCreate = func(_ context.Context, obj runtime.Object, _ *metav1.CreateOptions) (genericregistry.FinishFunc, error) {
				return nil, errors.NewNotFound(store.DefaultQualifiedResource, obj.(resource.Object).GetObjectMeta().Name)
			}
		}
		return s, nil
	}
}

// withoutStatus empties the status before the kind's own PrepareForCreate, which
// may set one.
type withoutStatus struct{ rest.RESTCreateStrategy }

func (s withoutStatus) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	obj.(resource.Object).New().(resource.ObjectWithStatusSubResource).CopyStatusTo(obj)
	s.RESTCreateStrategy.PrepareForCreate(ctx, obj)
}
