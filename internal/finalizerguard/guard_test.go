// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package finalizerguard

import (
	"context"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ectobase/ectobase/internal/cellserver/lease"
)

const held = "test.ectobase.dev/held"

// etcd gives the storage options of a store in etcd, with the watch cache or without.
// meanwhile runs in every delete, between the registry's read and the storage's.
type etcd struct {
	config    *storagebackend.Config
	cached    bool
	meanwhile *func()
}

func (e etcd) GetRESTOptions(resource schema.GroupResource, _ runtime.Object) (generic.RESTOptions, error) {
	next := generic.StorageDecorator(generic.UndecoratedStorage)
	if e.cached {
		next = genericregistry.StorageWithCacher()
	}
	return generic.RESTOptions{
		StorageConfig: e.config.ForResource(resource), DeleteCollectionWorkers: 1, EnableGarbageCollection: true,
		Decorator: func(config *storagebackend.ConfigForResource, prefix string, key func(runtime.Object) (string, error),
			newFunc, newListFunc func() runtime.Object, attrs storage.AttrFunc, trigger storage.IndexerFuncs, indexers *cache.Indexers,
		) (storage.Interface, factory.DestroyFunc, error) {
			s, destroy, err := next(config, prefix, key, newFunc, newListFunc, attrs, trigger, indexers)
			return interrupted{s, e.meanwhile}, destroy, err
		},
	}, nil
}

type interrupted struct {
	storage.Interface
	meanwhile *func()
}

func (s interrupted) Delete(ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validate storage.ValidateObjectFunc, cached runtime.Object, opts storage.DeleteOptions,
) error {
	if f := *s.meanwhile; f != nil {
		*s.meanwhile = nil
		f()
	}
	return s.Interface.Delete(ctx, key, out, preconditions, validate, cached, opts)
}

func TestAnObjectThatGotAFinalizerStays(t *testing.T) {
	server := &envtest.Etcd{}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	scheme := runtime.NewScheme()
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	metav1.AddToGroupVersion(scheme, schema.GroupVersion{Version: "v1"})
	codecs := serializer.NewCodecFactory(scheme)
	info, _ := runtime.SerializerInfoForMediaType(codecs.SupportedMediaTypes(), runtime.ContentTypeJSON)
	gv := coordinationv1.SchemeGroupVersion
	ctx := genericapirequest.WithNamespace(context.Background(), "t")
	background := metav1.DeletePropagationBackground

	for _, cached := range []bool{false, true} {
		name := map[bool]string{false: "etcd", true: "watch cache"}[cached]
		t.Run(name, func(t *testing.T) {
			config := storagebackend.NewDefaultConfig("/"+name, codecs.CodecForVersions(info.Serializer, codecs.UniversalDeserializer(), gv, gv))
			config.Transport.ServerList = []string{server.URL.String()}
			var meanwhile func()
			store, err := lease.NewStore(scheme, Options(etcd{config, cached, &meanwhile}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Destroy)

			create := func(t *testing.T, name string, finalizers ...string) {
				t.Helper()
				l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: name, Finalizers: finalizers}}
				if _, err := store.Create(ctx, l, rest.ValidateAllObjectFunc, &metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			finalizers := func(t *testing.T, name string, want ...string) {
				t.Helper()
				obj, err := store.Get(ctx, name, &metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				l := obj.(*coordinationv1.Lease).DeepCopy()
				l.Finalizers = want
				if _, _, err := store.Update(ctx, name, rest.DefaultUpdatedObjectInfo(l), rest.ValidateAllObjectFunc, rest.ValidateAllObjectUpdateFunc, false, &metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			remove := func(name string, opts *metav1.DeleteOptions) error {
				_, _, err := store.Delete(ctx, name, rest.ValidateAllObjectFunc, opts)
				return err
			}
			// stays: name is there with its finalizer, and a repeated delete waits for it.
			stays := func(t *testing.T, name string) {
				t.Helper()
				if err := remove(name, &metav1.DeleteOptions{}); err != nil {
					t.Fatalf("the repeated delete: %v", err)
				}
				obj, err := store.Get(ctx, name, &metav1.GetOptions{})
				if err != nil {
					t.Fatalf("the object is gone: %v", err)
				}
				if l := obj.(*coordinationv1.Lease); l.DeletionTimestamp == nil || len(l.Finalizers) != 1 {
					t.Fatalf("deleted %v, finalizers %v", l.DeletionTimestamp, l.Finalizers)
				}
				finalizers(t, name) // the last one goes, and the object with it
				if _, err := store.Get(ctx, name, &metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("without a finalizer it answers %v", err)
				}
			}

			t.Run("delete", func(t *testing.T) {
				create(t, "one")
				meanwhile = func() { finalizers(t, "one", held) }
				if err := remove("one", &metav1.DeleteOptions{}); !apierrors.IsConflict(err) {
					t.Fatalf("the delete answers %v, want a conflict", err)
				}
				stays(t, "one")
			})
			t.Run("delete of a collection", func(t *testing.T) {
				create(t, "listed")
				meanwhile = func() { finalizers(t, "listed", held) }
				if _, err := store.DeleteCollection(ctx, rest.ValidateAllObjectFunc, &metav1.DeleteOptions{}, &metainternalversion.ListOptions{}); !apierrors.IsConflict(err) {
					t.Fatalf("the delete answers %v, want a conflict", err)
				}
				stays(t, "listed")
			})
			t.Run("another write does not stop the delete", func(t *testing.T) {
				create(t, "written")
				meanwhile = func() {
					obj, _ := store.Get(ctx, "written", &metav1.GetOptions{})
					l := obj.(*coordinationv1.Lease).DeepCopy()
					l.Labels = map[string]string{"a": "b"}
					if _, _, err := store.Update(ctx, "written", rest.DefaultUpdatedObjectInfo(l), rest.ValidateAllObjectFunc, rest.ValidateAllObjectUpdateFunc, false, &metav1.UpdateOptions{}); err != nil {
						t.Error(err)
					}
				}
				if err := remove("written", &metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Get(ctx, "written", &metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("the object answers %v", err)
				}
			})
			t.Run("dry run", func(t *testing.T) {
				create(t, "dry")
				if err := remove("dry", &metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Get(ctx, "dry", &metav1.GetOptions{}); err != nil {
					t.Fatal(err)
				}
			})
			t.Run("the finalizers of a delete itself hold nothing", func(t *testing.T) {
				create(t, "orphan", metav1.FinalizerOrphanDependents)
				if err := remove("orphan", &metav1.DeleteOptions{PropagationPolicy: &background}); err != nil {
					t.Fatal(err)
				}
				if _, err := store.Get(ctx, "orphan", &metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Fatalf("the object answers %v", err)
				}
			})
		})
	}
}
