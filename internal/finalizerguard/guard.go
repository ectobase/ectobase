// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package finalizerguard keeps an apiserver from deleting an object that got a
// finalizer in the same moment.
//
// The registry's delete reads the object, and removes it at once if it has no
// finalizer. A write that comes in between makes the storage try again with the new
// object, but not look at its finalizers again. A finalizer that was accepted then held
// nothing: what its owner made for the object was never released.
package finalizerguard

import (
	"context"
	"errors"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
)

// Options returns g with every storage guarded: it removes no object that has a
// finalizer and is not being deleted, and answers a conflict. The delete, repeated,
// finds the finalizer and waits for it. The registry removes orphan and
// foregroundDeletion, a delete's own finalizers, in the same step; they hold nothing here.
func Options(g generic.RESTOptionsGetter) generic.RESTOptionsGetter { return options{g} }

type options struct{ generic.RESTOptionsGetter }

func (g options) GetRESTOptions(resource schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	o, err := g.RESTOptionsGetter.GetRESTOptions(resource, example)
	if err != nil {
		return o, err
	}
	next := o.Decorator
	o.Decorator = func(config *storagebackend.ConfigForResource, prefix string, key func(runtime.Object) (string, error),
		newFunc, newListFunc func() runtime.Object, attrs storage.AttrFunc, trigger storage.IndexerFuncs, indexers *cache.Indexers,
	) (storage.Interface, factory.DestroyFunc, error) {
		s, destroy, err := next(config, prefix, key, newFunc, newListFunc, attrs, trigger, indexers)
		if err != nil {
			return s, destroy, err
		}
		return guarded{Interface: s, resource: resource}, destroy, nil
	}
	return o, nil
}

type guarded struct {
	storage.Interface
	resource schema.GroupResource
}

// Delete has validate, which the storage calls with the object it is about to remove,
// also when it tries again, check the finalizers too.
func (s guarded) Delete(ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validate storage.ValidateObjectFunc, cached runtime.Object, opts storage.DeleteOptions,
) error {
	if opts.ExpectTransformOrDecodeError {
		// The unsafe deletion of an object that cannot be read.
		return s.Interface.Delete(ctx, key, out, preconditions, validate, cached, opts)
	}
	return s.Interface.Delete(ctx, key, out, preconditions, func(ctx context.Context, obj runtime.Object) error {
		m, err := meta.Accessor(obj)
		if err != nil {
			return err
		}
		if m.GetDeletionTimestamp() == nil && slices.ContainsFunc(m.GetFinalizers(), holds) {
			return apierrors.NewConflict(s.resource, m.GetName(), errors.New("it got a finalizer meanwhile; delete it again"))
		}
		return validate(ctx, obj)
	}, cached, opts)
}

func holds(finalizer string) bool {
	return finalizer != metav1.FinalizerOrphanDependents && finalizer != metav1.FinalizerDeleteDependents
}
