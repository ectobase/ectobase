// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Store is a runtime store with the resource boundary for hypervisor
// requests. It embeds the concrete store, so the installer still finds every
// interface it supports; everyone but a hypervisor passes straight through.
type Store struct {
	*genericregistry.Store
	shortNames []string
	kind       Kind
	b          *Boundary
}

// ShortNames keeps the wrapped store's short names.
func (s *Store) ShortNames() []string { return s.shortNames }

// visible decides on obj for host; lookup is the owner read (memoized by List).
func (s *Store) visible(ctx context.Context, host string, obj runtime.Object, lookup OwnerLookup) (bool, error) {
	switch s.kind {
	case KindHost:
		return obj.(*runtimeapi.Host).Name == host, nil
	case KindMachineInstance:
		i := obj.(*runtimeapi.MachineInstance)
		cur, err := lookup(ctx, i.Namespace, i.Name)
		if err != nil || cur == nil {
			return false, err
		}
		return cur.UID == i.UID && InstanceVisible(cur, host), nil
	default:
		m, err := meta.Accessor(obj)
		if err != nil {
			return false, err
		}
		return GrantVisible(ctx, m, host, lookup)
	}
}

// requireSelector: a hypervisor's list or watch must select exactly its own
// objects; anything weaker is refused, not filtered (spec §4.5).
func (s *Store) requireSelector(host string, o *metainternalversion.ListOptions) error {
	if s.kind == KindHost {
		if o.FieldSelector != nil {
			if v, ok := o.FieldSelector.RequiresExactMatch("metadata.name"); ok && v == host {
				return nil
			}
		}
		return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host lists and watches only with fieldSelector metadata.name=%s", host))
	}
	if o.LabelSelector != nil {
		if v, ok := o.LabelSelector.RequiresExactMatch(runtimev1alpha1.LabelHost); ok && v == host {
			return nil
		}
	}
	return apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host lists and watches only with labelSelector %s=%s", runtimev1alpha1.LabelHost, host))
}

func (s *Store) Get(ctx context.Context, name string, opts *metav1.GetOptions) (runtime.Object, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.Get(ctx, name, opts)
	}
	fresh := *opts
	fresh.ResourceVersion = ""
	obj, err := s.Store.Get(ctx, name, &fresh)
	if err != nil {
		return nil, err
	}
	switch vis, err := s.visible(ctx, host, obj, s.b.instance); {
	case err != nil:
		return nil, apierrors.NewInternalError(fmt.Errorf("checking %s's binding: %w", name, err))
	case !vis:
		return nil, apierrors.NewNotFound(s.DefaultQualifiedResource, name)
	}
	return obj, nil
}

func (s *Store) List(ctx context.Context, opts *metainternalversion.ListOptions) (runtime.Object, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.List(ctx, opts)
	}
	if err := s.requireSelector(host, opts); err != nil {
		return nil, err
	}
	fresh := *opts
	if fresh.Continue == "" {
		fresh.ResourceVersion, fresh.ResourceVersionMatch = "", ""
	}
	list, err := s.Store.List(ctx, &fresh)
	if err != nil {
		return nil, err
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return nil, err
	}
	memo := map[string]*runtimeapi.MachineInstance{}
	lookup := func(ctx context.Context, ns, name string) (*runtimeapi.MachineInstance, error) {
		k := ns + "/" + name
		if i, ok := memo[k]; ok {
			return i, nil
		}
		i, err := s.b.instance(ctx, ns, name)
		if err == nil {
			memo[k] = i
		}
		return i, err
	}
	kept := items[:0]
	for _, it := range items {
		vis, err := s.visible(ctx, host, it, lookup)
		if err != nil {
			return nil, apierrors.NewInternalError(fmt.Errorf("checking a binding: %w", err))
		}
		if vis {
			kept = append(kept, it)
		}
	}
	return list, meta.SetList(list, kept)
}

func (s *Store) Watch(ctx context.Context, opts *metainternalversion.ListOptions) (watch.Interface, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.Watch(ctx, opts)
	}
	if err := s.requireSelector(host, opts); err != nil {
		return nil, err
	}
	if !s.b.Revocations.Synced() {
		return nil, apierrors.NewServiceUnavailable("the cell's authorization graph has not synced")
	}
	var resume *uint64
	initial := opts.SendInitialEvents != nil && *opts.SendInitialEvents
	if rv := opts.ResourceVersion; rv != "" && rv != "0" && !initial {
		n, err := storage.APIObjectVersioner{}.ParseResourceVersion(rv)
		if err != nil {
			return nil, apierrors.NewBadRequest(err.Error())
		}
		resume = &n
	}
	in, err := s.Store.Watch(ctx, opts)
	if err != nil {
		return nil, err
	}
	return newBoundedWatch(ctx, host, in, resume, s.b.Revocations, func(ctx context.Context, o runtime.Object) (bool, error) {
		return s.visible(ctx, host, o, s.b.instance)
	})
}

func (s *Store) Update(ctx context.Context, name string, objInfo rest.UpdatedObjectInfo, createValidation rest.ValidateObjectFunc,
	updateValidation rest.ValidateObjectUpdateFunc, forceAllowCreate bool, opts *metav1.UpdateOptions) (runtime.Object, bool, error) {
	host, ok := HostFrom(ctx)
	if !ok {
		return s.Store.Update(ctx, name, objInfo, createValidation, updateValidation, forceAllowCreate, opts)
	}
	guardCreate := func(ctx context.Context, obj runtime.Object) error {
		if s.kind != KindHost || obj.(*runtimeapi.Host).Name != host {
			// NotFound, as for an existing object out of scope: a create by
			// apply must not tell the host whether the name exists.
			return apierrors.NewNotFound(s.DefaultQualifiedResource, name)
		}
		return createValidation(ctx, obj)
	}
	guardUpdate := func(ctx context.Context, obj, old runtime.Object) error {
		// old passed guardedInfo; the new object must stay in scope. An
		// instance is judged on its own new binding: visible's lookup
		// would read the stored (old) one.
		if i, ok := obj.(*runtimeapi.MachineInstance); ok {
			if !InstanceVisible(i, host) {
				return apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("the change leaves host %s's scope", host))
			}
		} else if vis, err := s.visible(ctx, host, obj, s.b.instance); err != nil || !vis {
			return apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("the change leaves host %s's scope", host))
		}
		return updateValidation(ctx, obj, old)
	}
	info := &guardedInfo{UpdatedObjectInfo: objInfo, key: name, check: func(ctx context.Context, old runtime.Object) error {
		// old is the stored object inside GuaranteedUpdate: current, not cached.
		switch vis, err := s.visible(ctx, host, old, s.b.instance); {
		case err != nil:
			return apierrors.NewInternalError(fmt.Errorf("checking %s's binding: %w", name, err))
		case !vis:
			return apierrors.NewNotFound(s.DefaultQualifiedResource, name)
		}
		return nil
	}}
	return s.Store.Update(ctx, name, info, guardCreate, guardUpdate, forceAllowCreate, opts)
}

// guardedInfo checks the stored object before anything of the request is
// applied to it. The store applies a patch, checks the request's
// preconditions and compares resourceVersions before it runs the update
// validation, and each of those answers by the content of the stored object
// (a JSON patch "test" operation, a Conflict, a UID in a precondition
// error). So the scope check runs first, in UpdatedObject, and the
// preconditions are hidden from the store and checked after it.
type guardedInfo struct {
	rest.UpdatedObjectInfo
	key   string
	check func(ctx context.Context, old runtime.Object) error
}

// Preconditions hides the request's preconditions from the store, which
// would check them before UpdatedObject.
func (g *guardedInfo) Preconditions() *metav1.Preconditions { return nil }

func (g *guardedInfo) UpdatedObject(ctx context.Context, old runtime.Object) (runtime.Object, error) {
	if rvOf(old) != 0 { // 0: a create by apply or update; guardCreate decides
		if err := g.check(ctx, old); err != nil {
			return nil, err
		}
		if p := g.UpdatedObjectInfo.Preconditions(); p != nil {
			if err := (&storage.Preconditions{UID: p.UID, ResourceVersion: p.ResourceVersion}).Check(g.key, old); err != nil {
				return nil, err
			}
		}
	}
	return g.UpdatedObjectInfo.UpdatedObject(ctx, old)
}

func (s *Store) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc, opts *metav1.CreateOptions) (runtime.Object, error) {
	if host, ok := HostFrom(ctx); ok {
		if s.kind != KindHost || obj.(*runtimeapi.Host).Name != host {
			return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("a host creates only Host %s", host))
		}
	}
	return s.Store.Create(ctx, obj, createValidation, opts)
}

func (s *Store) Delete(ctx context.Context, name string, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions) (runtime.Object, bool, error) {
	if _, ok := HostFrom(ctx); ok {
		return nil, false, apierrors.NewForbidden(s.DefaultQualifiedResource, name, fmt.Errorf("hosts delete nothing"))
	}
	return s.Store.Delete(ctx, name, v, opts)
}

func (s *Store) DeleteCollection(ctx context.Context, v rest.ValidateObjectFunc, opts *metav1.DeleteOptions, lo *metainternalversion.ListOptions) (runtime.Object, error) {
	if _, ok := HostFrom(ctx); ok {
		return nil, apierrors.NewForbidden(s.DefaultQualifiedResource, "", fmt.Errorf("hosts delete nothing"))
	}
	return s.Store.DeleteCollection(ctx, v, opts, lo)
}
