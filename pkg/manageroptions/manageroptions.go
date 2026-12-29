// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package manageroptions lets a controller-runtime manager wait for its API server while it
// runs, for the controllers of core and of the providers.
package manageroptions

import (
	"context"
	"net/http"

	certificatesv1 "k8s.io/api/certificates/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// Kinds are kinds of one version of an API group.
type Kinds struct {
	schema.GroupVersion
	// Namespaced and Cluster are the names of the kinds with and without a namespace.
	Namespaced, Cluster []string
}

// Core returns ectobase's kinds, those of central and those of a cell, and the kinds of
// Kubernetes that core's controllers cache. A test compares them with the API servers
// (test/alive).
func Core() []Kinds {
	return []Kinds{
		{GroupVersion: computev1alpha1.SchemeGroupVersion, Namespaced: []string{"Machine"}, Cluster: []string{"MachineClass", "ComputeCell"}},
		{GroupVersion: networkingv1alpha1.SchemeGroupVersion, Cluster: []string{"NetworkAttachmentClass", "NetworkPlugin"}},
		{GroupVersion: storagev1alpha1.SchemeGroupVersion, Namespaced: []string{"Volume"}, Cluster: []string{"VolumeClass", "VolumePool"}},
		{GroupVersion: runtimev1alpha1.SchemeGroupVersion, Namespaced: []string{"MachineInstance", "NetworkAttachment", "VolumeAttachment", "Fence"},
			Cluster: []string{"CellConfiguration", "CellIdentity", "Host", "HostAllocation", "HostProviderStatus", "RevokedHostCredential"}},
		{GroupVersion: coordinationv1.SchemeGroupVersion, Namespaced: []string{"Lease"}},
		{GroupVersion: corev1.SchemeGroupVersion, Namespaced: []string{"ConfigMap", "Secret"}},
		{GroupVersion: rbacv1.SchemeGroupVersion, Namespaced: []string{"Role", "RoleBinding"}},
		{GroupVersion: certificatesv1.SchemeGroupVersion, Cluster: []string{"CertificateSigningRequest"}},
	}
}

// WaitForServer returns o for a manager that is set up without its API server, and waits for it
// once it runs. A manager answers its probes only then. Otherwise it asks the server for its
// kinds while it is set up: for an index, and for a kind in its cache options. So while the
// server is away the kubelet restarts the controller, or the controller ends by itself.
// ctx is the context with which the manager will be started.
//
// It knows Core and more: a provider names the kinds of its own API that it indexes or has in
// its cache options. The server is asked only for a kind that is not among them.
func WaitForServer(ctx context.Context, o ctrl.Options, more ...Kinds) ctrl.Options {
	o.MapperProvider = func(cfg *rest.Config, c *http.Client) (meta.RESTMapper, error) {
		others, err := apiutil.NewDynamicRESTMapper(cfg, c) // it asks nothing before it is used
		if err != nil {
			return nil, err
		}
		return meta.FirstHitRESTMapper{MultiRESTMapper: meta.MultiRESTMapper{Static(append(Core(), more...)...), others}}, nil
	}
	newCache := o.NewCache
	if newCache == nil {
		newCache = cache.New
	}
	o.NewCache = func(cfg *rest.Config, opts cache.Options) (cache.Cache, error) {
		c, err := newCache(cfg, opts)
		return stoppable{Cache: c, stop: ctx}, err
	}
	return o
}

// stoppable is a cache whose manager ends with stop, also before the cache has synced. In
// controller-runtime 0.25.3 Start otherwise waits on until it has, without a pause
// (runnableGroup.Start). Nothing uses the cache any more then.
type stoppable struct {
	cache.Cache
	stop context.Context //nolint:containedctx // the cache gets no other sign of the end
}

func (c stoppable) WaitForCacheSync(ctx context.Context) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.stop, cancel)()
	return c.Cache.WaitForCacheSync(ctx) || c.stop.Err() != nil
}

// Static returns a mapper that knows only kinds, for a test that compares them with a
// server.
func Static(kinds ...Kinds) meta.RESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	for _, k := range kinds {
		for _, name := range k.Namespaced {
			m.Add(k.WithKind(name), meta.RESTScopeNamespace)
		}
		for _, name := range k.Cluster {
			m.Add(k.WithKind(name), meta.RESTScopeRoot)
		}
	}
	return m
}
