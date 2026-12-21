// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CentralCacheOptions scopes the central cache to cell and its pool, by
// the selectors central's authorizer accepts from the cell's principal
// (spec §3.4; plan A D-A10): its ComputeCell and its MachinePool by
// metadata.name, the runtime objects placed on its pool by the pool label
// (Equals, never "in"). MachineClasses, which every cell reads, are cached
// in full; the broker caches nothing else.
func CentralCacheOptions(cell, pool string) cache.Options {
	onPool := labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelPool: pool})
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&computev1alpha1.ComputeCell{}:        {Field: fields.OneTermEqualSelector("metadata.name", cell)},
		&computev1alpha1.MachinePool{}:        {Field: fields.OneTermEqualSelector("metadata.name", pool)},
		&runtimev1alpha1.MachineInstance{}:    {Label: onPool},
		&runtimev1alpha1.NetworkAttachment{}:  {Label: onPool},
		&runtimev1alpha1.VolumeAttachment{}:   {Label: onPool},
		&runtimev1alpha1.HostProviderStatus{}: {Label: onPool},
	}}
}

// NewCentralCluster returns central, attached to a cell's manager, its
// cache scoped by CentralCacheOptions: the broker never sees, nor consumes
// memory for, other cells' objects, and asks central for nothing its
// principal may not read. The scheme must hold the compute types.
func NewCentralCluster(cfg *rest.Config, scheme *runtime.Scheme, cell, pool string) (cluster.Cluster, error) {
	return cluster.New(cfg, func(o *cluster.Options) {
		o.Scheme = scheme
		o.Cache = CentralCacheOptions(cell, pool)
	})
}

// AttachCentral returns central for NewCentralCluster once central serves
// the API groups its cache needs (runtime.ectobase.dev and
// compute.ectobase.dev), and an error naming the first one it does not
// serve otherwise. NewCentralCluster takes no context and can hang on a
// partitioned connection, so a discovery probe on a copy of cfg bounded by
// probeTimeout goes first; cfg itself gets no timeout, which would cut the
// cache's watches. It is a CentralAttacher's Attach.
func AttachCentral(cfg *rest.Config, scheme *runtime.Scheme, cell, pool string, probeTimeout time.Duration) (cluster.Cluster, error) {
	probe := rest.CopyConfig(cfg)
	probe.Timeout = probeTimeout
	dc, err := discovery.NewDiscoveryClientForConfig(probe)
	if err != nil {
		return nil, err
	}
	for _, gv := range []schema.GroupVersion{runtimev1alpha1.SchemeGroupVersion, computev1alpha1.SchemeGroupVersion} {
		if _, err := dc.ServerResourcesForGroupVersion(gv.String()); err != nil {
			return nil, fmt.Errorf("central does not serve %s yet: %w", gv, err)
		}
	}
	return NewCentralCluster(cfg, scheme, cell, pool)
}
