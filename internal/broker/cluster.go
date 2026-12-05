// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// NewCentralCluster returns central, attached to a pool cluster's manager.
// Its cache holds only the runtime objects placed on the broker's pools, so
// the broker never sees, nor consumes memory for, other pools' instances.
// MachinePools and MachineClasses, which the capacity reporter reads and
// watches, are cached in full: they are few and cluster-scoped. The scheme
// must therefore hold the compute types.
func NewCentralCluster(cfg *rest.Config, scheme *runtime.Scheme, pools []string) (cluster.Cluster, error) {
	onPools, err := labels.NewRequirement(runtimev1alpha1.LabelPool, selection.In, pools)
	if err != nil {
		return nil, fmt.Errorf("selecting pools %v: %w", pools, err)
	}
	selector := labels.NewSelector().Add(*onPools)
	return cluster.New(cfg, func(o *cluster.Options) {
		o.Scheme = scheme
		o.Cache.ByObject = map[client.Object]cache.ByObject{
			&runtimev1alpha1.MachineInstance{}:   {Label: selector},
			&runtimev1alpha1.NetworkAttachment{}: {Label: selector},
			&runtimev1alpha1.VolumeAttachment{}:  {Label: selector},
		}
	})
}
