// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
)

// The Machines that an event of another object is for.
var (
	byVolume = ofMachines("instance/volume", func(m *computev1alpha1.Machine) []string {
		var names []string
		for _, v := range m.Spec.Volumes {
			names = append(names, v.VolumeRef.Name)
		}
		return names
	})
	byClass = ofMachines("instance/class", func(m *computev1alpha1.Machine) []string {
		return []string{m.Spec.MachineClassRef.Name}
	})
	byNetworkClass = ofMachines("instance/network-class", func(m *computev1alpha1.Machine) []string {
		var names []string
		for _, i := range m.Spec.Interfaces {
			names = append(names, i.Attachment.ClassName)
		}
		return names
	})
	awaitingProvider = ofMachines("instance/awaits-provider", func(m *computev1alpha1.Machine) []string {
		if awaitsProvider(m) {
			return []string{"true"}
		}
		return nil
	})
)

func ofMachines(name string, of func(*computev1alpha1.Machine) []string) index.Index {
	return index.Index{Name: name, Of: func(obj client.Object) []string {
		if m, ok := obj.(*computev1alpha1.Machine); ok {
			return of(m)
		}
		return nil
	}}
}

// addIndexes adds what the controller lists by to its cache.
func addIndexes(cache client.FieldIndexer) error {
	for _, x := range []index.Index{byVolume, byClass, byNetworkClass, awaitingProvider} {
		if err := x.Add(cache, &computev1alpha1.Machine{}); err != nil {
			return err
		}
	}
	if err := index.VolumeHolder.Add(cache, &storagev1alpha1.Volume{}); err != nil {
		return err
	}
	if err := index.Provider.Add(cache, &runtimev1alpha1.HostProviderStatus{}); err != nil {
		return err
	}
	if err := index.Machine.Add(cache, &runtimev1alpha1.MachineInstance{}); err != nil {
		return err
	}
	return index.MachineUID.Add(cache, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{})
}

// machines are requests for the Machines that opts select in the cache.
func (r *Reconciler) machines(ctx context.Context, opts ...client.ListOption) []reconcile.Request {
	list := &computev1alpha1.MachineList{}
	if err := r.List(ctx, list, opts...); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}
	return reqs
}
