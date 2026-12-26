// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
)

var (
	// byOwner finds the grant copies that an instance controls, by its UID
	// (see controlledBy).
	byOwner = index.Index{Name: "hostscheduler/owner", Of: func(obj client.Object) []string {
		if c := metav1.GetControllerOfNoCopy(obj); c != nil && controlledBy(obj, c.UID) {
			return []string{string(c.UID)}
		}
		return nil
	}}
	// byInstanceName finds the volume grant copies that name an instance.
	byInstanceName = index.Index{Name: "hostscheduler/instance-name", Of: func(obj client.Object) []string {
		if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok {
			return []string{va.Spec.InstanceName}
		}
		return nil
	}}
	// noHost finds the instances that are placed on the cell, have no host
	// and are not being deleted.
	noHost = index.Index{Name: "hostscheduler/unbound", Of: func(obj client.Object) []string {
		if inst, ok := obj.(*runtimev1alpha1.MachineInstance); ok &&
			inst.Spec.CellRef != nil && inst.Spec.HostRef == nil && inst.DeletionTimestamp.IsZero() {
			return []string{"true"}
		}
		return nil
	}}
	// byEntry finds the records that have an entry of an instance, by its UID.
	byEntry = index.Index{Name: "hostscheduler/entry", Of: func(obj client.Object) []string {
		rec, ok := obj.(*runtimev1alpha1.HostAllocation)
		if !ok {
			return nil
		}
		var uids []string
		for _, e := range rec.Spec.Entries {
			uids = append(uids, string(e.InstanceUID))
		}
		return uids
	}}
)

// Indexes are what this package's controllers list by in their cache. A test that
// gives them a client without a cache needs them (indextest.Client).
var Indexes = []index.Index{index.MachineUID, index.Host, byOwner, byInstanceName, noHost, byEntry}

// addIndexes adds Indexes to the controllers' cache.
func addIndexes(cache client.FieldIndexer) error {
	for _, x := range []index.Index{index.MachineUID, index.Host, noHost} {
		if err := x.Add(cache, &runtimev1alpha1.MachineInstance{}); err != nil {
			return err
		}
	}
	if err := byOwner.Add(cache, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.VolumeAttachment{}); err != nil {
		return err
	}
	if err := byInstanceName.Add(cache, &runtimev1alpha1.VolumeAttachment{}); err != nil {
		return err
	}
	return byEntry.Add(cache, &runtimev1alpha1.HostAllocation{})
}
