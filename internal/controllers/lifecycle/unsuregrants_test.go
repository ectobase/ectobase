// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// A released epoch is cut off only once every host has said its last word of all that is
// left, and only for a volume that is still held: a word that comes after the volume was
// released changes nothing.
func TestUnsureGrants(t *testing.T) {
	now := metav1.Now()
	disk := func(reason string, change ...func(*runtimev1alpha1.VolumeAttachment)) client.Object {
		va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now, Finalizers: []string{storagev1alpha1.FinalizerVolumeProvider}}}
		va.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason}}
		for _, f := range change {
			f(va)
		}
		return va
	}
	const unsureOf, asked = runtimev1alpha1.ReasonReleaseUnsure, runtimev1alpha1.ReasonReleaseRequired
	released := func(va *runtimev1alpha1.VolumeAttachment) { va.Finalizers = nil }
	nic := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now, Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider}}}
	for name, tt := range map[string]struct {
		grants []client.Object
		want   bool
	}{
		"nothing left": {},
		"its disk":     {[]client.Object{disk(unsureOf)}, true},
		"both disks":   {[]client.Object{disk(unsureOf), disk(unsureOf)}, true},
		// The provider says the same of a live migration's source that it cut off (volumeprovider).
		"cut off at the handover, one disk is released": {[]client.Object{disk(unsureOf), disk(unsureOf, released)}, true},
		"its disk, the other one is clean":              {[]client.Object{disk(unsureOf), disk("", released)}, true},
		"a late word, released before":                  {[]client.Object{disk(unsureOf, released)}, false},
		"the other disk's host says nothing":            {[]client.Object{disk(unsureOf), disk(asked)}, false},
		"an interface is still held":                    {[]client.Object{disk(unsureOf), nic}, false},
		"it is not being deleted":                       {[]client.Object{disk(unsureOf, func(va *runtimev1alpha1.VolumeAttachment) { va.DeletionTimestamp = nil })}, false},
		"the grant of an assignment": {[]client.Object{disk(unsureOf, func(va *runtimev1alpha1.VolumeAttachment) {
			va.Spec.Delegation = &runtimev1alpha1.EpochDelegation{}
		})}, false},
	} {
		if got := unsure(tt.grants); got != tt.want {
			t.Errorf("%s: %t, want %t", name, got, tt.want)
		}
	}
}
