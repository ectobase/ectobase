// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider_test

import (
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

// A volume grant may be held from two hosts only when its class allows it
// AND its pool's VolumeRuntime implements the writer handoff (design §4.24):
// policy can only take live migration away, never add it.
func TestLiveMigration(t *testing.T) {
	class := func(live bool) *storagev1alpha1.VolumeClass {
		return &storagev1alpha1.VolumeClass{Spec: storagev1alpha1.VolumeClassSpec{LiveMigration: live}}
	}
	pool := func(caps ...string) *storagev1alpha1.VolumePool {
		return &storagev1alpha1.VolumePool{Status: storagev1alpha1.VolumePoolStatus{Capabilities: caps}}
	}
	handoff := storagev1alpha1.VolumePoolCapabilityWriterHandoff
	for _, tc := range []struct {
		name  string
		class *storagev1alpha1.VolumeClass
		pool  *storagev1alpha1.VolumePool
		live  bool
		why   runtimev1alpha1.LiveMigrationRefusal
	}{
		{"class and capability", class(true), pool(storagev1alpha1.VolumePoolCapabilityOCIDisk, handoff), true, ""},
		// The regression: the class alone used to make it true.
		{"class without capability", class(true), pool(storagev1alpha1.VolumePoolCapabilityOCIDisk), false, runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff},
		{"class without any capability", class(true), pool(), false, runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff},
		{"class disallows, capability", class(false), pool(handoff), false, runtimev1alpha1.LiveMigrationRefusalClassDisallows},
		{"class disallows, no capability", class(false), pool(), false, runtimev1alpha1.LiveMigrationRefusalClassDisallows},
		{"class gone", nil, pool(handoff), false, runtimev1alpha1.LiveMigrationRefusalClassDisallows},
		{"pool unknown", class(true), nil, false, runtimev1alpha1.LiveMigrationRefusalPoolUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live, why := volumeprovider.LiveMigration(tc.class, tc.pool)
			if live != tc.live || why != tc.why {
				t.Fatalf("LiveMigration = %v, %q, want %v, %q", live, why, tc.live, tc.why)
			}
		})
	}
}
