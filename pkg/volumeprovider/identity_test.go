// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"slices"
	"strings"
	"testing"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
)

func TestCheckEndpoint(t *testing.T) {
	info, err := CheckEndpoint(t.Context(), fake.Serve(t, fake.NewVolumeRuntime().Register))
	if err != nil {
		t.Fatalf("the fake VolumeRuntime failed its check: %v", err)
	}
	if !slices.Equal(info.Drivers, []string{"fake"}) || !slices.Equal(info.Sources, []string{SourceOCIDisk}) {
		t.Fatalf("info = %+v, want drivers [fake] and sources [oci-disk]", info)
	}

	noDrivers := fake.NewVolumeRuntime()
	noDrivers.Capabilities = nil
	if _, err := CheckEndpoint(t.Context(), fake.Serve(t, noDrivers.Register)); err == nil || !strings.Contains(err.Error(), CapabilityVolumeDrivers) {
		t.Fatalf("an endpoint without volume drivers: got %v", err)
	}

	if _, err := CheckEndpoint(t.Context(), fake.Serve(t, fake.NewNetworkPlugin().Register)); err == nil {
		t.Fatal("an endpoint that does not serve VolumeRuntime passed")
	}
}

func TestVolumeDriversAndSources(t *testing.T) {
	caps := map[string]string{CapabilityVolumeDrivers: " rbd, ,nvme-of ", CapabilityVolumeSources: "oci-disk, http"}
	if got := VolumeDrivers(caps); !slices.Equal(got, []string{"rbd", "nvme-of"}) {
		t.Fatalf("VolumeDrivers = %v", got)
	}
	if got := VolumeSources(caps); !slices.Equal(got, []string{"oci-disk", "http"}) {
		t.Fatalf("VolumeSources = %v", got)
	}
	if got := VolumeDrivers(nil); len(got) != 0 {
		t.Fatalf("VolumeDrivers(nil) = %v", got)
	}
}

func TestPoolCapabilities(t *testing.T) {
	if got := PoolCapabilities([]string{"http", SourceOCIDisk}); !slices.Equal(got, []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}) {
		t.Fatalf("PoolCapabilities = %v, want [oci-disk]", got)
	}
	if got := PoolCapabilities([]string{"http"}); got != nil {
		t.Fatalf("a source core does not know gives %v, want none", got)
	}
	if got := PoolCapabilities(nil); got != nil {
		t.Fatalf("PoolCapabilities(nil) = %v, want none", got)
	}
}
