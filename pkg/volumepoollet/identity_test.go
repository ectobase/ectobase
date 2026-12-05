// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"slices"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
)

func TestCheckEndpoint(t *testing.T) {
	drivers, err := CheckEndpoint(t.Context(), fake.Serve(t, fake.NewVolumeRuntime().Register))
	if err != nil {
		t.Fatalf("the fake VolumeRuntime failed its check: %v", err)
	}
	if !slices.Equal(drivers, []string{"fake"}) {
		t.Fatalf("drivers = %v, want [fake]", drivers)
	}

	noDrivers := fake.NewVolumeRuntime()
	noDrivers.Capabilities = nil
	if _, err := CheckEndpoint(t.Context(), fake.Serve(t, noDrivers.Register)); err == nil || !strings.Contains(err.Error(), CapabilityVolumeDrivers) {
		t.Fatalf("an endpoint without volume drivers: got %v", err)
	}

	if _, err := CheckEndpoint(t.Context(), fake.Serve(t, fake.NewNetworkNode().Register)); err == nil {
		t.Fatal("an endpoint that does not serve VolumeRuntime passed")
	}
}

func TestVolumeDrivers(t *testing.T) {
	got := VolumeDrivers(map[string]string{CapabilityVolumeDrivers: " rbd, ,nvme-of "})
	if !slices.Equal(got, []string{"rbd", "nvme-of"}) {
		t.Fatalf("VolumeDrivers = %v", got)
	}
	if got := VolumeDrivers(nil); len(got) != 0 {
		t.Fatalf("VolumeDrivers(nil) = %v", got)
	}
}
