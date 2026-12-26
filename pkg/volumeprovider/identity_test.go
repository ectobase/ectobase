// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"slices"
	"strings"
	"testing"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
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

	// Every Machine is delegated, so no other value of it is as good as "true" either.
	for _, value := range []string{"", "false", "TRUE"} {
		undelegated := fake.NewVolumeRuntime()
		undelegated.Capabilities[capability.Delegation] = value
		if _, err := CheckEndpoint(t.Context(), fake.Serve(t, undelegated.Register)); err == nil || !strings.Contains(err.Error(), capability.Delegation) {
			t.Fatalf("an endpoint with %s=%q: got %v", capability.Delegation, value, err)
		}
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

// A VolumeRuntime offers the writer handoff only by the value "true" of
// eri.ectobase.dev/volume-writer-handoff (design §4.24): any other value,
// or none, is no capability, and its pool gets no writer-handoff.
func TestWriterHandoff(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		set, want   bool
	}{
		{"true", "true", true, true},
		{"false", "false", true, false},
		{"typed", "bool:true", true, false},
		{"upper case", "TRUE", true, false},
		{"empty", "", true, false},
		{"absent", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fake.NewVolumeRuntime()
			if tc.set {
				f.Capabilities[CapabilityVolumeWriterHandoff] = tc.value
			}
			info, err := CheckEndpoint(t.Context(), fake.Serve(t, f.Register))
			if err != nil {
				t.Fatal(err)
			}
			if info.WriterHandoff != tc.want {
				t.Fatalf("WriterHandoff = %v, want %v", info.WriterHandoff, tc.want)
			}
			want := []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
			if tc.want {
				want = append(want, storagev1alpha1.VolumePoolCapabilityWriterHandoff)
			}
			if got := info.Capabilities(); !slices.Equal(got, want) {
				t.Fatalf("Capabilities = %v, want %v", got, want)
			}
		})
	}
	if CapabilityVolumeWriterHandoff != "eri.ectobase.dev/volume-writer-handoff" {
		t.Fatalf("CapabilityVolumeWriterHandoff = %q", CapabilityVolumeWriterHandoff)
	}
	if got := (EndpointInfo{WriterHandoff: true}).Capabilities(); !slices.Equal(got, []string{storagev1alpha1.VolumePoolCapabilityWriterHandoff}) {
		t.Fatalf("writer handoff alone gives %v", got)
	}
}
