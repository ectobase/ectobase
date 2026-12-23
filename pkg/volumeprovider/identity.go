// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// CapabilityVolumeDrivers is the Identity capability listing, comma
// separated, the drivers of the connections a VolumeRuntime publishes.
const CapabilityVolumeDrivers = capability.VolumeDrivers

// CapabilityVolumeSources is the Identity capability listing, comma
// separated, the volume sources a VolumeRuntime imports in CreateVolume.
const CapabilityVolumeSources = capability.VolumeSources

// SourceOCIDisk is the volume source of an OCI disk artifact
// (docs/oci-disk-artifact.md).
const SourceOCIDisk = "oci-disk"

// VolumeDrivers parses the CapabilityVolumeDrivers capability out of caps.
func VolumeDrivers(caps map[string]string) []string {
	return capabilityList(caps[CapabilityVolumeDrivers])
}

// VolumeSources parses the CapabilityVolumeSources capability out of caps.
func VolumeSources(caps map[string]string) []string {
	return capabilityList(caps[CapabilityVolumeSources])
}

// capabilityList splits a comma-separated capability value, dropping blanks.
func capabilityList(value string) []string {
	var items []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}

// EndpointInfo is what a VolumeRuntime endpoint advertises.
type EndpointInfo struct {
	// Drivers are the drivers of the connections it publishes.
	Drivers []string
	// Sources are the volume sources it imports.
	Sources []string
	// WriterHandoff: it advertises CapabilityVolumeWriterHandoff "true".
	WriterHandoff bool
	// Delegation: it advertises capability.Delegation "true".
	Delegation bool
}

// CapabilityVolumeWriterHandoff is the Identity capability by which a
// VolumeRuntime says it implements a live migration's writer handoff
// (capability.VolumeWriterHandoff). Only the value "true" says so.
const CapabilityVolumeWriterHandoff = capability.VolumeWriterHandoff

// Capabilities are the VolumePool capabilities what the endpoint
// advertises gives its pool: PoolCapabilities of its sources,
// writer-handoff when it advertises the writer handoff, and delegation when
// it takes delegations.
func (i EndpointInfo) Capabilities() []string {
	caps := PoolCapabilities(i.Sources)
	if i.WriterHandoff {
		caps = append(caps, storagev1alpha1.VolumePoolCapabilityWriterHandoff)
	}
	if i.Delegation {
		caps = append(caps, storagev1alpha1.VolumePoolCapabilityDelegation)
	}
	return caps
}

// CheckEndpoint probes conn's Identity and checks its GetInfo answer: the
// contract version, the VolumeRuntime service, and a non-empty list of
// volume drivers. It returns what the endpoint advertises, the writer
// handoff and delegation only for the value "true".
func CheckEndpoint(ctx context.Context, conn grpc.ClientConnInterface) (EndpointInfo, error) {
	caps, err := computelet.CheckEndpoint(ctx, conn, volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return EndpointInfo{}, err
	}
	drivers := VolumeDrivers(caps)
	if len(drivers) == 0 {
		return EndpointInfo{}, fmt.Errorf("advertises no %s", CapabilityVolumeDrivers)
	}
	return EndpointInfo{Drivers: drivers, Sources: VolumeSources(caps), WriterHandoff: caps[CapabilityVolumeWriterHandoff] == "true",
		Delegation: caps[capability.Delegation] == "true"}, nil
}

// PoolCapabilities are the VolumePool capabilities a backend importing
// sources gives its pool: oci-disk when it imports OCI disk artifacts. A
// source core does not know gives none.
func PoolCapabilities(sources []string) []string {
	if slices.Contains(sources, SourceOCIDisk) {
		return []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
	}
	return nil
}
