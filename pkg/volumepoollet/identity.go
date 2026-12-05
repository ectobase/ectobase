// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumepoollet

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/poollet"
)

// CapabilityVolumeDrivers is the Identity capability listing, comma
// separated, the drivers of the connections a VolumeRuntime publishes.
const CapabilityVolumeDrivers = "eri.ectobase.dev/volume-drivers"

// VolumeDrivers parses the CapabilityVolumeDrivers capability out of caps.
func VolumeDrivers(caps map[string]string) []string {
	var drivers []string
	for _, d := range strings.Split(caps[CapabilityVolumeDrivers], ",") {
		if d = strings.TrimSpace(d); d != "" {
			drivers = append(drivers, d)
		}
	}
	return drivers
}

// CheckEndpoint probes conn's Identity and checks its GetInfo answer: the
// contract version, the VolumeRuntime service, and a non-empty list of
// volume drivers. It returns the drivers.
func CheckEndpoint(ctx context.Context, conn grpc.ClientConnInterface) ([]string, error) {
	caps, err := poollet.CheckEndpoint(ctx, conn, volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return nil, err
	}
	drivers := VolumeDrivers(caps)
	if len(drivers) == 0 {
		return nil, fmt.Errorf("advertises no %s", CapabilityVolumeDrivers)
	}
	return drivers, nil
}
