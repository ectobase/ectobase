// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/grpc"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// ContractVersion is the ERI contract version this computelet speaks.
const ContractVersion = "v1alpha1"

// CheckInfo checks an endpoint's GetInfo answer: it implements ContractVersion
// and serves service (a fully-qualified ERI service name).
func CheckInfo(info *identityv1alpha1.GetInfoResponse, service string) error {
	if v := info.GetContractVersion(); v != ContractVersion {
		return fmt.Errorf("contract version %q, want %q", v, ContractVersion)
	}
	if !slices.Contains(info.GetServices(), service) {
		return fmt.Errorf("does not serve %s (serves %v)", service, info.GetServices())
	}
	return nil
}

// CheckEndpointInfo probes conn's Identity, then checks its GetInfo answer
// with CheckInfo, and returns both answers.
func CheckEndpointInfo(ctx context.Context, conn grpc.ClientConnInterface, service string) (*identityv1alpha1.GetInfoResponse, *identityv1alpha1.ProbeResponse, error) {
	id := identityv1alpha1.NewIdentityClient(conn)
	probe, err := id.Probe(ctx, &identityv1alpha1.ProbeRequest{})
	if err != nil {
		return nil, nil, fmt.Errorf("probing: %w", err)
	}
	if !probe.GetReady() {
		return nil, nil, errors.New("the endpoint reports it is not ready")
	}
	info, err := id.GetInfo(ctx, &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		return nil, nil, fmt.Errorf("getting info: %w", err)
	}
	if err := CheckInfo(info, service); err != nil {
		return nil, nil, err
	}
	return info, probe, nil
}

// CheckEndpoint is CheckEndpointInfo returning the endpoint's capabilities.
func CheckEndpoint(ctx context.Context, conn grpc.ClientConnInterface, service string) (map[string]string, error) {
	info, _, err := CheckEndpointInfo(ctx, conn, service)
	if err != nil {
		return nil, err
	}
	return info.GetCapabilities(), nil
}
