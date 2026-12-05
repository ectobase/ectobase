// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"maps"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// Identity is a fake Identity service. It reports contract version v1alpha1.
type Identity struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Provider, Services and Capabilities are reported by GetInfo.
	Provider     string
	Services     []string
	Capabilities map[string]string
}

func (i *Identity) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	return &identityv1alpha1.GetInfoResponse{
		Provider:        i.Provider,
		Version:         "fake",
		Services:        i.Services,
		Capabilities:    maps.Clone(i.Capabilities),
		ContractVersion: contractVersion,
	}, nil
}

func (i *Identity) Probe(context.Context, *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	return &identityv1alpha1.ProbeResponse{Ready: true}, nil
}
