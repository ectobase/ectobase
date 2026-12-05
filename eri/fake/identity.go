// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// Identity is a fake Identity service.
type Identity struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Provider and Services are reported by GetInfo.
	Provider string
	Services []string
}

func (i *Identity) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	return &identityv1alpha1.GetInfoResponse{Provider: i.Provider, Version: "fake", Services: i.Services}, nil
}

func (i *Identity) Probe(context.Context, *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	return &identityv1alpha1.ProbeResponse{Ready: true}, nil
}
