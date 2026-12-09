// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"maps"
	"sync"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// Identity is a fake Identity service. It reports contract version v1alpha1.
type Identity struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Provider, Services and Capabilities are reported by GetInfo. Set
	// Capabilities before the fake serves; change it while it serves through
	// SetCapability.
	Provider     string
	Services     []string
	Capabilities map[string]string

	mu sync.RWMutex
}

// SetCapability reports value under key from now on; an empty value removes
// the key. It is safe while the fake serves.
func (i *Identity) SetCapability(key, value string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if value == "" {
		delete(i.Capabilities, key)
		return
	}
	if i.Capabilities == nil {
		i.Capabilities = map[string]string{}
	}
	i.Capabilities[key] = value
}

func (i *Identity) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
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

// capability returns the value GetInfo reports under key.
func (i *Identity) capability(key string) string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.Capabilities[key]
}
