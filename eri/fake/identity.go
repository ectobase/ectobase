// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"context"
	"crypto/rand"
	"maps"
	"slices"
	"sync"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// Identity is a fake Identity service. It reports contract version v1alpha1.
type Identity struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Provider, Services and Capabilities are reported by GetInfo. Set them
	// before the fake serves; change them while it serves through
	// SetIdentity and SetCapability.
	Provider     string
	Services     []string
	Capabilities map[string]string

	mu sync.RWMutex
	// instanceID names this process of the fake; made on first use.
	instanceID string
	// unready: see SetUnready.
	unready bool
	// trust: see SetTrustNumber.
	trust int64
}

// instance returns the fake's instance_id, the same until Restart.
func (i *Identity) instance() string {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.instanceID == "" {
		i.instanceID = rand.Text()
	}
	return i.instanceID
}

// Restart gives the fake another instance_id, as a new process of the
// endpoint has. Everything else it reports stays.
func (i *Identity) Restart() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.instanceID = rand.Text()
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

// SetIdentity reports provider, serving services, from now on. It keeps a
// copy of services, and is safe while the fake serves.
func (i *Identity) SetIdentity(provider string, services []string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.Provider, i.Services = provider, slices.Clone(services)
}

func (i *Identity) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	instance := i.instance()
	i.mu.RLock()
	defer i.mu.RUnlock()
	return &identityv1alpha1.GetInfoResponse{
		Provider:        i.Provider,
		Version:         "fake",
		Services:        slices.Clone(i.Services),
		Capabilities:    maps.Clone(i.Capabilities),
		ContractVersion: contractVersion,
		InstanceId:      instance,
	}, nil
}

// SetUnready makes Probe answer from now on that the endpoint runs but
// cannot serve, as one does whose backend is out, or that it can again. It
// is safe while the fake serves.
func (i *Identity) SetUnready(unready bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.unready = unready
}

func (i *Identity) Probe(context.Context, *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	instance := i.instance()
	i.mu.RLock()
	defer i.mu.RUnlock()
	return &identityv1alpha1.ProbeResponse{Ready: !i.unready, InstanceId: instance, TrustNumber: i.trust}, nil
}

// SetTrustNumber makes Probe answer from now on that live migrations use the
// bundle of CAs of that number. It is safe while the fake serves.
func (i *Identity) SetTrustNumber(number int64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.trust = number
}

// capability returns the value GetInfo reports under key.
func (i *Identity) capability(key string) string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.Capabilities[key]
}
