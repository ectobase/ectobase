// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// Identity checks the Identity service every ERI endpoint serves. services
// are the fully-qualified ERI services the endpoint must report.
func Identity(t *testing.T, dial Dialer, services ...string) {
	t.Run("GetInfo names the provider and the services it serves", func(t *testing.T) {
		info, err := identityv1alpha1.NewIdentityClient(dial(t)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		if info.GetProvider() == "" {
			t.Fatal("GetInfo must name the provider")
		}
		served := map[string]bool{}
		for _, s := range info.GetServices() {
			served[s] = true
		}
		for _, s := range services {
			if !served[s] {
				t.Fatalf("GetInfo services %v do not include %s", info.GetServices(), s)
			}
		}
	})
	t.Run("Probe reports ready", func(t *testing.T) {
		resp, err := identityv1alpha1.NewIdentityClient(dial(t)).Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
		expectOK(t, err, "Probe")
		if !resp.GetReady() {
			t.Fatal("Probe must report ready")
		}
	})
}
