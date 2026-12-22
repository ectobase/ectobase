// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"
	"time"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// IdentityFixture is how the Identity suite reaches an endpoint.
type IdentityFixture struct {
	// Dial connects to the endpoint. Required.
	Dial Dialer
	// Services are the fully-qualified ERI services the endpoint must report,
	// e.g. "ectobase.eri.machine.v1alpha1.MachineRuntime". Optional.
	Services []string
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// Identity checks the Identity service every ERI endpoint serves (ERI spec §4,
// as revised by §7.6).
func Identity(t *testing.T, f IdentityFixture) {
	required(t, "IdentityFixture", "Dial", f.Dial == nil)
	identityRows(t, f.Dial, newTiming(f.CallTimeout, 0, 0, 0), f.Services...)
}

// identityRows checks the Identity service of the endpoint dial reaches.
func identityRows(t *testing.T, dial Dialer, tm timing, services ...string) {
	client := func(t *testing.T) identityv1alpha1.IdentityClient {
		return identityv1alpha1.NewIdentityClient(connect(t, dial, tm.call))
	}
	t.Run("GetInfo names the provider and the services it serves", func(t *testing.T) {
		info, err := client(t).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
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
	t.Run("GetInfo reports contract version "+ContractVersion, func(t *testing.T) {
		info, err := client(t).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		if got := info.GetContractVersion(); got != ContractVersion {
			t.Fatalf("GetInfo contract_version = %q, want %q", got, ContractVersion)
		}
	})
	t.Run("Probe reports ready", func(t *testing.T) {
		resp, err := client(t).Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
		expectOK(t, err, "Probe")
		if !resp.GetReady() {
			t.Fatal("Probe must report ready")
		}
	})
	t.Run("GetInfo and Probe name one process", func(t *testing.T) {
		c := client(t)
		info, err := c.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		id := info.GetInstanceId()
		if id == "" {
			t.Fatal("GetInfo must report an instance_id, random at every start of the process")
		}
		probe, err := c.Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
		expectOK(t, err, "Probe")
		if got := probe.GetInstanceId(); got != id {
			t.Fatalf("Probe instance_id = %q, want GetInfo's %q", got, id)
		}
		again, err := c.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		if got := again.GetInstanceId(); got != id {
			t.Fatalf("GetInfo instance_id changed from %q to %q within one process", id, got)
		}
	})
}
