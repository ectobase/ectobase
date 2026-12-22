// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// dialer returns a conformance.Dialer that always hands out conn.
func dialer(conn grpc.ClientConnInterface) conformance.Dialer {
	return func(*testing.T) grpc.ClientConnInterface { return conn }
}

// expectClean fails the test if a conformance suite left anything behind on
// fakes: every resource a suite creates must be cleaned up when its row ends.
func expectClean(t *testing.T, fakes ...any) {
	t.Helper()
	for _, f := range fakes {
		if n := fake.Live(f); n != 0 {
			t.Errorf("the conformance suite leaked %d resources on %T", n, f)
		}
	}
}

func TestIdentityConformance(t *testing.T) {
	conn := fake.Serve(t, func(s *grpc.Server) {
		identityv1alpha1.RegisterIdentityServer(s, &fake.Identity{Provider: "fake.ectobase.dev", Services: []string{"x.y.Z"}})
	})
	conformance.Identity(t, conformance.IdentityFixture{Dial: dialer(conn), Services: []string{"x.y.Z"}})
}

func TestSetIdentity(t *testing.T) {
	id := &fake.Identity{Provider: "a.test", Services: []string{"x.y.Z"}}
	conn := fake.Serve(t, func(s *grpc.Server) { identityv1alpha1.RegisterIdentityServer(s, id) })
	client := identityv1alpha1.NewIdentityClient(conn)

	id.SetIdentity("b.test", []string{"x.y.W"})
	info, err := client.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetProvider() != "b.test" || len(info.GetServices()) != 1 || info.GetServices()[0] != "x.y.W" {
		t.Fatalf("GetInfo = %v, want provider b.test serving x.y.W", info)
	}

	services := []string{"x.y.V"}
	id.SetIdentity("c.test", services)
	services[0] = "changed"
	info, err = client.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetServices()[0] != "x.y.V" {
		t.Fatalf("GetInfo serves %v: SetIdentity keeps its own copy of the services", info.GetServices())
	}
}

// TestInstanceID: every endpoint has an instance_id of its own, and a new
// one after a restart, which changes nothing else.
func TestInstanceID(t *testing.T) {
	a, b := &fake.Identity{Provider: "a.test"}, &fake.Identity{Provider: "a.test"}
	info := func(id *fake.Identity) *identityv1alpha1.GetInfoResponse {
		resp, err := id.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	before := info(a)
	if before.GetInstanceId() == info(b).GetInstanceId() {
		t.Fatal("two processes share an instance_id")
	}
	a.Restart()
	after := info(a)
	if after.GetInstanceId() == before.GetInstanceId() {
		t.Fatal("a restart kept the instance_id")
	}
	if after.GetProvider() != before.GetProvider() {
		t.Fatalf("a restart changed the provider to %q", after.GetProvider())
	}
}
