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

func TestIdentityConformance(t *testing.T) {
	conn := fake.Serve(t, func(s *grpc.Server) {
		identityv1alpha1.RegisterIdentityServer(s, &fake.Identity{Provider: "fake.ectobase.dev", Services: []string{"x.y.Z"}})
	})
	conformance.Identity(t, conformance.IdentityFixture{Dial: dialer(conn), Services: []string{"x.y.Z"}})
}
