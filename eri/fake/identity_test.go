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

func TestIdentityConformance(t *testing.T) {
	conformance.Identity(t, func(t *testing.T) grpc.ClientConnInterface {
		return fake.Serve(t, func(s *grpc.Server) {
			identityv1alpha1.RegisterIdentityServer(s, &fake.Identity{Provider: "fake.ectobase.dev"})
		})
	})
}
