// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/trust"
)

// TestHandshake: a live migration fails if one of the two hosts lacks the CA of the other,
// by the bundle that the source has when it sends and the target had when it was prepared.
func TestHandshake(t *testing.T) {
	a, b := testenv.NewCA("a").PEM, testenv.NewCA("b").PEM
	both := slices.Concat(a, b)
	for name, c := range map[string]struct {
		source, target []byte
		want           codes.Code
	}{
		"each has the other's":      {both, both, codes.OK},
		"the source lacks one":      {a, both, codes.FailedPrecondition},
		"the target lacks one":      {both, b, codes.FailedPrecondition},
		"the source has no CAs yet": {nil, both, codes.Unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			prepared := &preparedTrust{sides: map[string]side{}}
			host := func(ca, knows []byte) *hostTrust {
				return &hostTrust{ca: ca, all: prepared, copy: map[string]string{trust.KeyCellCAs: string(knows)}}
			}
			source, target := host(a, c.source), host(b, c.target)
			answer := func(context.Context, any) (any, error) {
				return &machinev1alpha1.PrepareMigrationResponse{Endpoint: "target:1"}, nil
			}
			if _, err := target.handshake(t.Context(), &machinev1alpha1.PrepareMigrationRequest{AttemptId: "1"}, nil, answer); err != nil {
				t.Fatal(err)
			}
			target.copy = nil // what it gets later does not count
			_, err := source.handshake(t.Context(), &machinev1alpha1.MigrateRequest{AttemptId: "1", TargetEndpoint: "target:1"}, nil, answer)
			if got := status.Code(err); got != c.want {
				t.Fatalf("the source answers %v, not %v: %v", got, c.want, err)
			}
		})
	}
}
