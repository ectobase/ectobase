// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package conformance holds the ERI conformance suites. A provider runs the
// suite for each service it serves against its own server:
//
//	func TestConformance(t *testing.T) {
//		conformance.MachineRuntime(t, func(t *testing.T) grpc.ClientConnInterface { return dial(t) })
//	}
//
// Subtests use unique subject ids, so one long-lived server can serve them all.
package conformance

import (
	"crypto/rand"
	"encoding/hex"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// Dialer returns a connection to the server under test.
type Dialer func(t *testing.T) grpc.ClientConnInterface

// unique returns an id no other subtest uses.
func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// expectReason fails the test unless err carries the ERI reason want.
func expectReason(t *testing.T, err error, want string) {
	t.Helper()
	if got := eristatus.Reason(err); got != want {
		t.Fatalf("expected ERI reason %s, got %q (err: %v)", want, got, err)
	}
}

// expectOK fails the test if err is not nil.
func expectOK(t *testing.T, err error, what string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: unexpected error: %v", what, err)
	}
}

// expectCode fails the test unless err has the gRPC code want.
func expectCode(t *testing.T, err error, want codes.Code, what string) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("%s: expected gRPC code %v, got %v (err: %v)", what, want, got, err)
	}
}
