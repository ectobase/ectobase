// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package conformance holds the ERI conformance suites: the contract a
// provider proves it implements (ERI spec §3, as revised by §7). There is one
// entry point per service, and each takes a fixture that tells the suite how
// to reach the provider's servers and how to build requests the provider
// accepts:
//
//	func TestConformance(t *testing.T) {
//		conformance.MachineRuntime(t, conformance.MachineFixture{
//			Source: dialHost("host-a"),
//			Target: dialHost("host-b"),
//		})
//	}
//
// # Fixtures
//
// [MachineFixture]: Source and Target (required) dial two different hosts, so
// cross-host migration runs across two servers. NewSpec, NewInterface and
// NewVolume build machine specs and hot-pluggable devices the host accepts.
// Eventually and PollInterval bound the eventual state assertions, and
// MigrationTimeout bounds a migration.
//
// [NetworkNodeFixture]: Dial and NewContext (required) reach the server and
// build a valid opaque grant context for a subject. AcceptedDeviceKinds
// narrows the kinds the suite accepts, and UnsupportedDeviceKind names a kind
// the provider can't plumb.
//
// [NetworkRuntimeFixture]: Dial and NewContext (required), as for
// NetworkNode. SourceNode and TargetNode are two hosts' node identities
// (e.g. VTEP addresses) for Commit.
//
// [VolumeNodeFixture]: Dial and NewConnection (required) reach the server and
// build a connection to a volume the host can stage.
//
// [VolumeRuntimeFixture]: Dial (required). VolumeSize and Parameters shape
// the volumes the suite creates.
//
// [KeyManagementFixture]: Dial and NewKeyID (required) reach the server and
// name a key-encryption key the provider can wrap with.
//
// [IdentityFixture]: Dial (required) and the Services the endpoint must
// report. Every service suite also runs the Identity rows.
//
// Every fixture has a CallTimeout, the deadline of each RPC
// ([DefaultCallTimeout] when zero). Optional fields have documented defaults;
// a missing required field fails the suite at once, naming the field.
//
// # What the suites check
//
// Only contract errors are asserted: the ERI reasons of package eristatus, and
// NotFound for unknown ids. Validation of a required enum value (e.g.
// POWER_UNSPECIFIED) is the one InvalidArgument the contract fixes. State a
// real provider reaches asynchronously, such as a machine's RUNNING state, is
// checked by eventual assertions bounded by the fixture's tolerance.
//
// Subtests use unique subject ids, so one long-lived server can serve them
// all. Failures name the expected reason.
package conformance

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// ContractVersion is the ERI contract version the suites check, as Identity's
// GetInfo must report it.
const ContractVersion = "v1alpha1"

// Defaults of the optional fixture timing fields.
const (
	// DefaultCallTimeout is the deadline of each RPC.
	DefaultCallTimeout = 30 * time.Second
	// DefaultEventually bounds how long an asynchronously reached state may take.
	DefaultEventually = 30 * time.Second
	// DefaultPollInterval is how often an eventual assertion polls.
	DefaultPollInterval = 100 * time.Millisecond
	// DefaultMigrationTimeout bounds how long a migration may take to reach a
	// terminal phase.
	DefaultMigrationTimeout = 5 * time.Minute
)

// Dialer returns a connection to one server under test. The suites call it
// once per subtest; returning a shared connection is fine.
type Dialer func(t *testing.T) grpc.ClientConnInterface

// timing is a fixture's timing fields, with defaults applied.
type timing struct {
	call, eventually, poll, migration time.Duration
}

func newTiming(call, eventually, poll, migration time.Duration) timing {
	or := func(d, def time.Duration) time.Duration {
		if d > 0 {
			return d
		}
		return def
	}
	return timing{
		call:       or(call, DefaultCallTimeout),
		eventually: or(eventually, DefaultEventually),
		poll:       or(poll, DefaultPollInterval),
		migration:  or(migration, DefaultMigrationTimeout),
	}
}

// required fails the suite at once if a required fixture field is missing.
func required(t *testing.T, fixture, field string, missing bool) {
	t.Helper()
	if missing {
		t.Fatalf("conformance.%s: %s is required", fixture, field)
	}
}

// deadlineConn gives every RPC on a connection its own deadline, so a hung
// server fails the call that hung instead of the whole test binary.
type deadlineConn struct {
	t       *testing.T
	cc      grpc.ClientConnInterface
	timeout time.Duration
}

// connect dials the server under test with per-call deadlines.
func connect(t *testing.T, dial Dialer, timeout time.Duration) grpc.ClientConnInterface {
	t.Helper()
	cc := dial(t)
	if cc == nil {
		t.Fatal("conformance: the Dialer returned no connection")
	}
	return deadlineConn{t: t, cc: cc, timeout: timeout}
}

func (c deadlineConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	err := c.cc.Invoke(ctx, method, args, reply, opts...)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "%s exceeded the per-call deadline of %v: %v", method, c.timeout, err)
	}
	return err
}

func (c deadlineConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	// A stream's deadline covers the whole stream; it is released when the
	// test ends.
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	c.t.Cleanup(cancel)
	return c.cc.NewStream(ctx, desc, method, opts...)
}

// unique returns an id no other subtest uses.
func unique(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

// expectReason fails the test unless err carries the ERI reason want.
func expectReason(t *testing.T, err error, want, what string) {
	t.Helper()
	if got := eristatus.Reason(err); got != want {
		t.Fatalf("%s: expected ERI reason %s, got %q (err: %v)", what, want, got, err)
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

// eventually polls check until it returns nil, and fails the test with the
// last error if that takes longer than the fixture's tolerance.
func eventually(t *testing.T, tm timing, what string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(tm.eventually)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached within %v: %v", what, tm.eventually, err)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("%s: %v (last: %v)", what, t.Context().Err(), err)
		case <-time.After(tm.poll):
		}
	}
}
