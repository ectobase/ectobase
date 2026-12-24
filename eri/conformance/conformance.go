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
// cross-host migration runs across two servers. They must be distinct hosts,
// not two connections to one: the suite fails at once if both return the
// same connection, but it can't tell two connections to one host apart.
// NewSpec, NewInterface and NewVolume build machine specs and hot-pluggable
// devices the host accepts. Eventually and PollInterval bound the eventual
// state assertions, and MigrationTimeout bounds a migration.
//
// [NetworkPluginFixture]: Dial and NewContext (required) reach the server and
// build a valid opaque grant context for a subject. NewContext gets only the
// subject: no attachment id or epoch, so the context must be valid for any
// attachment of that subject at any epoch. AcceptedDeviceKinds narrows the
// kinds the suite accepts, and UnsupportedDeviceKind names a kind the
// provider can't plumb.
//
// [NetworkRuntimeFixture]: Dial and NewContext (required), as for
// NetworkPlugin (NewContext again gets no attachment id or epoch).
// SourceBinding and TargetBinding give an attachment's binding on each of two
// hosts for Commit; a provider whose NetworkPlugin answers none leaves them
// out. MaxEpoch is the highest epoch the backend orders, and Restart restarts
// it for the row that checks what a delegation leaves on record.
//
// [VolumePluginFixture]: Dial and NewConnection (required) reach the server and
// build a connection to a volume the host can stage. The suite chooses the
// volume and attachment ids, and VolumePlugin has no create verb, so
// NewConnection must lazily create whatever backing storage those ids need
// (e.g. publish a fresh volume through the provider's VolumeRuntime), and
// clean that up itself (e.g. with t.Cleanup). The connection's credential
// must be secret material, not a value the provider names anyway: the suite
// checks that no answer echoes it.
//
// [VolumeRuntimeFixture]: Dial (required). VolumeSize and Parameters shape
// the volumes the suite creates. Source, OtherSource, OversizedSource,
// UnpullableSource and InvalidSource enable the import rows (each row is
// skipped without the source it needs); Eventually and PollInterval bound an
// import. Restart is as for NetworkRuntime.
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
// The safe-retry rows run for each operation an endpoint lists in
// eri.ectobase.dev/safe-retry: a repeat of the same identity has the effect
// of one call, and a delayed copy of an earlier call, sent after the call
// that released or superseded what it sets up, never recreates it.
//
// The delegation rows run on both backend services, when the endpoint reports
// eri.ectobase.dev/delegation. They check what the backend answers from its
// record of the delegation: Delegate, a cell's calls and central's. Such a
// backend's fixture has a Restart, and a NetworkRuntime's a BindingAt if its
// bindings are not empty: without them the suite fails. Without the capability
// one row checks that Delegate is Unimplemented, and the others are skipped.
// Two things a backend cannot check are not rows, but the provider process's:
// that a call comes from the cell it names, and that a cell fences and
// authorizes only addresses of its own hosts.
//
// The generation rows (core.HostIncarnation) run on a backend service whose
// endpoint reports eri.ectobase.dev/generation-fencing. Its fixture has a Restart
// and [GenerationFixture].Shared: the record of ended generations outlives the
// endpoint, and belongs to all endpoints of one backend. The rows on the other
// fields of that fixture are skipped without them. Without the capability one
// row checks that generations mean nothing. A plugin declares nothing: its rows
// need a Reboot, and those on a kept call HoldStage or HoldAttach. The network
// that gives every generation an identity is no row but a test of package fake.
//
// Which hosts an address fence cuts off is read from AssessHosts: such a host
// is not Ready. The addresses are of 198.18.0.0/15 (RFC 2544), and a backend
// that keeps an address fence until an operator releases it still has those of
// the suite afterwards.
//
// Subtests use unique subject ids, so one long-lived server can serve them
// all. Failures name the expected reason.
//
// # Cleanup
//
// Every row releases what it created when it ends, with the service's cleanup
// verb (DeleteMachine, CancelMigration, Unpublish, DeleteVolume, Unstage,
// Detach, Withdraw, ReleaseKey, Unfence), so a run against real hosts leaks
// no machines, migration receivers, volumes, attachments or keys. Cleanup
// runs after the row, with its own deadline (the longer of 10s and the
// fixture's CallTimeout), and a cleanup call that fails (other than with
// NotFound) fails the row, so a leak against a real backend surfaces. A row
// that is interrupted (e.g. the test binary times out) can still leak. A
// NetworkRuntime keeps a small record of every subject that was delegated, by
// contract; the suite cannot remove those.
//
// # Running the suites
//
// Run the suites with a generous go test -timeout, well above the default
// ten minutes against real hosts: the MachineRuntime rows run their
// migrations one after another, and each may take up to the fixture's
// MigrationTimeout ([DefaultMigrationTimeout] when zero).
package conformance

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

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
// once per subtest (MachineRuntime also calls Source and Target once up front,
// to check that they return different connections); returning a shared
// connection is fine.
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

// sameConn reports whether a and b are certainly the same connection: equal
// values of one comparable type, such as one *grpc.ClientConn. Connections
// that can't be compared are taken as different, so a false result proves
// nothing: two connections can still reach the same host.
func sameConn(a, b grpc.ClientConnInterface) (same bool) {
	if a == nil || b == nil || reflect.TypeOf(a) != reflect.TypeOf(b) || !reflect.TypeOf(a).Comparable() {
		return false
	}
	// A comparable struct type can still hold an uncomparable value in an
	// interface field, and comparing that panics.
	defer func() {
		if recover() != nil {
			same = false
		}
	}()
	return a == b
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

// minCleanupTimeout is the least a cleanup call may take: a cleanup call
// gets the longer of it and the fixture's CallTimeout, so a backend slow
// enough to need a long call timeout is not reported leaking.
const minCleanupTimeout = 10 * time.Second

// cleaner is the part of *testing.T cleanup uses.
type cleaner interface {
	Helper()
	Cleanup(func())
	Errorf(format string, args ...any)
}

// cleanup registers release to run when t's row ends: it releases a
// resource the row created, so that a suite run against real hosts leaks no
// machines, volumes or grants. t's context is already done by then, so
// release gets its own, with the longer of 10s and the fixture's call
// timeout (tm.call). Cleanup verbs are idempotent and never fail, even when
// the row released the resource itself or never created it, so an error
// fails the row: it may be a leak. NotFound is the one exception: what is
// not there cannot leak. Cleanups run after the row, in reverse order of
// registration, so a grant is released before the volume it holds is
// deleted.
func cleanup(t cleaner, tm timing, release func(ctx context.Context) error) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), max(minCleanupTimeout, tm.call))
		defer cancel()
		if err := release(ctx); err != nil && status.Code(err) != codes.NotFound {
			t.Errorf("cleanup: releasing what the row created failed, so it may leak: %v", err)
		}
	})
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

// isUnimplemented reports whether err is what a server without the method
// answers.
func isUnimplemented(err error) bool { return status.Code(err) == codes.Unimplemented }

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

// secrets returns the values of m's debug_redact fields, recursively, in
// sorted: the credentials a request carries, which a provider must
// never echo in a response or an error.
func secrets(m proto.Message) []string {
	var out []string
	var walk func(protoreflect.Message)
	walk = func(m protoreflect.Message) {
		m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			// Range visits only populated fields, so no secret is empty.
			switch {
			case fd.IsList() || fd.IsMap():
				// No ERI secret is repeated.
			case fd.Message() != nil:
				walk(v.Message())
			case isRedacted(fd) && fd.Kind() == protoreflect.BytesKind:
				out = append(out, string(v.Bytes()))
			case isRedacted(fd):
				out = append(out, v.String())
			}
			return true
		})
	}
	walk(m.ProtoReflect())
	slices.Sort(out)
	return out
}

// expectNoEcho fails the test if err, or one of texts (the answer's
// free-form fields), contains one of the credentials req carries (see
// secrets): a provider never echoes them.
func expectNoEcho(t *testing.T, req proto.Message, err error, what string, texts ...string) {
	t.Helper()
	for _, s := range secrets(req) {
		if err != nil && strings.Contains(err.Error(), s) {
			t.Fatalf("%s: the error echoes a credential: %v", what, err)
		}
		for _, text := range texts {
			if strings.Contains(text, s) {
				t.Fatalf("%s: the answer %q echoes a credential", what, text)
			}
		}
	}
}

// isRedacted reports whether fd is marked debug_redact.
func isRedacted(fd protoreflect.FieldDescriptor) bool {
	opts, ok := fd.Options().(*descriptorpb.FieldOptions)
	return ok && opts.GetDebugRedact()
}

// awaitDetach calls each of detaches until it succeeds, retrying those that
// answer UNAVAILABLE with no ERI reason, all within one bound of
// tm.eventually. A Detach of a running machine's device completes only once
// its guest released the device (ERI spec §7: Detach is UNAVAILABLE until
// then). With mustComplete, the guest is one that releases it, so every
// Detach must succeed within the bound; without, one may also stay
// UNAVAILABLE for the whole bound (a guest that never releases it, e.g.
// firmware alone), and completed reports which succeeded. Any other error,
// also after an UNAVAILABLE, is returned at once and never retried: an
// UNAVAILABLE stands for no STALE_EPOCH, FENCED or other reason.
func awaitDetach(ctx context.Context, tm timing, mustComplete bool, detaches ...func(ctx context.Context) error) (completed []bool, err error) {
	completed = make([]bool, len(detaches))
	deadline := time.Now().Add(tm.eventually)
	for {
		var last error
		for i, detach := range detaches {
			if completed[i] {
				continue
			}
			switch err := detach(ctx); {
			case err == nil:
				completed[i] = true
			case status.Code(err) != codes.Unavailable || eristatus.Reason(err) != "":
				return completed, err
			default:
				last = err
			}
		}
		switch {
		case last == nil:
			return completed, nil
		case time.Now().After(deadline):
			if mustComplete {
				return completed, fmt.Errorf("still UNAVAILABLE after %v, although the guest releases devices: %w", tm.eventually, last)
			}
			return completed, nil
		}
		select {
		case <-ctx.Done():
			return completed, fmt.Errorf("%w (last: %w)", ctx.Err(), last)
		case <-time.After(tm.poll):
		}
	}
}
