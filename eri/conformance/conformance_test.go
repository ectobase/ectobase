// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// fakeConn is a ClientConnInterface that is not comparable.
type fakeConn struct {
	grpc.ClientConnInterface
	_ []string
}

// boxedConn is a ClientConnInterface whose type is comparable but whose
// values can panic when compared (its field holds an uncomparable value).
type boxedConn struct {
	grpc.ClientConnInterface
}

// ptrConn is a ClientConnInterface used by pointer, as *grpc.ClientConn is.
type ptrConn struct{ grpc.ClientConnInterface }

func TestSameConn(t *testing.T) {
	a, b := &ptrConn{}, &ptrConn{}
	for _, tc := range []struct {
		name string
		x, y grpc.ClientConnInterface
		want bool
	}{
		{"the same pointer", a, a, true},
		{"two pointers", a, b, false},
		{"nil", nil, a, false},
		{"uncomparable type", fakeConn{}, fakeConn{}, false},
		{"uncomparable value", boxedConn{fakeConn{}}, boxedConn{fakeConn{}}, false},
		{"different types", a, boxedConn{a}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameConn(tc.x, tc.y); got != tc.want {
				t.Fatalf("sameConn = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSecretsCollectsTheDebugRedactFields(t *testing.T) {
	req := &volumeruntimev1alpha1.CreateVolumeRequest{
		VolumeId: "vol",
		Source: &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{Oci: &volumeruntimev1alpha1.OCIImage{
			Reference:    "registry.example.com/disk:1",
			RegistryAuth: &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "hunter2", IdentityToken: "tok"},
		}}},
	}
	if got, want := secrets(req), []string{"hunter2", "tok"}; !slices.Equal(got, want) {
		t.Fatalf("secrets(CreateVolumeRequest) = %q, want %q", got, want)
	}
	conn := &corev1alpha1.VolumeConnection{Driver: "fake", Handle: "vol", Credential: []byte("key")}
	if got, want := secrets(conn), []string{"key"}; !slices.Equal(got, want) {
		t.Fatalf("secrets(VolumeConnection) = %q, want %q", got, want)
	}
}

// recorder records what cleanup registers and reports.
type recorder struct {
	cleanups []func()
	errors   []string
	fatal    string
}

func (r *recorder) Helper()          {}
func (r *recorder) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }
func (r *recorder) Errorf(f string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(f, args...))
}

func (r *recorder) Fatalf(f string, args ...any) { r.fatal = fmt.Sprintf(f, args...) }

// TestDelegationIsADuty: the suite of a VolumeRuntime or NetworkRuntime fails at an
// endpoint that does not report delegation. It skips nothing for it.
func TestDelegationIsADuty(t *testing.T) {
	for _, reported := range []bool{true, false} {
		r := &recorder{}
		requireDelegation(r, reported)
		if failed := strings.Contains(r.fatal, capability.Delegation); failed == reported {
			t.Errorf("reported %v: failed with %q", reported, r.fatal)
		}
	}
}

func TestCleanupReportsAFailedRelease(t *testing.T) {
	r := &recorder{}
	cleanup(r, newTiming(0, 0, 0, 0), func(context.Context) error { return errors.New("the backend leaked it") })
	cleanup(r, newTiming(0, 0, 0, 0), func(context.Context) error { return nil })
	for _, f := range slices.Backward(r.cleanups) {
		f()
	}
	if len(r.errors) != 1 || !strings.Contains(r.errors[0], "the backend leaked it") {
		t.Fatalf("cleanup reported %q, want one error naming the release's", r.errors)
	}
}

func TestCleanupTakesNotFoundAsReleased(t *testing.T) {
	r := &recorder{}
	cleanup(r, newTiming(0, 0, 0, 0), func(context.Context) error { return status.Error(codes.NotFound, "machine m is gone") })
	r.cleanups[0]()
	if len(r.errors) != 0 {
		t.Fatalf("cleanup reported %q for a resource already gone", r.errors)
	}
}

func TestCleanupWaitsAtLeastTheCallTimeout(t *testing.T) {
	for call, want := range map[time.Duration]time.Duration{
		time.Second: 10 * time.Second, // never shorter than the default 10s
		time.Minute: time.Minute,      // a slow backend's call timeout
	} {
		r := &recorder{}
		var got time.Duration
		cleanup(r, newTiming(call, 0, 0, 0), func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()
			got = time.Until(deadline)
			return nil
		})
		r.cleanups[0]()
		if got > want || got < want-5*time.Second {
			t.Errorf("call timeout %v: the cleanup's deadline is %v away, want %v", call, got, want)
		}
	}
}

func TestPinnedSourceIsConsistent(t *testing.T) {
	const digest = "sha256:" + "ab0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd"
	for ref, want := range map[string]string{
		"registry.example.com/disks/small:1":                    "registry.example.com/disks/small@" + digest,
		"registry.example.com:5000/disks/small":                 "registry.example.com:5000/disks/small@" + digest,
		"registry.example.com:5000/disks/small:1@sha256:" + "0": "registry.example.com:5000/disks/small@" + digest,
		"docker.io/library/debian@sha256:" + "1":                "docker.io/library/debian@" + digest,
	} {
		src := &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{Oci: &volumeruntimev1alpha1.OCIImage{
			Reference: ref, RegistryAuth: &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "hunter22"},
		}}}
		got := pinnedSource(src, digest).GetOci()
		if got.GetReference() != want || got.GetDigest() != digest || got.GetRegistryAuth().GetPassword() != "hunter22" {
			t.Errorf("pinnedSource(%s) = %v, want %s with the digest it pins and the credentials kept", ref, got, want)
		}
		if src.GetOci().GetReference() != ref {
			t.Errorf("pinnedSource changed its source to %v", src)
		}
	}
}

// detachCalls returns a Detach that answers errs in turn, and the last one
// for ever after, and counts its calls.
func detachCalls(errs ...error) (call func(context.Context) error, calls *int) {
	calls = new(int)
	return func(context.Context) error {
		err := errs[min(*calls, len(errs)-1)]
		*calls++
		return err
	}, calls
}

func TestAwaitDetach(t *testing.T) {
	tm := newTiming(time.Second, 300*time.Millisecond, time.Millisecond, 0)
	unavailable := status.Error(codes.Unavailable, "volume data is being removed; retry")
	for _, tc := range []struct {
		name         string
		errs         []error
		mustComplete bool
		completed    bool
		fails        string // a part of the error, "" for none
		maxCalls     int    // 0: any
	}{
		{name: "OK at once", errs: []error{nil}, mustComplete: true, completed: true, maxCalls: 1},
		{name: "UNAVAILABLE until the eject", errs: []error{unavailable, unavailable, nil}, mustComplete: true, completed: true, maxCalls: 3},
		{name: "UNAVAILABLE throughout, with no guest that ejects", errs: []error{unavailable}, mustComplete: false, completed: false},
		{name: "UNAVAILABLE throughout, with a guest that ejects", errs: []error{unavailable}, mustComplete: true, fails: "UNAVAILABLE"},
		{name: "another error", errs: []error{status.Error(codes.Internal, "boom")}, fails: "boom", maxCalls: 1},
		{name: "another error after UNAVAILABLE", errs: []error{unavailable, status.Error(codes.NotFound, "gone")}, fails: "gone", maxCalls: 2},
		{name: "STALE_EPOCH is no retry", errs: []error{eristatus.StaleEpoch("superseded")}, fails: "superseded", maxCalls: 1},
		{name: "UNAVAILABLE with an ERI reason is no retry", errs: []error{eristatus.New(codes.Unavailable, eristatus.ReasonFenced, "fenced")}, fails: "fenced", maxCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call, calls := detachCalls(tc.errs...)
			got, err := awaitDetach(t.Context(), tm, tc.mustComplete, call)
			switch {
			case tc.fails == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.fails != "" && (err == nil || !strings.Contains(err.Error(), tc.fails)):
				t.Fatalf("got error %v, want one naming %q", err, tc.fails)
			case tc.fails == "" && got[0] != tc.completed:
				t.Fatalf("completed = %v, want %v", got[0], tc.completed)
			case tc.maxCalls > 0 && *calls > tc.maxCalls:
				t.Fatalf("Detach was called %d times, want at most %d", *calls, tc.maxCalls)
			}
		})
	}
}

func TestAwaitDetachWaitsTheWholeBound(t *testing.T) {
	tm := newTiming(time.Second, 200*time.Millisecond, 10*time.Millisecond, 0)
	call, _ := detachCalls(status.Error(codes.Unavailable, "retry"))
	start := time.Now()
	if _, err := awaitDetach(t.Context(), tm, false, call); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < tm.eventually {
		t.Fatalf("awaitDetach gave up after %v, before the bound of %v", took, tm.eventually)
	}
}

func TestAwaitDetachWaitsForAllInOneBound(t *testing.T) {
	tm := newTiming(time.Second, 200*time.Millisecond, 10*time.Millisecond, 0)
	unavailable := status.Error(codes.Unavailable, "retry")
	stuck, _ := detachCalls(unavailable)
	ejects, calls := detachCalls(unavailable, nil)
	again, _ := detachCalls(nil)
	start := time.Now()
	got, err := awaitDetach(t.Context(), tm, false, stuck, ejects, again)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []bool{false, true, true}) {
		t.Fatalf("completed = %v, want [false true true]", got)
	}
	if *calls != 2 {
		t.Fatalf("a completed Detach was called %d times, want 2 (no call after its OK)", *calls)
	}
	if took := time.Since(start); took > 2*tm.eventually {
		t.Fatalf("three Detaches took %v, want one bound of %v", took, tm.eventually)
	}
}
