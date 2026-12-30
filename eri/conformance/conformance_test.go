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

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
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

func TestGuestActivationNamesAnAttachedDevice(t *testing.T) {
	const observed = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_OBSERVED
	for _, tc := range []struct {
		name       string
		disk, card string
		valid      bool
	}{
		{"matching", "disk", "card", true},
		{"disk names the card", "card", "card", false},
		{"card names the disk", "disk", "disk", false},
		{"name instead of ID", "data", "data", false},
		{"empty ID", "", "card", false},
		{"ambiguous disk", "both", "card", false},
		{"ambiguous card", "disk", "both", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &machinev1alpha1.Machine{
				Volumes:             []*machinev1alpha1.Volume{{Name: "data", AttachmentId: "disk"}, {}, {AttachmentId: "both"}, {AttachmentId: "both"}},
				Interfaces:          []*machinev1alpha1.Interface{{Name: "data", AttachmentId: "card"}, {AttachmentId: "both"}, {AttachmentId: "both"}},
				VolumeActivation:    map[string]machinev1alpha1.GuestActivation{tc.disk: observed},
				InterfaceActivation: map[string]machinev1alpha1.GuestActivation{tc.card: observed},
			}
			if err := new(machineSuite).checkActivation(m); (err == nil) != tc.valid {
				t.Fatalf("checking the activations: %v, want valid=%t", err, tc.valid)
			}
		})
	}
}

func TestGuestActivationBelongsToTheMachineInTheReply(t *testing.T) {
	first := &machinev1alpha1.Machine{Volumes: []*machinev1alpha1.Volume{{AttachmentId: "first"}}}
	second := &machinev1alpha1.Machine{Volumes: []*machinev1alpha1.Volume{{AttachmentId: "second"}}}
	replies := []any{
		&machinev1alpha1.CreateMachineResponse{Machine: second},
		&machinev1alpha1.GetMachineResponse{Machine: second},
		&machinev1alpha1.UpdatePowerResponse{Machine: second},
		&machinev1alpha1.ListMachinesResponse{Machines: []*machinev1alpha1.Machine{first, second}},
	}
	for _, reply := range replies {
		if err := new(machineSuite).checkActivations(reply); err != nil {
			t.Errorf("%T from a runtime that cannot tell: %v", reply, err)
		}
	}
	second.VolumeActivation = map[string]machinev1alpha1.GuestActivation{"first": machinev1alpha1.GuestActivation_GUEST_ACTIVATION_OBSERVED}
	for _, reply := range replies {
		if err := new(machineSuite).checkActivations(reply); err == nil {
			t.Errorf("%T accepted an activation from another machine", reply)
		}
	}
}

func TestGuestActivationOnlyWarnsAboutARunningGuest(t *testing.T) {
	const notSeen = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED
	for _, tc := range []struct {
		name   string
		change func(*machinev1alpha1.Machine)
		valid  bool
	}{
		{"running", func(*machinev1alpha1.Machine) {}, true},
		{"paused", func(m *machinev1alpha1.Machine) { m.State = machinev1alpha1.MachineState_MACHINE_STATE_PAUSED }, false},
		{"receiving", func(m *machinev1alpha1.Machine) { m.Mode = target }, false},
		{"in flight", func(m *machinev1alpha1.Machine) {
			m.Migration = &machinev1alpha1.MigrationStatus{Phase: phaseRunning}
		}, false},
		{"cancelling", func(m *machinev1alpha1.Machine) {
			m.Migration = &machinev1alpha1.MigrationStatus{Phase: phaseCancelRequested}
		}, false},
		{"failed before transfer", func(m *machinev1alpha1.Machine) {
			m.Migration = &machinev1alpha1.MigrationStatus{Phase: phaseFailed}
		}, true},
		{"uncertain handover", func(m *machinev1alpha1.Machine) {
			m.Migration = &machinev1alpha1.MigrationStatus{Phase: phaseFailed, TransferStarted: true}
		}, false},
		{"handed over", func(m *machinev1alpha1.Machine) {
			m.Migration = &machinev1alpha1.MigrationStatus{Phase: phaseSucceeded}
		}, false},
		{"unknown on a target", func(m *machinev1alpha1.Machine) {
			m.Mode = target
			m.InterfaceActivation["card"] = 99
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &machinev1alpha1.Machine{
				Mode: active, State: machinev1alpha1.MachineState_MACHINE_STATE_RUNNING,
				Interfaces:          []*machinev1alpha1.Interface{{Name: "eth0", AttachmentId: "card"}},
				InterfaceActivation: map[string]machinev1alpha1.GuestActivation{"card": notSeen},
			}
			tc.change(m)
			if err := new(machineSuite).checkActivation(m); (err == nil) != tc.valid {
				t.Fatalf("checking the activations: %v, want valid=%t", err, tc.valid)
			}
		})
	}
}

func TestGuestActivationAfterPromotion(t *testing.T) {
	const pending = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED
	const observed = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_OBSERVED
	s := &machineSuite{specs: map[string]*machinev1alpha1.MachineSpec{
		"src": {
			Volumes:    []*machinev1alpha1.Volume{{Name: "root", AttachmentId: "source-disk"}},
			Interfaces: []*machinev1alpha1.Interface{{Name: "eth0", AttachmentId: "source-card"}},
		},
		"dst": {
			Volumes:    []*machinev1alpha1.Volume{{Name: "root", AttachmentId: "disk"}},
			Interfaces: []*machinev1alpha1.Interface{{Name: "eth0", AttachmentId: "card"}},
		},
	}}
	for _, tc := range []struct {
		name       string
		disk, card machinev1alpha1.GuestActivation
		wantError  string
		later      bool
	}{
		{"inherited disk", pending, observed, "volume", false},
		{"inherited card", observed, pending, "interface", false},
		{"activated", observed, observed, "", false},
		{"unknown", 0, 99, "", false},
		{"later disk with the old name", pending, observed, "", true},
		{"later card with the old name", observed, pending, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			diskID, cardID := "disk", "card"
			if tc.later {
				diskID, cardID = "later-disk", "later-card"
			}
			m := &machinev1alpha1.Machine{
				Ref: machineRef("dst", "vm", 2), Mode: active, State: machinev1alpha1.MachineState_MACHINE_STATE_RUNNING,
				Volumes:             []*machinev1alpha1.Volume{{Name: "root", AttachmentId: diskID}},
				Interfaces:          []*machinev1alpha1.Interface{{Name: "eth0", AttachmentId: cardID}},
				VolumeActivation:    map[string]machinev1alpha1.GuestActivation{diskID: tc.disk},
				InterfaceActivation: map[string]machinev1alpha1.GuestActivation{cardID: tc.card},
			}
			for _, reply := range []any{
				&machinev1alpha1.PromoteResponse{Machine: m},
				&machinev1alpha1.GetMachineResponse{Machine: m},
				&machinev1alpha1.ListMachinesResponse{Machines: []*machinev1alpha1.Machine{m}},
			} {
				err := s.checkActivations(reply)
				if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
					t.Errorf("%T: got %v, want error about %q", reply, err, tc.wantError)
				}
			}
		})
	}
}

func TestGuestActivationOnTheWire(t *testing.T) {
	// Machine fields 12 and 13 are map entries for disk d and interface i.
	var m machinev1alpha1.Machine
	wire := []byte("\x62\x05\x0a\x01d\x10\x01\x6a\x05\x0a\x01i\x10\x02")
	if err := proto.Unmarshal(wire, &m); err != nil {
		t.Fatal(err)
	}
	if m.GetVolumeActivation()["d"] != machinev1alpha1.GuestActivation_GUEST_ACTIVATION_OBSERVED ||
		m.GetInterfaceActivation()["i"] != machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED ||
		m.GetVolumeActivation()["absent"] != machinev1alpha1.GuestActivation_GUEST_ACTIVATION_UNSPECIFIED {
		t.Fatal("guest activation must preserve the field numbers and the three meanings on the wire")
	}
}

func TestGuestDataKeepsItsWireField(t *testing.T) {
	// MachineSpec encoded by a caller that knows field 3 as ignition.
	var spec machinev1alpha1.MachineSpec
	if err := proto.Unmarshal([]byte("\x1a\x04a\x00b\n"), &spec); err != nil {
		t.Fatal(err)
	}
	m := spec.ProtoReflect()
	field := m.Descriptor().Fields().ByName("user_data")
	if field == nil || field.Number() != 3 || field.Kind() != protoreflect.BytesKind || string(m.Get(field).Bytes()) != "a\x00b\n" {
		t.Fatal("MachineSpec.user_data must read the original bytes at field 3")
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
	machine := &machinev1alpha1.CreateMachineRequest{Spec: &machinev1alpha1.MachineSpec{
		UserData: []byte("#cloud-config\npassword: test-only\n"),
	}}
	if !slices.Equal(secrets(machine), []string{"#cloud-config\npassword: test-only\n"}) {
		t.Fatal("CreateMachine does not mark guest user data as secret")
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

func TestMachineRuntimeChecksPartOfTheTestSeed(t *testing.T) {
	const marker = "eri-conformance-secret"
	const encoded = "ZXJpLWNvbmZvcm1hbmNlLXNlY3JldA=="
	s := &machineSuite{sentSecretsByTest: make(map[*testing.T][]string)}
	empty := &machinev1alpha1.CreateMachineRequest{}
	s.noteSecrets(t, empty)
	if err := checkEcho(s.sentSecrets(t), nil, "GetMachine", marker); err != nil {
		t.Fatal("checked a marker before sending it")
	}

	// A repeat supplies a seed. A later call can quote one value from it
	// even after another repeat omits the seed.
	s.noteSecrets(t, &machinev1alpha1.CreateMachineRequest{Spec: &machinev1alpha1.MachineSpec{
		UserData: []byte("#cloud-config\n# " + marker + "\n"),
	}})
	s.noteSecrets(t, empty)
	for _, text := range []string{marker, encoded} {
		err := checkEcho(s.sentSecrets(t), nil, "GetMachine", "could not move "+text)
		if err == nil {
			t.Fatal("accepted a reply containing the marker alone")
		}
		if strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), encoded) {
			t.Fatal("the failure itself repeats the marker")
		}
	}
	t.Run("another row", func(t *testing.T) {
		s.noteSecrets(t, empty)
		if err := checkEcho(s.sentSecrets(t), nil, "GetMachine", marker); err != nil {
			t.Fatal("checked a marker from another row")
		}
	})
}

func TestNoEchoDoesNotRepeatLeakedUserData(t *testing.T) {
	const data = "#cloud-config\npassword: test-only\n"
	const encoded = "I2Nsb3VkLWNvbmZpZwpwYXNzd29yZDogdGVzdC1vbmx5Cg=="
	req := &machinev1alpha1.CreateMachineRequest{Spec: &machinev1alpha1.MachineSpec{UserData: []byte(data)}}
	conflict, err := status.New(codes.AlreadyExists, "conflict").WithDetails(&errdetails.ErrorInfo{
		Reason: eristatus.ReasonConflict, Metadata: map[string]string{"value": encoded},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		err  error
		text string
	}{
		{"error", errors.New("invalid data: " + data), ""},
		{"answer", nil, "cannot migrate " + data},
		{"protobuf text", fmt.Errorf("invalid user data: %q", data), ""},
		{"protobuf JSON", nil, `{"userData":"` + encoded + `"}`},
		{"gRPC details", conflict.Err(), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leak := checkEcho(secrets(req), tc.err, "MachineRuntime", tc.text)
			if leak == nil {
				t.Fatal("accepted leaked user data")
			}
			if strings.Contains(leak.Error(), "test-only") || strings.Contains(leak.Error(), encoded) {
				t.Fatal("the failure itself leaks user data")
			}
		})
	}
	expectNoEcho(t, req, errors.New("invalid user data"), "MachineRuntime", "cannot migrate")
}

// TestADutyIsRequired: the suite fails at an endpoint that does not report a capability that
// is a duty. It skips nothing for it.
func TestADutyIsRequired(t *testing.T) {
	for _, reported := range []bool{true, false} {
		r := &recorder{}
		requireDuty(r, reported, capability.SubjectFencing, "NetworkRuntime")
		if failed := strings.Contains(r.fatal, capability.SubjectFencing); failed == reported {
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
