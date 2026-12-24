// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/conformance"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

func TestVolumeRuntimeConformance(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.SetSourceSize(oversized, 2*conformance.DefaultVolumeSize)
	runVolumeRuntimeConformance(t, f, nil)
}

// TestVolumeRuntimeConformanceFailedTooLarge runs the suite against a fake
// that finds an oversized source during the import, the FAILED form of
// SOURCE_TOO_LARGE, where TestVolumeRuntimeConformance refuses it at create.
func TestVolumeRuntimeConformanceFailedTooLarge(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.FailImport(oversized, eristatus.ReasonSourceTooLarge, "the disk is 2 GiB, more than the volume's 1 GiB")
	runVolumeRuntimeConformance(t, f, nil)
}

// TestVolumeRuntimeConformanceNeedsStatements runs the suite against the other
// kind of backend: a client goes on writing until its host says it let go, or a
// Fence excludes it.
func TestVolumeRuntimeConformanceNeedsStatements(t *testing.T) {
	f, cas := fake.NewVolumeRuntime(), fake.NewCellCAs()
	f.SetSourceSize(oversized, 2*conformance.DefaultVolumeSize)
	f.NeedStatements(cas.Roots)
	runVolumeRuntimeConformance(t, f, releaseFixture(f, cas))
}

// releaseFixture speaks for the hosts of f, which needs statements signed by cas.
func releaseFixture(f *fake.VolumeRuntime, cas *fake.CellCAs) *conformance.ReleaseFixture {
	return &conformance.ReleaseFixture{
		Sign: func(t *testing.T, cellUID string, st *corev1alpha1.ReleaseStatement) *corev1alpha1.SignedStatement {
			t.Helper()
			signed, err := cas.Signer(cellUID, st.GetHost().GetName()).Sign(st)
			if err != nil {
				t.Fatal(err)
			}
			return signed
		},
		Connect: func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, credential []byte) string {
			t.Helper()
			name := "client-" + rand.Text()
			if err := f.Connect(req.GetAttachmentId(), name, credential); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { f.Disconnect(name) })
			return name
		},
		Exclusions: func(_ *testing.T, volumeID string) []string { return f.Exclusions(volumeID) },
		HoldExclusion: func(_ *testing.T, volumeID string) func() {
			f.HoldExclusion(volumeID, true)
			return func() { f.HoldExclusion(volumeID, false) }
		},
		HoldPromotion: func(_ *testing.T, id string) func() {
			f.HoldPromotion(id, true)
			return func() { f.HoldPromotion(id, false) }
		},
	}
}

// oversized is the reference of a disk larger than a conformance volume.
const oversized = "registry.example.com/disks/too-large:1"

// runVolumeRuntimeConformance runs the VolumeRuntime suite against f, with
// every source the fixture can name, and checks that it leaks nothing. with may
// change the fixture.
func runVolumeRuntimeConformance(t *testing.T, f *fake.VolumeRuntime, release *conformance.ReleaseFixture, with ...func(*conformance.VolumeRuntimeFixture)) {
	t.Helper()
	// Long enough for the rows that need an import still running to find
	// it, short enough for the suite.
	f.SetImportDelay(200 * time.Millisecond)
	unpullable := "registry.example.com/disks/missing:1"
	f.FailImport(unpullable, "", "manifest unknown")
	f.ShowAddressFences()
	invalid := "registry.example.com/disks/backed:1"
	f.FailImport(invalid, eristatus.ReasonSourceInvalid, "the disk has a backing file")
	fixture := conformance.VolumeRuntimeFixture{
		Dial:             dialer(fake.Serve(t, f.Register)),
		Source:           ociSource("registry.example.com/disks/small:1"),
		OtherSource:      ociSource("registry.example.com/disks/other:1"),
		OversizedSource:  ociSource(oversized),
		UnpullableSource: ociSource(unpullable),
		InvalidSource:    ociSource(invalid),
		OpenIncident: func(_ *testing.T, scope, volumeID string, host *corev1alpha1.HostIncarnation) func() {
			target := map[string]string{fake.IncidentScopeVolume: volumeID, fake.IncidentScopeHost: host.GetUid()}[scope]
			f.Hosts.OpenIncident("conformance", scope, target)
			return func() { f.Hosts.CloseIncident("conformance") }
		},
		HoldRevocation: func(_ *testing.T, id string) func() {
			f.HoldRevocation(id, true)
			return func() { f.HoldRevocation(id, false) }
		},
		CredentialWorks: func(_ *testing.T, id string, credential []byte) bool {
			return f.CheckCredential(id, credential) == nil
		},
		Release:      release,
		Restart:      func(*testing.T) { f.Restart() },
		Eventually:   5 * time.Second,
		PollInterval: 20 * time.Millisecond,
	}
	for _, change := range with {
		change(&fixture)
	}
	conformance.VolumeRuntime(t, fixture)
	expectClean(t, f)
}

func TestVolumeRuntimeFakeConnection(t *testing.T) {
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, fake.NewVolumeRuntime().Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}); err != nil {
		t.Fatal(err)
	}
	resp, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
		AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
	})
	if err != nil {
		t.Fatal(err)
	}
	conn := resp.GetConnection()
	if conn.GetDriver() != "fake" || conn.GetHandle() != "vol" || len(conn.GetCredential()) != 0 {
		t.Fatalf("connection %v, want driver fake, handle vol and no credential", conn)
	}

	_, err = c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{AttachmentId: "x", VolumeId: "vol", Epoch: 2})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Publish with GRANT_MODE_UNSPECIFIED: got %v, want InvalidArgument", err)
	}
}

func TestVolumeRuntimeFakeCreateAfterExpand(t *testing.T) {
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, fake.NewVolumeRuntime().Register))
	create := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}
	if _, err := c.CreateVolume(t.Context(), create); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: "vol", SizeBytes: 20}); err != nil {
		t.Fatal(err)
	}
	// A retried CreateVolume matches the size it was created with and
	// reports the current size.
	resp, err := c.CreateVolume(t.Context(), create)
	if err != nil {
		t.Fatalf("retried CreateVolume after ExpandVolume: %v", err)
	}
	if resp.GetVolume().GetSizeBytes() != 20 {
		t.Fatalf("retried CreateVolume reports size %d, want the expanded 20", resp.GetVolume().GetSizeBytes())
	}
	// Shrinking is outside the ERI contract (no reason covers it); the fake
	// rejects it as InvalidArgument.
	_, err = c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: "vol", SizeBytes: 15})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ExpandVolume to a smaller size: got %v, want InvalidArgument", err)
	}
}

// TestVolumeRuntimeUsable pins what the golden path's monitor relies on: an
// attachment is usable while it is published and neither superseded by a
// later epoch, nor fenced, nor unpublished.
func TestVolumeRuntimeUsable(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}); err != nil {
		t.Fatal(err)
	}
	publish := func(id string, epoch int64) {
		t.Helper()
		if _, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
			AttachmentId: id, VolumeId: "vol", Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
		}); err != nil {
			t.Fatalf("Publish(%s@%d): %v", id, epoch, err)
		}
	}

	if f.Usable("a1") {
		t.Fatal("an attachment never published is usable")
	}
	publish("a1", 1)
	if !f.Usable("a1") {
		t.Fatal("a published attachment is not usable")
	}
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 1, Reason: "HostLost"}); err != nil {
		t.Fatal(err)
	}
	if f.Usable("a1") {
		t.Fatal("a fenced attachment is usable")
	}
	publish("a2", 2)
	if !f.Usable("a2") {
		t.Fatal("an attachment above the fence is not usable")
	}
	publish("a3", 3)
	if f.Usable("a2") {
		t.Fatal("an attachment superseded by a later epoch is usable")
	}
	if _, err := c.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: "a3", VolumeId: "vol", Epoch: 3}); err != nil {
		t.Fatal(err)
	}
	if f.Usable("a3") {
		t.Fatal("an unpublished attachment is usable")
	}
}

// ociSource is a source importing the OCI disk artifact at ref.
func ociSource(ref string) *volumeruntimev1alpha1.VolumeSource {
	return &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{
		Oci: &volumeruntimev1alpha1.OCIImage{Reference: ref},
	}}
}

// settled polls CreateVolume with req until the volume leaves PROVISIONING,
// and returns it.
func settled(t *testing.T, c volumeruntimev1alpha1.VolumeRuntimeClient, req *volumeruntimev1alpha1.CreateVolumeRequest) *volumeruntimev1alpha1.VolumeInfo {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := c.CreateVolume(t.Context(), req)
		if err != nil {
			t.Fatalf("CreateVolume: %v", err)
		}
		if v := resp.GetVolume(); v.GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatal("the import did not settle within 5s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestVolumeRuntimeWithoutASourceIsReadyAtOnce(t *testing.T) {
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, fake.NewVolumeRuntime().Register))
	resp, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetVolume().GetState(); got != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
		t.Fatalf("state %v, want READY", got)
	}
}

func TestVolumeRuntimeImportsASource(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.ImportDelay = 300 * time.Millisecond
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	ref := "registry.example.com/disks/ubuntu:24.04"
	create := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10, Source: ociSource(ref)}
	create.GetSource().GetOci().RegistryAuth = &volumeruntimev1alpha1.RegistryAuth{Username: "alice", Password: "pw"}

	resp, err := c.CreateVolume(t.Context(), create)
	if err != nil {
		t.Fatal(err)
	}
	if v := resp.GetVolume(); v.GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING || !strings.Contains(v.GetMessage(), ref) {
		t.Fatalf("first CreateVolume answered %v, want PROVISIONING naming %s", v, ref)
	}
	publish := &volumeruntimev1alpha1.PublishRequest{AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}
	if _, err := c.Publish(t.Context(), publish); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Publish while PROVISIONING: %v, want FailedPrecondition", err)
	}

	// Rotated credentials are the same source.
	rotated := proto.CloneOf(create)
	rotated.GetSource().GetOci().RegistryAuth = &volumeruntimev1alpha1.RegistryAuth{IdentityToken: "tok"}
	if v := settled(t, c, rotated); v.GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
		t.Fatalf("the import ended %v (%q), want READY", v.GetState(), v.GetMessage())
	}
	if _, err := c.Publish(t.Context(), publish); err != nil {
		t.Fatalf("Publish once READY: %v", err)
	}
	if got := f.Source("vol").GetOci().GetRegistryAuth().GetUsername(); got != "alice" {
		t.Errorf("the fake recorded the user %q, want alice from the first CreateVolume", got)
	}

	other := proto.CloneOf(create)
	other.Source = ociSource("registry.example.com/disks/debian:13")
	if _, err := c.CreateVolume(t.Context(), other); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Errorf("another source: %v, want CONFLICT", err)
	}
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10}); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Errorf("no source: %v, want CONFLICT", err)
	}
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "plain", SizeBytes: 10}); err != nil {
		t.Fatal(err)
	}
	added := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "plain", SizeBytes: 10, Source: ociSource(ref)}
	if _, err := c.CreateVolume(t.Context(), added); eristatus.Reason(err) != eristatus.ReasonConflict {
		t.Errorf("a source added to an empty volume: %v, want CONFLICT", err)
	}
}

func TestVolumeRuntimeFailedImport(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.FailImport("registry.example.com/disks/huge:1", eristatus.ReasonSourceTooLarge, "the disk is 2 TiB")
	f.FailImport("registry.example.com/disks/gone:1", "", "manifest unknown")
	f.FailImport("registry.example.com/disks/backed:1", eristatus.ReasonSourceInvalid, "the disk has a backing file")
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	for _, tc := range []struct{ ref, reason, message string }{
		{"registry.example.com/disks/huge:1", eristatus.ReasonSourceTooLarge, "the disk is 2 TiB"},
		{"registry.example.com/disks/backed:1", eristatus.ReasonSourceInvalid, "the disk has a backing file"},
		{"registry.example.com/disks/gone:1", "", "manifest unknown"},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			create := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: tc.ref, SizeBytes: 10, Source: ociSource(tc.ref)}
			resp, err := c.CreateVolume(t.Context(), create)
			if err != nil || resp.GetVolume().GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING {
				t.Fatalf("first CreateVolume = %v, %v; want PROVISIONING", resp, err)
			}
			v := settled(t, c, create)
			if v.GetState() != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED || v.GetReason() != tc.reason || v.GetMessage() != tc.message {
				t.Fatalf("the import ended %v, want FAILED with reason %q and message %q", v, tc.reason, tc.message)
			}
			_, err = c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
				AttachmentId: "att-" + tc.ref, VolumeId: tc.ref, Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("Publish of a FAILED volume: %v, want FailedPrecondition", err)
			}
		})
	}
}

func TestVolumeRuntimeSourceTooLargeAtCreate(t *testing.T) {
	f := fake.NewVolumeRuntime()
	ref := "registry.example.com/disks/ubuntu:24.04"
	f.SetSourceSize(ref, 20)
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))

	_, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "small", SizeBytes: 10, Source: ociSource(ref)})
	if status.Code(err) != codes.InvalidArgument || eristatus.Reason(err) != eristatus.ReasonSourceTooLarge {
		t.Fatalf("a 20-byte disk into a 10-byte volume: %v, want InvalidArgument with SOURCE_TOO_LARGE", err)
	}
	if ids := f.VolumeIDs(); len(ids) != 0 {
		t.Fatalf("the fake holds %v after a refused create", ids)
	}
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "fits", SizeBytes: 20, Source: ociSource(ref)}); err != nil {
		t.Fatalf("a disk that fits: %v", err)
	}
}

func TestVolumeRuntimeAdvertisesOCIDisk(t *testing.T) {
	info, err := identityv1alpha1.NewIdentityClient(fake.Serve(t, fake.NewVolumeRuntime().Register)).
		GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := info.GetCapabilities()["eri.ectobase.dev/volume-sources"]; got != "oci-disk" {
		t.Fatalf("volume-sources = %q, want oci-disk", got)
	}
}

// TestVolumeRuntimeConformanceWithoutSources runs the suite against a fake
// that does not advertise oci-disk: it refuses a source with UNSUPPORTED.
func TestVolumeRuntimeConformanceWithoutSources(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.SetCapability("eri.ectobase.dev/volume-sources", "")
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)),
		Restart: func(*testing.T) { f.Restart() }, NoAddressFencing: true})
	expectClean(t, f)
}

// TestVolumeRuntimeConformanceWithoutDelegation: a provider without the
// capability refuses Delegate and passes the rest.
func TestVolumeRuntimeConformanceWithoutDelegation(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.SetCapability(capability.Delegation, "")
	f.ShowAddressFences()
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register))})
	expectClean(t, f)
}

// TestVolumeRuntimeConformanceExcludesWithoutAddresses runs the suite against a
// fake that needs no address of a lost host to exclude its clients.
func TestVolumeRuntimeConformanceExcludesWithoutAddresses(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.ShowAddressFences()
	f.ExcludeWithoutAddresses()
	conformance.VolumeRuntime(t, conformance.VolumeRuntimeFixture{Dial: dialer(fake.Serve(t, f.Register)),
		Restart: func(*testing.T) { f.Restart() }, ExcludesWithoutAddresses: true})
	expectClean(t, f)
}

// TestFenceExcludesEveryAddressOfAHost: a client may use any address its host
// was authorized with, so naming one of two is not enough; a second Fence may
// name the other.
func TestFenceExcludesEveryAddressOfAHost(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	ctx := t.Context()
	if _, err := c.CreateVolume(ctx, &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	hold := func(epoch int64, addresses ...string) {
		t.Helper()
		id := fmt.Sprintf("att-%d", epoch)
		if _, err := c.Publish(ctx, &volumeruntimev1alpha1.PublishRequest{AttachmentId: id, VolumeId: "vol", Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.AuthorizeHost(ctx, &volumeruntimev1alpha1.AuthorizeHostRequest{AttachmentId: id, VolumeId: "vol", Epoch: epoch, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Host: &corev1alpha1.HostIncarnation{Name: id, Uid: id}, Addresses: addresses,
			CellUid: "cell", InstanceUid: id, MachineEpoch: epoch, BindingRevision: 1}); err != nil {
			t.Fatal(err)
		}
	}
	fence := func(epoch int64, required bool, addresses ...string) string {
		_, err := c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: epoch, Reason: "HostLost", HostExclusionRequired: required, HostAddresses: addresses})
		return eristatus.Reason(err)
	}
	hold(1, "192.0.2.1", "2001:db8::1")
	if got := fence(1, true, "192.0.2.1"); got != eristatus.ReasonHostAddressesRequired {
		t.Errorf("a Fence with one of the host's two addresses: %q", got)
	}
	if got := fence(1, true, "2001:db8::1"); got != "" {
		t.Errorf("a Fence with the other one after it: %q", got)
	}

	// A holder an earlier Fence was OK for is no matter of the next one's.
	hold(2, "192.0.2.2")
	if got := fence(2, false); got != "" {
		t.Errorf("a Fence of a live host: %q", got)
	}
	hold(3, "192.0.2.3")
	if got := fence(3, true, "192.0.2.3"); got != "" {
		t.Errorf("a Fence of the next host, lost: %q", got)
	}
}

// TestVolumeRuntimePublishSettlesAnImport pins that Publish, like
// CreateVolume, settles an import that is due: a caller need not poll
// CreateVolume once more before it publishes.
func TestVolumeRuntimePublishSettlesAnImport(t *testing.T) {
	f := fake.NewVolumeRuntime()
	f.ImportDelay = 50 * time.Millisecond
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	create := &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 10, Source: ociSource("registry.example.com/disks/ubuntu:24.04")}
	if _, err := c.CreateVolume(t.Context(), create); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * f.ImportDelay)
	if _, err := c.Publish(t.Context(), &volumeruntimev1alpha1.PublishRequest{
		AttachmentId: "att", VolumeId: "vol", Epoch: 1, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
	}); err != nil {
		t.Fatalf("Publish after the import was due, with no CreateVolume in between: %v", err)
	}
}

// TestVolumeRuntimeRecordsFencedHostAddresses: the fake records the host
// addresses of every Fence of a volume, so tests can check they were passed
// through; a Fence of a live host's epoch carries none.
func TestVolumeRuntimeRecordsFencedHostAddresses(t *testing.T) {
	f := fake.NewVolumeRuntime()
	c := volumeruntimev1alpha1.NewVolumeRuntimeClient(fake.Serve(t, f.Register))
	if _, err := c.CreateVolume(t.Context(), &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: "vol", SizeBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	if got := f.FencedHostAddresses("vol"); len(got) != 0 {
		t.Fatalf("FencedHostAddresses before any Fence = %v, want none", got)
	}
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "vol", UpToEpoch: 1, Reason: "Manual"}); err != nil {
		t.Fatal(err)
	}
	if got := f.FencedHostAddresses("vol"); len(got) != 0 {
		t.Fatalf("FencedHostAddresses after a Fence without addresses = %v, want none", got)
	}
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{
		VolumeId: "vol", UpToEpoch: 2, Reason: "HostLost", HostAddresses: []string{"10.0.0.2", "fd00:10::1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{
		VolumeId: "vol", UpToEpoch: 2, Reason: "HostLost", HostAddresses: []string{"10.0.0.1", "10.0.0.2"},
	}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.FencedHostAddresses("vol"), []string{"10.0.0.1", "10.0.0.2", "fd00:10::1"}; !slices.Equal(got, want) {
		t.Fatalf("FencedHostAddresses = %v, want %v", got, want)
	}
	if got := f.FencedHostAddresses("other"); len(got) != 0 {
		t.Fatalf("FencedHostAddresses of a volume never fenced = %v, want none", got)
	}
}
