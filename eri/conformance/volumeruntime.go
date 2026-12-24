// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// DefaultVolumeSize is the size conformance volumes are created with unless
// the fixture says otherwise. It is a whole GiB, so backends that round sizes
// up still return it.
const DefaultVolumeSize = 1 << 30

// volumeSourcesCapability is the Identity capability key a VolumeRuntime
// lists the volume source kinds it imports under, comma-separated.
const volumeSourcesCapability = "eri.ectobase.dev/volume-sources"

// ociDiskSource is the volume source kind of an OCI disk artifact,
// VolumeSource.oci.
const ociDiskSource = "oci-disk"

// VolumeRuntimeFixture is how the VolumeRuntime suite reaches a provider.
type VolumeRuntimeFixture struct {
	// Dial connects to the VolumeRuntime server. Required.
	Dial Dialer
	// VolumeSize is the size, in bytes, of the volumes the suite creates.
	// ExpandVolume grows them to twice that. Default: DefaultVolumeSize.
	VolumeSize int64
	// Parameters are passed to every CreateVolume, e.g. a pool. Optional.
	Parameters map[string]string
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
	// Source is a source the backend can import into a volume of
	// VolumeSize. The source rows create volumes from it; without it they
	// are skipped. The credential rotation row repeats its CreateVolume with
	// made-up registry_auth, which a backend uses only to resume an
	// interrupted import.
	Source *volumeruntimev1alpha1.VolumeSource
	// OtherSource is a second importable source, other than Source. The
	// CONFLICT row's change of source needs it, and skips that part without it.
	OtherSource *volumeruntimev1alpha1.VolumeSource
	// OversizedSource is a source whose disk is larger than VolumeSize. The
	// SOURCE_TOO_LARGE row is skipped without it.
	OversizedSource *volumeruntimev1alpha1.VolumeSource
	// UnpullableSource is a source the backend cannot pull, e.g. a
	// reference to a manifest the registry does not have. The
	// unpullable-source row is skipped without it.
	UnpullableSource *volumeruntimev1alpha1.VolumeSource
	// InvalidSource is a source the backend can pull but refuses as no
	// acceptable disk, e.g. a qcow2 with a backing file, or a disk whose
	// size is not the one annotated. The SOURCE_INVALID row is skipped
	// without it.
	InvalidSource *volumeruntimev1alpha1.VolumeSource
	// HostAddresses are storage-network addresses (plain IPs) of the hosts
	// the suite authorizes attachments on. Default: documentation addresses
	// (RFC 5737, RFC 3849), which no client uses.
	HostAddresses []string
	// OpenIncident opens an integrity incident that covers volume
	// volumeID, host with the provider, or the provider (IncidentScopes),
	// and returns what closes it. The incident row is skipped without it.
	OpenIncident func(t *testing.T, scope, volumeID string, host *corev1alpha1.HostIncarnation) func()
	// HoldRevocation keeps the backend from completing the revocation of
	// attachmentID's earlier credential until the returned function is
	// called. The PREVIOUS_BINDING_NOT_REVOKED row is skipped without it.
	HoldRevocation func(t *testing.T, attachmentID string) func()
	// CredentialWorks reports whether the backend still accepts
	// credential for attachmentID. The rows that check that a credential is
	// revoked do so only with it.
	CredentialWorks func(t *testing.T, attachmentID string, credential []byte) bool
	// Release speaks for the hosts, on a backend that needs their word to
	// release a holder. Without it the suite expects a backend whose own
	// revocation is final, and Unpublish OK without a statement.
	Release *ReleaseFixture
	// Restart restarts the backend's process on the same storage and returns
	// once it serves again; the suite dials again after it. Required of a
	// backend that advertises delegation.
	Restart func(t *testing.T)
	// NoAddressFencing: the backend ignores FenceRequest.host_addresses. The
	// delegation rows on them are skipped then.
	NoAddressFencing bool
	// ExcludesWithoutAddresses: a Fence with host_exclusion_required needs no
	// address of the lost host, as the backend cuts off the clients of a fenced
	// holder by what it knows itself. Any other backend answers such a Fence
	// without an address with HOST_ADDRESSES_REQUIRED.
	ExcludesWithoutAddresses bool
	// Generations are the moments and endpoints that the generation rows need of a
	// backend that declares generation-fencing.
	Generations GenerationFixture
	// Eventually bounds how long an import may take to reach READY or
	// FAILED. Default: DefaultEventually.
	Eventually time.Duration
	// PollInterval is how often an import's state is polled. Default:
	// DefaultPollInterval.
	PollInterval time.Duration
}

// IncidentScopes are the scopes VolumeRuntimeFixture.OpenIncident is asked
// for.
var IncidentScopes = []string{"Volume", "Host", "Provider"}

// VolumeRuntime checks a VolumeRuntime endpoint against ERI spec §3, as
// revised by §7. It is backend tier: Publish acquires, Unpublish cleans up,
// and Fence fences. With a Source, it also checks that CreateVolume imports
// asynchronously and idempotently, and that Publish waits for READY. The
// AuthorizeHost rows check that a credential is issued for one host binding
// at a time, and never by Publish. The delegation rows run against a backend
// that reports the delegation capability; one that does not must refuse
// Delegate.
func VolumeRuntime(t *testing.T, f VolumeRuntimeFixture) {
	required(t, "VolumeRuntimeFixture", "Dial", f.Dial == nil)
	tm := newTiming(f.CallTimeout, f.Eventually, f.PollInterval, 0)
	size := f.VolumeSize
	if size <= 0 {
		size = DefaultVolumeSize
	}
	sd := volumeruntimev1alpha1.File_ectobase_eri_volumeruntime_v1alpha1_volumeruntime_proto.Services().ByName("VolumeRuntime")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	if f.Release != nil {
		required(t, "ReleaseFixture", "Sign", f.Release.Sign == nil)
		required(t, "ReleaseFixture", "Exclusions", f.Release.Connect != nil && f.Release.Exclusions == nil)
	}
	raw := func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient {
		return volumeruntimev1alpha1.NewVolumeRuntimeClient(connect(t, f.Dial, tm.call))
	}
	hosts := newHosts(f.Release)
	client := func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient { return hosts.client(t, raw(t)) }
	createReq := func(id string, size int64) *volumeruntimev1alpha1.CreateVolumeRequest {
		return &volumeruntimev1alpha1.CreateVolumeRequest{VolumeId: id, SizeBytes: size, Parameters: f.Parameters}
	}
	// deleteLater registers the deletion of volume id.
	deleteLater := func(t *testing.T, id string) {
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: id})
			return err
		})
	}
	// newVolume creates a volume no other subtest uses and returns its id.
	newVolume := func(t *testing.T) string {
		t.Helper()
		id := unique("vol")
		deleteLater(t, id)
		_, err := client(t).CreateVolume(t.Context(), createReq(id, size))
		expectOK(t, err, "CreateVolume")
		return id
	}
	publish := func(t *testing.T, req *volumeruntimev1alpha1.PublishRequest) (*volumeruntimev1alpha1.PublishResponse, error) {
		t.Helper()
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
			return err
		})
		resp, err := c.Publish(t.Context(), req)
		if err == nil && resp.GetConnection() == nil {
			t.Fatalf("Publish returned no connection (%v)", resp)
		}
		if len(resp.GetConnection().GetCredential()) > 0 {
			t.Fatal("Publish returned a credential: only AuthorizeHost issues one")
		}
		return resp, err
	}
	unpublish := func(t *testing.T, vol, id string, epoch int64) error {
		t.Helper()
		_, err := client(t).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, VolumeId: vol, Epoch: epoch})
		return err
	}
	deleteVolume := func(t *testing.T, vol string) error {
		t.Helper()
		_, err := client(t).DeleteVolume(t.Context(), &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: vol})
		return err
	}
	checkVolume := func(t *testing.T, info *volumeruntimev1alpha1.VolumeInfo, id string, size int64, what string) {
		t.Helper()
		if info.GetVolumeId() != id {
			t.Fatalf("%s returned volume %q, want %q", what, info.GetVolumeId(), id)
		}
		if info.GetSizeBytes() < size {
			t.Fatalf("%s returned size %d, want at least %d", what, info.GetSizeBytes(), size)
		}
	}

	t.Run("CreateVolume is idempotent", func(t *testing.T) {
		c, id := client(t), unique("vol")
		deleteLater(t, id)
		first, err := c.CreateVolume(t.Context(), createReq(id, size))
		expectOK(t, err, "CreateVolume")
		checkVolume(t, first.GetVolume(), id, size, "CreateVolume")
		second, err := c.CreateVolume(t.Context(), createReq(id, size))
		expectOK(t, err, "repeated CreateVolume")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated CreateVolume returned %v, want the first response %v", second, first)
		}
	})

	t.Run("CreateVolume with the same id and a different size is CONFLICT", func(t *testing.T) {
		id := newVolume(t)
		_, err := client(t).CreateVolume(t.Context(), createReq(id, 2*size))
		expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with another size")
	})

	expectState := func(t *testing.T, info *volumeruntimev1alpha1.VolumeInfo, want volumeruntimev1alpha1.VolumeState, what string) {
		t.Helper()
		if got := info.GetState(); got != want {
			t.Fatalf("%s: state %v (%q), want %v", what, got, info.GetMessage(), want)
		}
	}
	// sourced is the CreateVolume of a new volume from src, deleted when the
	// row ends.
	sourced := func(t *testing.T, src *volumeruntimev1alpha1.VolumeSource) *volumeruntimev1alpha1.CreateVolumeRequest {
		req := createReq(unique("vol"), size)
		req.Source = proto.CloneOf(src)
		deleteLater(t, req.GetVolumeId())
		return req
	}
	// settle repeats req, which is idempotent, until its volume leaves
	// PROVISIONING, and returns it.
	settle := func(t *testing.T, req *volumeruntimev1alpha1.CreateVolumeRequest) *volumeruntimev1alpha1.VolumeInfo {
		t.Helper()
		var info *volumeruntimev1alpha1.VolumeInfo
		eventually(t, tm, "the import of "+req.GetVolumeId(), func() error {
			resp, err := client(t).CreateVolume(t.Context(), req)
			if err != nil {
				return err
			}
			info = resp.GetVolume()
			if info.GetState() == volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING {
				return fmt.Errorf("still PROVISIONING (%s)", info.GetMessage())
			}
			return nil
		})
		return info
	}
	// stillFailed repeats req, whose volume is FAILED, a few times, a poll
	// interval apart, and fails the test unless it stays FAILED with the
	// same reason: FAILED lasts until DeleteVolume.
	stillFailed := func(t *testing.T, req *volumeruntimev1alpha1.CreateVolumeRequest, what string) {
		t.Helper()
		var reason string
		for i := range 3 {
			resp, err := client(t).CreateVolume(t.Context(), req)
			expectOK(t, err, "a repeated CreateVolume of "+what)
			expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED, "a repeated CreateVolume of "+what)
			if i == 0 {
				reason = resp.GetVolume().GetReason()
			} else if got := resp.GetVolume().GetReason(); got != reason {
				t.Fatalf("a repeated CreateVolume of %s: reason %q, want the first answer's %q", what, got, reason)
			}
			time.Sleep(tm.poll)
		}
	}
	// importsOCI reports whether the backend advertises oci-disk in the
	// Identity capability eri.ectobase.dev/volume-sources.
	importsOCI := func(t *testing.T) bool {
		t.Helper()
		info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
		expectOK(t, err, "GetInfo")
		for kind := range strings.SplitSeq(info.GetCapabilities()[volumeSourcesCapability], ",") {
			if strings.TrimSpace(kind) == ociDiskSource {
				return true
			}
		}
		return false
	}
	needs := func(t *testing.T, src *volumeruntimev1alpha1.VolumeSource, field string) {
		t.Helper()
		if src == nil {
			t.Skipf("VolumeRuntimeFixture.%s is not set", field)
		}
		if !importsOCI(t) {
			t.Fatalf("VolumeRuntimeFixture.%s is set, but the backend does not advertise %s in %s", field, ociDiskSource, volumeSourcesCapability)
		}
	}

	t.Run("CreateVolume with a source the backend does not advertise is UNSUPPORTED", func(t *testing.T) {
		if importsOCI(t) {
			t.Skipf("the backend advertises %s in %s", ociDiskSource, volumeSourcesCapability)
		}
		src := f.Source
		if src == nil {
			src = &volumeruntimev1alpha1.VolumeSource{Kind: &volumeruntimev1alpha1.VolumeSource_Oci{
				Oci: &volumeruntimev1alpha1.OCIImage{Reference: "registry.invalid/ectobase/conformance:1"},
			}}
		}
		req := sourced(t, src)
		_, err := client(t).CreateVolume(t.Context(), req)
		expectReason(t, err, eristatus.ReasonUnsupported, "CreateVolume with a source of a kind the backend does not advertise")
		// The refused create made no volume: one without the source is new.
		resp, err := client(t).CreateVolume(t.Context(), createReq(req.GetVolumeId(), size))
		expectOK(t, err, "CreateVolume without the source, after the UNSUPPORTED one")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "CreateVolume without the source, after the UNSUPPORTED one")
	})

	t.Run("CreateVolume without a source is READY at once", func(t *testing.T) {
		c, id := client(t), unique("vol")
		deleteLater(t, id)
		resp, err := c.CreateVolume(t.Context(), createReq(id, size))
		expectOK(t, err, "CreateVolume")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "CreateVolume without a source")
	})

	t.Run("CreateVolume with a source moves from PROVISIONING to READY", func(t *testing.T) {
		needs(t, f.Source, "Source")
		req := sourced(t, f.Source)
		first, err := client(t).CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		expectState(t, first.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING, "the first CreateVolume with a source")
		info := settle(t, req)
		expectState(t, info, volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "the imported volume")
		checkVolume(t, info, req.GetVolumeId(), size, "CreateVolume once imported")
	})

	t.Run("a repeated CreateVolume with a source returns the volume's state", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		_, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		again, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "a repeated CreateVolume during the import")
		if s := again.GetVolume().GetState(); s != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING && s != volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY {
			t.Fatalf("a repeated CreateVolume during the import answered %v, want PROVISIONING or READY", s)
		}
		expectState(t, settle(t, req), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "the imported volume")
		done, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "a repeated CreateVolume after the import")
		expectState(t, done.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "a repeated CreateVolume after the import")
	})

	t.Run("CreateVolume with the same id and a different source is CONFLICT", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c := client(t)
		empty := newVolume(t)
		added := createReq(empty, size)
		added.Source = proto.CloneOf(f.Source)
		_, err := c.CreateVolume(t.Context(), added)
		expectReason(t, err, eristatus.ReasonConflict, "CreateVolume adding a source")

		req := sourced(t, f.Source)
		_, err = c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		_, err = c.CreateVolume(t.Context(), createReq(req.GetVolumeId(), size))
		expectReason(t, err, eristatus.ReasonConflict, "CreateVolume dropping the source")
		if f.OtherSource != nil {
			other := proto.CloneOf(req)
			other.Source = proto.CloneOf(f.OtherSource)
			_, err = c.CreateVolume(t.Context(), other)
			expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with another source")
		}
	})

	t.Run("CreateVolume with the same repository pinned to another digest is CONFLICT", func(t *testing.T) {
		needs(t, f.Source, "Source")
		// Both sources are consistent (each reference pins its own
		// digest), so a backend that checks a reference against its digest
		// before the volume's identity still answers CONFLICT. The first is
		// Source's own manifest when it has a digest; otherwise neither may
		// exist, and its import may end FAILED, which changes nothing here.
		digest := f.Source.GetOci().GetDigest()
		if digest == "" {
			digest = "sha256:" + strings.Repeat("d", 64)
		}
		c, req := client(t), sourced(t, pinnedSource(f.Source, digest))
		_, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		other := proto.CloneOf(req)
		other.Source = pinnedSource(f.Source, otherDigest(digest))
		_, err = c.CreateVolume(t.Context(), other)
		expectReason(t, err, eristatus.ReasonConflict, "CreateVolume with another digest (a digest is part of the source's identity)")
	})

	t.Run("CreateVolume of a sourced volume with a different size is CONFLICT", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		_, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		bigger := proto.CloneOf(req)
		bigger.SizeBytes = 2 * size
		_, err = c.CreateVolume(t.Context(), bigger)
		expectReason(t, err, eristatus.ReasonConflict, "CreateVolume of a sourced volume with another size")
	})

	t.Run("CreateVolume with rotated registry credentials is the same source", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		resp, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		expectNoSecrets(t, req, resp.GetVolume(), err, "CreateVolume with a source")
		for _, auth := range []*volumeruntimev1alpha1.RegistryAuth{
			{Username: "conformance", Password: unique("password")},
			{IdentityToken: unique("token")},
		} {
			rotated := proto.CloneOf(req)
			rotated.GetSource().GetOci().RegistryAuth = auth
			resp, err := c.CreateVolume(t.Context(), rotated)
			expectNoSecrets(t, rotated, resp.GetVolume(), err, "CreateVolume with rotated credentials")
			expectOK(t, err, "CreateVolume with rotated credentials (credentials are not the source's identity)")
		}
	})

	t.Run("Publish before READY is FailedPrecondition", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		resp, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING, "the first CreateVolume with a source")
		_, err = publish(t, publishReq(unique("att"), req.GetVolumeId(), 1, active))
		if err == nil {
			// The import may have finished since: then Publish is right.
			now, cerr := c.CreateVolume(t.Context(), req)
			expectOK(t, cerr, "CreateVolume after a Publish that succeeded")
			expectState(t, now.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "a volume Publish succeeded on")
			return
		}
		expectCode(t, err, codes.FailedPrecondition, "Publish of a PROVISIONING volume")
	})

	t.Run("ExpandVolume during an import is FailedPrecondition", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		resp, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING, "the first CreateVolume with a source")
		_, err = c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: req.GetVolumeId(), SizeBytes: 2 * size})
		if err == nil {
			// The import may have finished since: then ExpandVolume is right.
			now, cerr := c.CreateVolume(t.Context(), req)
			expectOK(t, cerr, "CreateVolume after an ExpandVolume that succeeded")
			expectState(t, now.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "a volume ExpandVolume succeeded on")
			return
		}
		expectCode(t, err, codes.FailedPrecondition, "ExpandVolume of a PROVISIONING volume")
	})

	t.Run("DeleteVolume during an import cancels it, and a new CreateVolume starts afresh", func(t *testing.T) {
		needs(t, f.Source, "Source")
		c, req := client(t), sourced(t, f.Source)
		resp, err := c.CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING, "the first CreateVolume with a source")
		// The import is not a holder: the volume is not IN_USE.
		expectOK(t, deleteVolume(t, req.GetVolumeId()), "DeleteVolume of a PROVISIONING volume")
		// Another size proves the volume is new: the deleted one would be
		// CONFLICT.
		again := proto.CloneOf(req)
		again.SizeBytes = 2 * size
		resp, err = c.CreateVolume(t.Context(), again)
		expectOK(t, err, "CreateVolume of a deleted volume's id, with another size")
		expectState(t, resp.GetVolume(), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_PROVISIONING, "the CreateVolume of a deleted volume's id")
		expectState(t, settle(t, again), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_READY, "the new import")
	})

	t.Run("a source larger than the volume is SOURCE_TOO_LARGE", func(t *testing.T) {
		needs(t, f.OversizedSource, "OversizedSource")
		req := sourced(t, f.OversizedSource)
		_, err := client(t).CreateVolume(t.Context(), req)
		if err != nil {
			expectCode(t, err, codes.InvalidArgument, "CreateVolume with a source larger than the volume")
			expectReason(t, err, eristatus.ReasonSourceTooLarge, "CreateVolume with a source larger than the volume")
			return
		}
		info := settle(t, req)
		expectState(t, info, volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED, "a volume whose source is too large")
		if info.GetReason() != eristatus.ReasonSourceTooLarge {
			t.Fatalf("a volume whose source is too large FAILED with reason %q (%q), want %s", info.GetReason(), info.GetMessage(), eristatus.ReasonSourceTooLarge)
		}
		stillFailed(t, req, "a volume whose source is too large")
	})

	t.Run("a source that cannot be pulled is FAILED, not an RPC error", func(t *testing.T) {
		needs(t, f.UnpullableSource, "UnpullableSource")
		req := sourced(t, f.UnpullableSource)
		_, err := client(t).CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source that cannot be pulled (the call itself succeeds)")
		expectState(t, settle(t, req), volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED, "a volume whose source cannot be pulled")
		stillFailed(t, req, "a volume whose source cannot be pulled")
	})

	t.Run("a source that is no acceptable disk is FAILED with SOURCE_INVALID", func(t *testing.T) {
		needs(t, f.InvalidSource, "InvalidSource")
		req := sourced(t, f.InvalidSource)
		_, err := client(t).CreateVolume(t.Context(), req)
		expectOK(t, err, "CreateVolume with a source that is no acceptable disk (the call itself succeeds)")
		info := settle(t, req)
		expectState(t, info, volumeruntimev1alpha1.VolumeState_VOLUME_STATE_FAILED, "a volume whose source is no acceptable disk")
		if info.GetReason() != eristatus.ReasonSourceInvalid {
			t.Fatalf("a volume whose source is no acceptable disk FAILED with reason %q (%q), want %s", info.GetReason(), info.GetMessage(), eristatus.ReasonSourceInvalid)
		}
		stillFailed(t, req, "a volume whose source is no acceptable disk")
	})

	t.Run("ExpandVolume grows a volume", func(t *testing.T) {
		c, id := client(t), newVolume(t)
		for range 2 {
			resp, err := c.ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: id, SizeBytes: 2 * size})
			expectOK(t, err, "ExpandVolume (idempotent)")
			checkVolume(t, resp.GetVolume(), id, 2*size, "ExpandVolume")
		}
	})

	t.Run("ExpandVolume of an unknown volume is NotFound", func(t *testing.T) {
		_, err := client(t).ExpandVolume(t.Context(), &volumeruntimev1alpha1.ExpandVolumeRequest{VolumeId: unique("vol"), SizeBytes: size})
		expectCode(t, err, codes.NotFound, "ExpandVolume of an unknown volume")
	})

	t.Run("Publish of an unknown volume is NotFound", func(t *testing.T) {
		_, err := client(t).Publish(t.Context(), publishReq(unique("att"), unique("vol"), 1, active))
		expectCode(t, err, codes.NotFound, "Publish of an unknown volume")
	})

	t.Run("Publish is idempotent", func(t *testing.T) {
		req := publishReq(unique("att"), newVolume(t), 1, active)
		first, err := publish(t, req)
		expectOK(t, err, "Publish")
		second, err := publish(t, req)
		expectOK(t, err, "repeated Publish")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Publish returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Publish with the same id and different content is CONFLICT", func(t *testing.T) {
		req := publishReq(unique("att"), newVolume(t), 1, active)
		_, err := publish(t, req)
		expectOK(t, err, "Publish")
		changed := proto.CloneOf(req)
		changed.ReadOnly = !changed.ReadOnly
		_, err = publish(t, changed)
		expectReason(t, err, eristatus.ReasonConflict, "Publish with another read_only")
	})

	authorizing := authorizeSuite{f: f, client: client, hosts: hosts, publish: publish, unpublish: unpublish, newVolume: newVolume}
	authorizeRows(t, authorizing)
	releaseRows(t, releaseSuite{authorizeSuite: authorizing, raw: raw, create: func(t *testing.T, id string) {
		t.Helper()
		deleteLater(t, id)
		_, err := client(t).CreateVolume(t.Context(), createReq(id, size))
		expectOK(t, err, "CreateVolume")
	}})

	t.Run("DeleteVolume is IN_USE while the volume is published", func(t *testing.T) {
		// ERI spec §7.6.
		vol, id := newVolume(t), unique("att")
		_, err := publish(t, publishReq(id, vol, 1, active))
		expectOK(t, err, "Publish")
		expectReason(t, deleteVolume(t, vol), eristatus.ReasonInUse, "DeleteVolume of a published volume")
		expectOK(t, unpublish(t, vol, id, 1), "Unpublish")
		for range 2 {
			expectOK(t, deleteVolume(t, vol), "DeleteVolume after Unpublish (idempotent)")
		}
	})

	t.Run("DeleteVolume of an unknown volume succeeds", func(t *testing.T) {
		expectOK(t, deleteVolume(t, unique("vol")), "DeleteVolume of an unknown volume")
	})

	t.Run("Fence with host_addresses succeeds and still fences the volume", func(t *testing.T) {
		// ERI spec §7.6: a lost host's addresses ride along; a backend
		// that cannot fence by address ignores them. What fencing an
		// address does is the backend's, so only the call and the volume
		// fence are checked. The addresses are documentation ones (RFC 5737,
		// RFC 3849), so a backend that does fence them cuts off no real
		// client.
		vol, id := newVolume(t), unique("att")
		_, err := publish(t, publishReq(id, vol, 1, active))
		expectOK(t, err, "Publish")
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.Unfence(ctx, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: vol})
			return err
		})
		_, err = c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{
			VolumeId: vol, UpToEpoch: 1, Reason: "HostLost",
			HostAddresses: []string{"192.0.2.10", "2001:db8::10", "198.51.100.0/24"},
		})
		expectOK(t, err, "Fence with host_addresses")
		_, err = publish(t, publishReq(unique("att"), vol, 1, active))
		expectReason(t, err, eristatus.ReasonFenced, "Publish at the fenced epoch")
	})

	authorized := map[string]*volumeruntimev1alpha1.AuthorizeHostRequest{}
	grantRows(t, grants[string]{
		tier:        backendTier,
		acquireVerb: "Publish",
		releaseVerb: "Unpublish",
		newSubject:  newVolume,
		acquire: func(t *testing.T, vol, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			_, err := publish(t, publishReq(id, vol, epoch, mode))
			if _, again := authorized[id]; err != nil || again {
				return err
			}
			// Promote names an authorized binding: every holder gets one.
			authorized[id] = authorizeReq(id, vol, epoch, mode, f.HostAddresses)
			_, aerr := client(t).AuthorizeHost(t.Context(), authorized[id])
			if eristatus.Reason(aerr) != eristatus.ReasonReleaseRequired { // it superseded one: releaseRows
				expectOK(t, aerr, "AuthorizeHost of a new publication")
			}
			return nil
		},
		release:  unpublish,
		handover: unpublish,
		promote: func(t *testing.T, vol, id string, epoch int64) error {
			_, err := client(t).Promote(t.Context(), promoteBound(authorized[id]))
			return err
		},
		fence: func(t *testing.T, vol string, upTo int64) error {
			c := client(t)
			cleanup(t, tm, func(ctx context.Context) error {
				_, err := c.Unfence(ctx, &volumeruntimev1alpha1.UnfenceRequest{VolumeId: vol})
				return err
			})
			_, err := c.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: upTo, Reason: "conformance"})
			return err
		},
		unfence: func(t *testing.T, vol string) error {
			_, err := client(t).Unfence(t.Context(), &volumeruntimev1alpha1.UnfenceRequest{VolumeId: vol})
			return err
		},
	})

	volumeDelegation{
		f: f, tm: tm, client: client,
		createReq: func(id string) *volumeruntimev1alpha1.CreateVolumeRequest { return createReq(id, size) },
	}.rows(t)

	gen := &volumeGenerations{f: f, tm: tm, createReq: func(id string) *volumeruntimev1alpha1.CreateVolumeRequest { return createReq(id, size) }}
	generationRows(t, f.Generations, f.Dial, tm, f.Restart, gen.on)
	gen.rows(t)
}

func publishReq(id, volumeID string, epoch int64, mode corev1alpha1.GrantMode) *volumeruntimev1alpha1.PublishRequest {
	return &volumeruntimev1alpha1.PublishRequest{AttachmentId: id, VolumeId: volumeID, Epoch: epoch, Mode: mode}
}

// expectNoSecrets fails the test if the answer to req, info or err, echoes
// one of the credentials req carries (ERI: a backend never echoes
// registry_auth in VolumeInfo.message, VolumeInfo.reason or an error).
func expectNoSecrets(t *testing.T, req proto.Message, info *volumeruntimev1alpha1.VolumeInfo, err error, what string) {
	t.Helper()
	expectNoEcho(t, req, err, what, info.GetMessage(), info.GetReason())
}

// otherDigest returns a well-formed sha256 digest other than d.
func otherDigest(d string) string {
	other := "sha256:" + strings.Repeat("e", 64)
	if d == other {
		return "sha256:" + strings.Repeat("f", 64)
	}
	return other
}

// pinnedSource returns the OCI source src pinned to digest: the reference
// of its repository at digest, with that digest, so the two agree, and its
// credentials kept. src is not changed.
func pinnedSource(src *volumeruntimev1alpha1.VolumeSource, digest string) *volumeruntimev1alpha1.VolumeSource {
	pinned := proto.CloneOf(src)
	oci := pinned.GetOci()
	oci.Reference, oci.Digest = repository(oci.GetReference())+"@"+digest, digest
	return pinned
}

// repository is the repository an OCI reference names: without its digest
// and its tag (a colon after the last slash; one before it is a port).
func repository(ref string) string {
	if i := strings.IndexByte(ref, '@'); i >= 0 {
		ref = ref[:i]
	}
	if i := strings.LastIndexByte(ref, ':'); i > strings.LastIndexByte(ref, '/') {
		ref = ref[:i]
	}
	return ref
}
