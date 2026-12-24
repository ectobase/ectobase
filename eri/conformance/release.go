// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

const (
	flushed     = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED
	neverStaged = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED
	unsure      = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSURE
)

// ReleaseFixture is how the suite speaks for the hosts of a backend that needs
// their word to release a holder (VolumeRuntime.Unpublish).
type ReleaseFixture struct {
	// Sign signs st as the VolumePlugin of st's host, with a certificate of the
	// CA the backend has for the cell cellUID. The suite makes up cells and
	// hosts, so the backend under test gets each cell's CA from the fixture.
	// Required.
	Sign func(t *testing.T, cellUID string, st *corev1alpha1.ReleaseStatement) *corev1alpha1.SignedStatement
	// Connect connects a client to the volume with what AuthorizeHost answered
	// to req, and returns the backend's name of it once the backend has seen it.
	// It ends the client when the test ends. The rows on clients are skipped
	// without it.
	Connect func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest, credential []byte) (name string)
	// Exclusions returns the names of the clients of volumeID that the backend
	// keeps excluded. Required with Connect.
	Exclusions func(t *testing.T, volumeID string) []string
}

// hosts are the suite's hosts: they remember where each attachment was
// authorized, and say on Unpublish that they let go of it.
type hosts struct {
	f     *ReleaseFixture
	mu    sync.Mutex
	bound map[string]*volumeruntimev1alpha1.AuthorizeHostRequest
}

func newHosts(f *ReleaseFixture) *hosts {
	return &hosts{f: f, bound: map[string]*volumeruntimev1alpha1.AuthorizeHostRequest{}}
}

// says is the statement of the host of binding b with outcome and clients;
// none for a backend that needs none.
func (h *hosts) says(t *testing.T, b *volumeruntimev1alpha1.AuthorizeHostRequest, outcome corev1alpha1.ReleaseOutcome, clients ...string) []*corev1alpha1.SignedStatement {
	t.Helper()
	if h.f == nil {
		return nil
	}
	return []*corev1alpha1.SignedStatement{h.f.Sign(t, b.GetCellUid(), releaseOf(b, outcome, clients...))}
}

func releaseOf(b *volumeruntimev1alpha1.AuthorizeHostRequest, outcome corev1alpha1.ReleaseOutcome, clients ...string) *corev1alpha1.ReleaseStatement {
	return &corev1alpha1.ReleaseStatement{VolumeId: b.GetVolumeId(), AttachmentId: b.GetAttachmentId(), Epoch: b.GetEpoch(),
		BindingRevision: b.GetBindingRevision(), Host: b.GetHost(), BootId: "conformance", Outcome: outcome, Clients: clients}
}

// client is c for the rows about anything else than a release: an Unpublish
// without a statement gets the one of the attachment's host.
func (h *hosts) client(t *testing.T, c volumeruntimev1alpha1.VolumeRuntimeClient) volumeruntimev1alpha1.VolumeRuntimeClient {
	if h.f == nil {
		return c
	}
	return statingClient{VolumeRuntimeClient: c, t: t, hosts: h}
}

type statingClient struct {
	volumeruntimev1alpha1.VolumeRuntimeClient
	t     *testing.T
	hosts *hosts
}

func (c statingClient) AuthorizeHost(ctx context.Context, req *volumeruntimev1alpha1.AuthorizeHostRequest, opts ...grpc.CallOption) (*volumeruntimev1alpha1.AuthorizeHostResponse, error) {
	resp, err := c.VolumeRuntimeClient.AuthorizeHost(ctx, req, opts...)
	if err == nil {
		c.hosts.mu.Lock()
		defer c.hosts.mu.Unlock()
		c.hosts.bound[req.GetAttachmentId()] = proto.CloneOf(req)
	}
	return resp, err
}

func (c statingClient) Unpublish(ctx context.Context, req *volumeruntimev1alpha1.UnpublishRequest, opts ...grpc.CallOption) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	c.hosts.mu.Lock()
	b := c.hosts.bound[req.GetAttachmentId()]
	c.hosts.mu.Unlock()
	if b != nil && len(req.GetStatements()) == 0 {
		req = proto.CloneOf(req)
		req.Statements = c.hosts.says(c.t, b, flushed)
	}
	return c.VolumeRuntimeClient.Unpublish(ctx, req, opts...)
}

// releaseSuite is what the release rows take from the VolumeRuntime suite.
type releaseSuite struct {
	authorizeSuite
	// raw is the client that adds no statement.
	raw func(t *testing.T) volumeruntimev1alpha1.VolumeRuntimeClient
	// create creates volume id, and deletes it when the row ends.
	create func(t *testing.T, id string)
}

// held is an attachment authorized on a host.
type held struct {
	binding    *volumeruntimev1alpha1.AuthorizeHostRequest
	credential []byte
}

// hold publishes an attachment of vol at epoch in mode and authorizes it.
func (s releaseSuite) hold(t *testing.T, vol string, epoch int64, mode corev1alpha1.GrantMode) held {
	t.Helper()
	pub := publishReq(unique("att"), vol, epoch, mode)
	_, err := s.publish(t, pub)
	expectOK(t, err, "Publish")
	h := held{binding: authorizeReq(pub.GetAttachmentId(), vol, epoch, mode, s.f.HostAddresses)}
	resp, err := s.client(t).AuthorizeHost(t.Context(), h.binding)
	expectOK(t, err, "AuthorizeHost")
	h.credential = resp.GetCredential()
	return h
}

func (s releaseSuite) unpublishWith(t *testing.T, h held, signed []*corev1alpha1.SignedStatement) error {
	t.Helper()
	b := h.binding
	_, err := s.raw(t).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: b.GetAttachmentId(), VolumeId: b.GetVolumeId(), Epoch: b.GetEpoch(), Statements: signed})
	return err
}

func (s releaseSuite) promote(t *testing.T, h held) error {
	t.Helper()
	_, err := s.client(t).Promote(t.Context(), promoteBound(h.binding))
	return err
}

func (s releaseSuite) fence(t *testing.T, vol string, upTo int64) {
	t.Helper()
	_, err := s.client(t).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: upTo, Reason: "conformance"})
	expectOK(t, err, "Fence")
}

// stays checks that h is what it was before a call that was refused.
func (s releaseSuite) stays(t *testing.T, h held, when string) {
	t.Helper()
	resp, err := s.client(t).AuthorizeHost(t.Context(), h.binding)
	expectOK(t, err, "AuthorizeHost of the holder "+when)
	if !bytes.Equal(resp.GetCredential(), h.credential) {
		t.Fatalf("the holder got another credential %s", when)
	}
	if s.f.CredentialWorks != nil && len(h.credential) > 0 && !s.f.CredentialWorks(t, h.binding.GetAttachmentId(), h.credential) {
		t.Fatalf("the holder's credential is revoked %s", when)
	}
}

func (s releaseSuite) restart(t *testing.T) {
	t.Helper()
	if s.f.Restart != nil {
		s.f.Restart(t)
	}
}

func expectRequired(t *testing.T, err error, what string) {
	t.Helper()
	expectReason(t, err, eristatus.ReasonReleaseRequired, what)
	expectCode(t, err, codes.FailedPrecondition, what)
}

// releaseRows check that a holder ends released, by its host's word, or fenced,
// and that nobody writes before that.
func releaseRows(t *testing.T, s releaseSuite) {
	t.Run("release", func(t *testing.T) {
		handoverRows(t, s)
		if s.f.Release == nil {
			t.Run("Unpublish needs no statement", func(t *testing.T) {
				h := s.hold(t, s.newVolume(t), 1, active)
				for range 2 {
					expectOK(t, s.unpublishWith(t, h, nil), "Unpublish")
				}
			})
			return
		}
		statementRows(t, s)
		if s.f.Release.Connect != nil {
			clientRows(t, s)
		}
	})
}

func handoverRows(t *testing.T, s releaseSuite) {
	// pair is a live migration of a new volume: its source, and its target.
	pair := func(t *testing.T) (source, dst held) {
		t.Helper()
		vol := s.newVolume(t)
		return s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
	}
	released := func(t *testing.T, h held) {
		t.Helper()
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, flushed)), "Unpublish of the source")
	}

	t.Run("Promote is RELEASE_REQUIRED beside the source, and changes nothing", func(t *testing.T) {
		source, dst := pair(t)
		for range 2 {
			expectRequired(t, s.promote(t, dst), "Promote beside the source")
		}
		s.stays(t, source, "after the refused Promote")
		s.stays(t, dst, "after the refused Promote")
		released(t, source)
		expectOK(t, s.promote(t, dst), "Promote once the source is released")
	})

	t.Run("Promote takes over once the source is fenced", func(t *testing.T) {
		source, dst := pair(t)
		s.fence(t, source.binding.GetVolumeId(), 1)
		for range 2 {
			expectOK(t, s.promote(t, dst), "Promote")
		}
	})

	t.Run("RELEASE_REQUIRED is the last check of Promote", func(t *testing.T) {
		// Whoever gets it ends the source: not for a Promote that fails anyway.
		_, dst := pair(t)
		other := promoteBound(dst.binding)
		other.Host.Uid = unique("host-uid")
		_, err := s.client(t).Promote(t.Context(), other)
		expectReason(t, err, eristatus.ReasonHostNotAuthorized, "Promote on another incarnation, beside the source")
	})

	t.Run("a handover goes on after a restart and a lost answer", func(t *testing.T) {
		source, dst := pair(t)
		vol := source.binding.GetVolumeId()
		expectRequired(t, s.promote(t, dst), "Promote beside the source")
		s.restart(t)
		expectRequired(t, s.promote(t, dst), "Promote after a restart")
		released(t, source)
		s.restart(t)
		released(t, source)
		// Between the release and the Promote the volume has no writer, and
		// gets none but the target.
		if _, err := s.publish(t, publishReq(source.binding.GetAttachmentId(), vol, 1, active)); err == nil {
			t.Fatal("a delayed Publish brought the source back")
		}
		if _, err := s.client(t).AuthorizeHost(t.Context(), source.binding); err == nil {
			t.Fatal("a delayed AuthorizeHost brought the source back")
		}
		_, err := s.publish(t, publishReq(unique("att"), vol, 3, target))
		expectReason(t, err, eristatus.ReasonModeConflict, "Publish of a second target without an active holder")
		for range 2 {
			expectOK(t, s.promote(t, dst), "Promote")
			s.restart(t)
		}
		released(t, source)
		expectOK(t, s.promote(t, dst), "Promote after the source's delayed Unpublish")
	})

	t.Run("one volume's handover says nothing of another's", func(t *testing.T) {
		firstSource, first := pair(t)
		secondSource, second := pair(t)
		released(t, firstSource)
		expectOK(t, s.promote(t, first), "Promote of the first volume")
		expectRequired(t, s.promote(t, second), "Promote of the second volume")
		if s.f.Release != nil {
			expectRequired(t, s.unpublishWith(t, secondSource, s.hosts.says(t, firstSource.binding, flushed)), "Unpublish of the second source with the statement about the first")
		}
		s.fence(t, secondSource.binding.GetVolumeId(), 1)
		expectOK(t, s.promote(t, second), "Promote of the second volume once its source is fenced")
	})

	t.Run("a superseded holder keeps AuthorizeHost RELEASE_REQUIRED until it ended", func(t *testing.T) {
		vol := s.newVolume(t)
		first := s.hold(t, vol, 1, active)
		var next []*volumeruntimev1alpha1.AuthorizeHostRequest
		for epoch := int64(2); epoch <= 3; epoch++ {
			pub := publishReq(unique("att"), vol, epoch, active)
			_, err := s.publish(t, pub)
			expectOK(t, err, "Publish that supersedes")
			next = append(next, authorizeReq(pub.GetAttachmentId(), vol, epoch, active, s.f.HostAddresses))
		}
		last := next[1]
		authorize := func() error { _, err := s.client(t).AuthorizeHost(t.Context(), last); return err }
		expectRequired(t, authorize(), "AuthorizeHost beside two superseded holders")
		s.restart(t)
		expectRequired(t, authorize(), "AuthorizeHost after a restart")
		expectOK(t, s.unpublishWith(t, held{binding: next[0]}, nil), "Unpublish of a holder authorized on no host")
		expectRequired(t, authorize(), "AuthorizeHost beside the first holder")
		released(t, first)
		expectOK(t, authorize(), "AuthorizeHost once every earlier holder is released")
	})

	t.Run("an Unpublish that overtook the Publish stands, also on a volume the backend does not know", func(t *testing.T) {
		vol := unique("vol")
		h := held{binding: authorizeReq(unique("att"), vol, 1, active, s.f.HostAddresses)}
		expectOK(t, s.unpublishWith(t, h, nil), "Unpublish of an unknown volume")
		s.restart(t)
		s.create(t, vol)
		_, err := s.publish(t, publishReq(h.binding.GetAttachmentId(), vol, 1, active))
		expectReason(t, err, eristatus.ReasonConflict, "the Publish that the Unpublish overtook")
	})
}

// statementRows check what the backend takes for its host's word.
func statementRows(t *testing.T, s releaseSuite) {
	sign := s.f.Release.Sign

	t.Run("Unpublish without a valid statement is RELEASE_REQUIRED and changes nothing", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 2, active)
		cell := h.binding.GetCellUid()
		about := func(change func(*corev1alpha1.ReleaseStatement)) *corev1alpha1.SignedStatement {
			st := releaseOf(h.binding, flushed)
			st.Host = proto.CloneOf(st.GetHost())
			change(st)
			return sign(t, cell, st)
		}
		altered := sign(t, cell, releaseOf(h.binding, unsure))
		raw, err := proto.Marshal(releaseOf(h.binding, flushed))
		expectOK(t, err, "marshalling a statement")
		altered.Statement = raw
		for what, signed := range map[string][]*corev1alpha1.SignedStatement{
			"no statement":            nil,
			"an empty one":            {{}},
			"another host's":          {about(func(st *corev1alpha1.ReleaseStatement) { st.Host.Name = unique("host") })},
			"another incarnation's":   {about(func(st *corev1alpha1.ReleaseStatement) { st.Host.Uid = unique("host-uid") })},
			"another cell's":          {sign(t, unique("cell-uid"), releaseOf(h.binding, flushed))},
			"one of another epoch":    {about(func(st *corev1alpha1.ReleaseStatement) { st.Epoch-- })},
			"one of another revision": {about(func(st *corev1alpha1.ReleaseStatement) { st.BindingRevision++ })},
			"one of another volume":   {about(func(st *corev1alpha1.ReleaseStatement) { st.VolumeId = unique("vol") })},
			"another attachment's":    {about(func(st *corev1alpha1.ReleaseStatement) { st.AttachmentId = unique("att") })},
			"an altered one":          {altered},
		} {
			expectRequired(t, s.unpublishWith(t, h, signed), "Unpublish with "+what)
			s.stays(t, h, "after an Unpublish with "+what)
		}
		stale := about(func(st *corev1alpha1.ReleaseStatement) { st.Epoch-- })
		expectOK(t, s.unpublishWith(t, h, append([]*corev1alpha1.SignedStatement{stale, {}}, s.hosts.says(t, h.binding, flushed)...)), "Unpublish with the right statement among others")
		s.restart(t)
		expectOK(t, s.unpublishWith(t, h, nil), "the repeated Unpublish of a released attachment, without a statement")
	})

	t.Run("a host that never staged releases too", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, neverStaged)), "Unpublish")
	})

	t.Run("UNSURE is RELEASE_UNSURE until a Fence", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		doubt := s.hosts.says(t, h.binding, unsure)
		for _, signed := range [][]*corev1alpha1.SignedStatement{doubt, append(s.hosts.says(t, h.binding, flushed), doubt...)} {
			err := s.unpublishWith(t, h, signed)
			expectReason(t, err, eristatus.ReasonReleaseUnsure, "Unpublish with UNSURE")
			expectCode(t, err, codes.FailedPrecondition, "Unpublish with UNSURE")
		}
		s.stays(t, h, "after UNSURE")
		s.fence(t, h.binding.GetVolumeId(), 1)
		expectOK(t, s.unpublishWith(t, h, doubt), "Unpublish of the fenced holder")
	})

	t.Run("a newer binding needs the statement of the host before", func(t *testing.T) {
		// The host had no room: the same attachment goes to another.
		h := s.hold(t, s.newVolume(t), 1, active)
		next := rebound(h.binding)
		authorize := func(b *volumeruntimev1alpha1.AuthorizeHostRequest, signed []*corev1alpha1.SignedStatement) ([]byte, error) {
			req := proto.CloneOf(b)
			req.Statements = signed
			resp, err := s.client(t).AuthorizeHost(t.Context(), req)
			return resp.GetCredential(), err
		}
		_, err := authorize(next, nil)
		expectRequired(t, err, "AuthorizeHost at revision 2 without a statement")
		_, err = authorize(next, s.hosts.says(t, next, neverStaged))
		expectRequired(t, err, "AuthorizeHost at revision 2 with the statement of its own host")
		_, err = authorize(next, s.hosts.says(t, h.binding, unsure))
		expectReason(t, err, eristatus.ReasonReleaseUnsure, "AuthorizeHost at revision 2 with UNSURE")
		s.stays(t, h, "after the refused rebind")

		said := s.hosts.says(t, h.binding, flushed)
		credential, err := authorize(next, said)
		expectOK(t, err, "AuthorizeHost at revision 2 with the statement")
		s.restart(t)
		again, err := authorize(next, nil)
		expectOK(t, err, "the repeated AuthorizeHost at revision 2, without the statement")
		if !bytes.Equal(credential, again) {
			t.Fatal("the repeated AuthorizeHost answered another credential")
		}

		// The second host gives it up as well. The backend knows which revision
		// it has, the caller may not: all statements come.
		third := rebound(next)
		_, err = authorize(third, said)
		expectRequired(t, err, "AuthorizeHost at revision 3 with the first host's statement")
		_, err = authorize(third, append(said, s.hosts.says(t, next, neverStaged)...))
		expectOK(t, err, "AuthorizeHost at revision 3 with both statements")
		expectRequired(t, s.unpublishWith(t, held{binding: third}, said), "Unpublish with the first host's statement")
		expectOK(t, s.unpublishWith(t, held{binding: third}, append(said, s.hosts.says(t, third, flushed)...)), "Unpublish with the last host's statement")
	})
}

// clientRows check the exclusions a backend keeps.
func clientRows(t *testing.T, s releaseSuite) {
	f := s.f.Release
	connected := func(t *testing.T, vol string, epoch int64, mode corev1alpha1.GrantMode) (held, string) {
		t.Helper()
		h := s.hold(t, vol, epoch, mode)
		return h, f.Connect(t, h.binding, h.credential)
	}
	excluded := func(t *testing.T, vol string, want ...string) {
		t.Helper()
		if got := f.Exclusions(t, vol); !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
			t.Fatalf("the backend keeps %q excluded, want %q", got, want)
		}
	}

	t.Run("no planned end leaves an exclusion", func(t *testing.T) {
		vol := s.newVolume(t)
		h, client := connected(t, vol, 1, active)
		expectRequired(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, flushed)), "Unpublish with a statement that leaves out the client")
		expectRequired(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, neverStaged)), "Unpublish with NEVER_STAGED of a host whose client the backend saw")
		excluded(t, vol)
		next := rebound(h.binding)
		next.Statements = s.hosts.says(t, h.binding, flushed, client)
		resp, err := s.client(t).AuthorizeHost(t.Context(), next)
		expectOK(t, err, "AuthorizeHost on another host")
		excluded(t, vol)

		source := held{binding: next, credential: resp.GetCredential()}
		sourceClient := f.Connect(t, source.binding, source.credential)
		dst := s.hold(t, vol, 2, target)
		expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed, sourceClient)), "Unpublish of the source")
		expectOK(t, s.promote(t, dst), "Promote")
		excluded(t, vol)
	})

	t.Run("a fenced client stays excluded until a statement names it", func(t *testing.T) {
		vol := s.newVolume(t)
		h, first := connected(t, vol, 1, active)
		second := f.Connect(t, h.binding, h.credential)
		s.fence(t, vol, 1)
		excluded(t, vol, first, second)
		expectOK(t, s.unpublishWith(t, h, nil), "Unpublish of the fenced holder")
		s.restart(t)
		excluded(t, vol, first, second)

		// After a Fence no flush succeeds: UNSURE says too that a client is gone.
		stale := releaseOf(h.binding, flushed, first, second)
		stale.BindingRevision++
		expectOK(t, s.unpublishWith(t, h, []*corev1alpha1.SignedStatement{f.Sign(t, h.binding.GetCellUid(), stale)}), "Unpublish with a statement of another revision")
		excluded(t, vol, first, second)
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, unsure, first)), "Unpublish with UNSURE that names the first")
		excluded(t, vol, second)
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, flushed, first, second)), "Unpublish with a statement that names both")
		excluded(t, vol)
	})

	t.Run("a late statement ends no newer exclusion", func(t *testing.T) {
		vol := s.newVolume(t)
		old, oldClient := connected(t, vol, 1, active)
		s.fence(t, vol, 1)
		cur, curClient := connected(t, vol, 2, active)
		s.fence(t, vol, 2)
		excluded(t, vol, oldClient, curClient)
		// The old host names the newer holder's client: that is not its to say.
		expectOK(t, s.unpublishWith(t, old, s.hosts.says(t, old.binding, flushed, oldClient, curClient)), "the late Unpublish of the old holder")
		excluded(t, vol, curClient)
		expectOK(t, s.unpublishWith(t, cur, s.hosts.says(t, cur.binding, flushed, curClient)), "Unpublish of the newer holder")
		excluded(t, vol)
	})
}
