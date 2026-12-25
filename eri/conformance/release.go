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
	unspecified = corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED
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
	// ExcludesCredentials: the backend excludes whatever uses the credential of a
	// fenced holder, also clients that nobody saw. So a statement that names clients
	// ends nothing: only a settled one with no_client_left does. Any other backend
	// ends the exclusion of each client that a settled statement names.
	ExcludesCredentials bool
	// HoldExclusion makes the exclusion of volumeID's clients fail until the
	// returned func runs, so that a Fence stops after it recorded the epoch. The
	// rows on it are skipped without it, or without Connect: a backend that
	// records both in one step has no such moment.
	HoldExclusion func(t *testing.T, volumeID string) (works func())
	// HoldPromotion makes a Promote of the attachment stop, until the returned
	// func runs, after the backend began to give it the right to write and before
	// the Promote is on record. The row on it is skipped without it: a backend
	// that does both in one step has no such moment.
	HoldPromotion func(t *testing.T, attachmentID string) (works func())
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

// says is the statement of the host of binding b with outcome and clients; none
// for a backend that needs none. UNSURE is not settled.
func (h *hosts) says(t *testing.T, b *volumeruntimev1alpha1.AuthorizeHostRequest, outcome corev1alpha1.ReleaseOutcome, clients ...string) []*corev1alpha1.SignedStatement {
	t.Helper()
	if h.f == nil {
		return nil
	}
	return []*corev1alpha1.SignedStatement{h.f.Sign(t, b.GetCellUid(), releaseOf(b, outcome, clients...))}
}

func releaseOf(b *volumeruntimev1alpha1.AuthorizeHostRequest, outcome corev1alpha1.ReleaseOutcome, clients ...string) *corev1alpha1.ReleaseStatement {
	return &corev1alpha1.ReleaseStatement{VolumeId: b.GetVolumeId(), AttachmentId: b.GetAttachmentId(), Epoch: b.GetEpoch(),
		BindingRevision: b.GetBindingRevision(), Host: b.GetHost(), BootId: "conformance", Outcome: outcome, Clients: clients,
		Settled: outcome != unsure}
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

// ends unpublishes h with signed and checks how the backend says it ended.
func (s releaseSuite) ends(t *testing.T, h held, signed []*corev1alpha1.SignedStatement, fenced bool, outcome corev1alpha1.ReleaseOutcome, when string) {
	t.Helper()
	b := h.binding
	resp, err := s.raw(t).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: b.GetAttachmentId(), VolumeId: b.GetVolumeId(), Epoch: b.GetEpoch(), Statements: signed})
	expectOK(t, err, "Unpublish "+when)
	if resp.GetFenced() != fenced || resp.GetOutcome() != outcome {
		t.Fatalf("Unpublish %s answers fenced %v and %v, want %v and %v", when, resp.GetFenced(), resp.GetOutcome(), fenced, outcome)
	}
}

func (s releaseSuite) promote(t *testing.T, h held) error {
	t.Helper()
	_, err := s.client(t).Promote(t.Context(), promoteBound(h.binding))
	return err
}

// names promotes dst and checks which writer before it the backend names, and
// how that one ended. A backend that needs no statement has no outcome.
func (s releaseSuite) names(t *testing.T, dst, before held, fenced bool, outcome corev1alpha1.ReleaseOutcome, when string) {
	t.Helper()
	resp, err := s.client(t).Promote(t.Context(), promoteBound(dst.binding))
	expectOK(t, err, "Promote "+when)
	want := &volumeruntimev1alpha1.PreviousWriter{AttachmentId: before.binding.GetAttachmentId(), Epoch: before.binding.GetEpoch(), Fenced: fenced}
	if s.f.Release != nil {
		want.Outcome = outcome
	}
	if got := resp.GetPreviousWriter(); !proto.Equal(got, want) {
		t.Fatalf("Promote %s names the previous writer %v, want %v", when, got, want)
	}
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
		besideALostTargetRows(t, s)
		backAgainRow(t, s)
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

// besideALostTargetRows check the source of a live migration whose target's host is
// lost. The Fence covers the source too, whose host is alive, and names only the
// address of the lost one.
func besideALostTargetRows(t *testing.T, s releaseSuite) {
	const row = "while the Fence for its lost target is unfinished, a source"
	// lost is a source, and the Fence for its target's host.
	lost := func(t *testing.T) (source held, fence func() error) {
		t.Helper()
		if s.f.Release == nil {
			t.Skip("VolumeRuntimeFixture.Release is not set: the backend needs no statement")
		}
		vol, h := s.newVolume(t), testHost()
		source = s.hold(t, vol, 1, active)
		s.hold(t, vol, 2, target)
		return source, func() error {
			_, err := s.client(t).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 2, Reason: "conformance",
				HostAddresses: h.GetAddresses(), HostExclusionRequired: true})
			return err
		}
	}
	for _, word := range []corev1alpha1.ReleaseOutcome{flushed, neverStaged} {
		t.Run(row+" ends by its host's "+word.String(), func(t *testing.T) {
			source, fence := lost(t)
			if err := fence(); err != nil { // a backend that cuts off each attachment by itself is done
				expectReason(t, err, eristatus.ReasonHostAddressesRequired, "Fence with the address of the target's host only")
			}
			s.restart(t)
			for range 2 {
				s.ends(t, source, s.hosts.says(t, source.binding, word), true, word, "of the source with its host's word")
			}
			expectOK(t, fence(), "the Fence, repeated once the source is released")
		})
	}
	for what, says := range map[string]func(t *testing.T, source held) []*corev1alpha1.SignedStatement{
		"no statement": func(*testing.T, held) []*corev1alpha1.SignedStatement { return nil },
		"UNSURE": func(t *testing.T, source held) []*corev1alpha1.SignedStatement {
			return s.hosts.says(t, source.binding, unsure)
		},
	} {
		t.Run(row+" does not end by "+what, func(t *testing.T) {
			source, fence := lost(t)
			err := fence()
			if err == nil {
				t.Skip("the backend cut the source off without the address of its host")
			}
			expectReason(t, err, eristatus.ReasonHostAddressesRequired, "Fence with the address of the target's host only")
			if err := s.unpublishWith(t, source, says(t, source)); err == nil {
				t.Fatalf("Unpublish of the source with %s: OK, and it may still write", what)
			}
			expectReason(t, fence(), eristatus.ReasonHostAddressesRequired, "the Fence, repeated")
		})
	}
}

// backAgainRow checks a lost host that comes back while its own Fence is unfinished, as
// that names no address of it: its word ends its attachment, and somebody else goes on.
func backAgainRow(t *testing.T, s releaseSuite) {
	t.Run("while its own Fence is unfinished, a host that is back ends its attachment by its word", func(t *testing.T) {
		if s.f.Release == nil {
			t.Skip("VolumeRuntimeFixture.Release is not set: the backend needs no statement")
		}
		vol, h := s.newVolume(t), testHost()
		lost := s.hold(t, vol, 1, active)
		fence := func() error {
			_, err := s.client(t).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 1, Reason: "conformance",
				HostAddresses: h.GetAddresses(), HostExclusionRequired: true})
			return err
		}
		if err := fence(); err != nil { // a backend that cuts off each attachment by itself is done
			expectReason(t, err, eristatus.ReasonHostAddressesRequired, "Fence without the address of the host")
		}
		s.restart(t)
		s.ends(t, lost, s.hosts.says(t, lost.binding, flushed), true, flushed, "of the lost host's attachment with its own word")
		expectOK(t, fence(), "the Fence, repeated once the attachment is released")
		next := s.hold(t, vol, 2, active)
		if s.f.CredentialWorks != nil && len(next.credential) > 0 && !s.f.CredentialWorks(t, next.binding.GetAttachmentId(), next.credential) {
			t.Fatal("the credential of the next holder does not work")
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

	t.Run("Promote names the last writer before the target", func(t *testing.T) {
		source, dst := pair(t)
		released(t, source)
		for range 2 {
			s.names(t, dst, source, false, flushed, "after a clean handover")
			s.restart(t)
		}

		// The caller may not know of the holder in between.
		vol := s.newVolume(t)
		older := s.hold(t, vol, 1, active)
		released(t, older)
		between := s.hold(t, vol, 2, active)
		dst = s.hold(t, vol, 3, target)
		s.fence(t, vol, 2)
		s.names(t, dst, between, true, unspecified, "after a holder between the source and the target")

		// How an older one ended does not count any more.
		vol = s.newVolume(t)
		older = s.hold(t, vol, 1, active)
		s.fence(t, vol, 1)
		expectOK(t, s.unpublishWith(t, older, s.hosts.says(t, older.binding, unsure)), "Unpublish of the older holder")
		source, dst = s.hold(t, vol, 2, active), s.hold(t, vol, 3, target)
		released(t, source)
		s.names(t, dst, source, false, flushed, "after an older holder that was fenced")
	})

	t.Run("Promote names nobody who was never allowed to write", func(t *testing.T) {
		vol := s.newVolume(t)
		source, dropped := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
		expectOK(t, s.unpublishWith(t, dropped, s.hosts.says(t, dropped.binding, neverStaged)), "Unpublish of the first target")
		dst := s.hold(t, vol, 3, target)
		released(t, source)
		s.names(t, dst, source, false, flushed, "after a target that was dropped")

		vol = s.newVolume(t)
		pub := publishReq(unique("att"), vol, 1, active)
		_, err := s.publish(t, pub)
		expectOK(t, err, "Publish")
		dst = s.hold(t, vol, 2, target)
		expectOK(t, s.unpublishWith(t, held{binding: authorizeReq(pub.GetAttachmentId(), vol, 1, active, s.f.HostAddresses)}, nil), "Unpublish of a holder authorized on no host")
		resp, err := s.client(t).Promote(t.Context(), promoteBound(dst.binding))
		expectOK(t, err, "Promote")
		if w := resp.GetPreviousWriter(); w != nil {
			t.Fatalf("Promote names %v, and nobody could write before the target", w)
		}
	})

	t.Run("nobody gets write access below the last writer", func(t *testing.T) {
		vol := s.newVolume(t)
		first := s.hold(t, vol, 1, active)
		s.fence(t, vol, 1)
		last := s.hold(t, vol, 2, active)
		if _, err := s.client(t).AuthorizeHost(t.Context(), first.binding); err == nil {
			t.Fatal("AuthorizeHost of an active holder below the last writer is OK")
		}
		s.stays(t, last, "after the refused AuthorizeHost")
		dst := s.hold(t, vol, 3, target)
		released(t, last)
		s.names(t, dst, last, false, flushed, "after the refused AuthorizeHost")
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

	restartedHostRows(t, s)

	t.Run("a host that never staged releases too", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, neverStaged)), "Unpublish")
	})

	// That such a target's credential changes nothing of the volume, no lock and
	// no metadata either, is each provider's own to prove (AuthorizeHost).
	t.Run("a target that never got the right to write needs nobody's word", func(t *testing.T) {
		for what, said := range map[string]func(held) []*corev1alpha1.SignedStatement{
			"no statement": func(held) []*corev1alpha1.SignedStatement { return nil },
			"UNSURE":       func(h held) []*corev1alpha1.SignedStatement { return s.hosts.says(t, h.binding, unsure) },
		} {
			vol := s.newVolume(t)
			source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
			// Refused, so it began nothing.
			expectRequired(t, s.promote(t, dst), "Promote beside the source")
			for range 2 {
				expectOK(t, s.unpublishWith(t, dst, said(dst)), "Unpublish of the target with "+what)
				s.restart(t)
			}
			if s.f.CredentialWorks != nil && len(dst.credential) > 0 && s.f.CredentialWorks(t, dst.binding.GetAttachmentId(), dst.credential) {
				t.Fatalf("the target's credential works after an Unpublish with %s", what)
			}
			s.stays(t, source, "after the Unpublish of the target with "+what)

			// Nothing brings it back, also once the source is out of the way.
			next := s.hold(t, vol, 3, target)
			expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed)), "Unpublish of the source")
			if err := s.promote(t, dst); err == nil {
				t.Fatalf("Promote after the Unpublish with %s", what)
			}
			if _, err := s.client(t).AuthorizeHost(t.Context(), dst.binding); err == nil {
				t.Fatalf("AuthorizeHost after the Unpublish with %s", what)
			}
			s.names(t, next, source, false, flushed, "of the next target")
		}
	})

	t.Run("a promoted target needs its host's word", func(t *testing.T) {
		vol := s.newVolume(t)
		source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
		expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed)), "Unpublish of the source")
		expectOK(t, s.promote(t, dst), "Promote")
		expectRequired(t, s.unpublishWith(t, dst, nil), "Unpublish of the promoted target")
	})

	t.Run("a target whose promotion began needs its host's word", func(t *testing.T) {
		if s.f.Release.HoldPromotion == nil {
			t.Skip("ReleaseFixture.HoldPromotion is not set")
		}
		for what, end := range map[string]func(t *testing.T, dst held, works func()){
			"and ends by it": func(t *testing.T, dst held, _ func()) {
				expectOK(t, s.unpublishWith(t, dst, s.hosts.says(t, dst.binding, flushed)), "Unpublish with the host's word")
			},
			"and ends by a Fence": func(t *testing.T, dst held, _ func()) {
				s.fence(t, dst.binding.GetVolumeId(), dst.binding.GetEpoch())
				expectOK(t, s.unpublishWith(t, dst, nil), "Unpublish of the fenced target")
			},
			"and may still be promoted": func(t *testing.T, dst held, works func()) {
				works()
				expectOK(t, s.promote(t, dst), "the repeated Promote")
				expectRequired(t, s.unpublishWith(t, dst, nil), "Unpublish of the promoted target")
			},
		} {
			t.Run(what, func(t *testing.T) {
				vol := s.newVolume(t)
				source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
				expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed)), "Unpublish of the source")
				works := s.f.Release.HoldPromotion(t, dst.binding.GetAttachmentId())
				t.Cleanup(works)
				if err := s.promote(t, dst); err == nil {
					t.Fatal("Promote is OK although it was held")
				}
				for range 2 {
					expectRequired(t, s.unpublishWith(t, dst, nil), "Unpublish of a target whose promotion began")
					s.restart(t)
				}
				end(t, dst, works)
			})
		}
	})

	t.Run("a Promote and the Unpublish of its target never both succeed", func(t *testing.T) {
		for range 20 {
			vol := s.newVolume(t)
			source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
			expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed)), "Unpublish of the source")
			client, raw := s.client(t), s.raw(t)
			b := dst.binding
			var promoted, ended error
			var wg sync.WaitGroup
			wg.Go(func() { _, promoted = client.Promote(t.Context(), promoteBound(b)) })
			wg.Go(func() {
				_, ended = raw.Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: b.GetAttachmentId(), VolumeId: vol, Epoch: b.GetEpoch()})
			})
			wg.Wait()
			if promoted == nil && ended == nil {
				t.Fatal("the target is promoted, and released without its host's word")
			}
			if ended == nil {
				if err := s.promote(t, dst); err == nil {
					t.Fatal("Promote after the Unpublish that won")
				}
			}
		}
	})

	t.Run("Unpublish says how the holder ended", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		said := s.hosts.says(t, h.binding, flushed)
		for range 2 {
			s.ends(t, h, said, false, flushed, "with FLUSHED")
			s.restart(t)
		}

		late := s.hold(t, s.newVolume(t), 1, active)
		s.fence(t, late.binding.GetVolumeId(), 1)
		s.ends(t, late, nil, true, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED, "of a fenced holder")
		s.restart(t)
		// The host had flushed: its word only came after the Fence.
		said = s.hosts.says(t, late.binding, flushed)
		for range 2 {
			s.ends(t, late, said, true, flushed, "with FLUSHED after the Fence")
		}

		lost := s.hold(t, s.newVolume(t), 1, active)
		s.fence(t, lost.binding.GetVolumeId(), 1)
		s.ends(t, lost, s.hosts.says(t, lost.binding, unsure), true, unsure, "with UNSURE after the Fence")
	})

	t.Run("a repeated Promote says what the host of the source said since", func(t *testing.T) {
		vol := s.newVolume(t)
		source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
		s.fence(t, vol, 1)
		s.names(t, dst, source, true, unspecified, "after a Fence")
		expectOK(t, s.unpublishWith(t, source, s.hosts.says(t, source.binding, flushed)), "the late Unpublish of the source")
		s.restart(t)
		s.names(t, dst, source, true, flushed, "after the late statement")
	})

	t.Run("a host's word ends with its binding", func(t *testing.T) {
		vol := s.newVolume(t)
		source, dst := s.hold(t, vol, 1, active), s.hold(t, vol, 2, target)
		said := s.hosts.says(t, source.binding, flushed)
		next := held{binding: rebound(source.binding)}
		req := proto.CloneOf(next.binding)
		req.Statements = said
		_, err := s.client(t).AuthorizeHost(t.Context(), req)
		expectOK(t, err, "AuthorizeHost on another host")
		// The second host wrote, and said nothing before the Fence.
		s.fence(t, vol, 1)
		s.names(t, dst, next, true, unspecified, "after the first host's FLUSHED and a Fence of the second")
		expectOK(t, s.unpublishWith(t, next, said), "Unpublish with the first host's statement")
		s.restart(t)
		s.names(t, dst, next, true, unspecified, "after the first host's late statement")
		expectOK(t, s.unpublishWith(t, next, append(said, s.hosts.says(t, next.binding, flushed)...)), "Unpublish with both statements")
		s.names(t, dst, next, true, flushed, "after the second host's statement")
	})

	t.Run("UNSURE is RELEASE_UNSURE until a Fence", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		doubt := s.hosts.says(t, h.binding, unsure)
		settled := releaseOf(h.binding, unsure)
		settled.Settled = true
		doubt = append(doubt, sign(t, h.binding.GetCellUid(), settled))
		for _, signed := range [][]*corev1alpha1.SignedStatement{doubt, doubt[1:], append(s.hosts.says(t, h.binding, flushed), doubt...)} {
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
		// On an attachment of its own: a backend may keep the doubt for good.
		doubted := s.hold(t, s.newVolume(t), 1, active)
		_, err = authorize(rebound(doubted.binding), s.hosts.says(t, doubted.binding, unsure))
		expectReason(t, err, eristatus.ReasonReleaseUnsure, "AuthorizeHost at revision 2 with UNSURE")
		s.stays(t, doubted, "after the rebind refused for UNSURE")
		s.fence(t, doubted.binding.GetVolumeId(), 1)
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
	// letGo is the word of h's host that all its clients are gone, with their names.
	letGo := func(t *testing.T, h held, clients ...string) []*corev1alpha1.SignedStatement {
		t.Helper()
		st := releaseOf(h.binding, flushed, clients...)
		st.NoClientLeft = f.ExcludesCredentials
		return []*corev1alpha1.SignedStatement{f.Sign(t, h.binding.GetCellUid(), st)}
	}
	// left is what stays excluded of the clients of one credential once a statement
	// named all but those in rest.
	left := func(clients []string, rest ...string) []string {
		if f.ExcludesCredentials {
			return clients
		}
		return rest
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

	t.Run("the client of a lost target needs no exclusion", func(t *testing.T) {
		vol := s.newVolume(t)
		source := s.hold(t, vol, 1, active)
		dst, _ := connected(t, vol, 2, target)
		expectOK(t, s.unpublishWith(t, dst, nil), "Unpublish of the target")
		excluded(t, vol)
		s.stays(t, source, "after the Unpublish of the target")
	})

	t.Run("a fenced client stays excluded until a statement says that it is gone", func(t *testing.T) {
		vol := s.newVolume(t)
		h, first := connected(t, vol, 1, active)
		second := f.Connect(t, h.binding, h.credential)
		s.fence(t, vol, 1)
		excluded(t, vol, first, second)
		expectOK(t, s.unpublishWith(t, h, nil), "Unpublish of the fenced holder")
		s.restart(t)
		excluded(t, vol, first, second)

		stale := releaseOf(h.binding, flushed, first, second)
		stale.BindingRevision++
		expectOK(t, s.unpublishWith(t, h, []*corev1alpha1.SignedStatement{f.Sign(t, h.binding.GetCellUid(), stale)}), "Unpublish with a statement of another revision")
		excluded(t, vol, first, second)
		// A flush after the Fence fails: UNSURE. It ends an exclusion only if
		// nothing the client sent is still under way.
		expectOK(t, s.unpublishWith(t, h, s.hosts.says(t, h.binding, unsure, first, second)), "Unpublish with UNSURE, not settled")
		excluded(t, vol, first, second)
		s.restart(t)
		settled := releaseOf(h.binding, unsure, first)
		settled.Settled = true
		expectOK(t, s.unpublishWith(t, h, []*corev1alpha1.SignedStatement{f.Sign(t, h.binding.GetCellUid(), settled)}), "Unpublish with UNSURE, settled, that names the first")
		excluded(t, vol, left([]string{first, second}, second)...)
		settled.Clients, settled.NoClientLeft = []string{first, second}, f.ExcludesCredentials
		expectOK(t, s.unpublishWith(t, h, []*corev1alpha1.SignedStatement{f.Sign(t, h.binding.GetCellUid(), settled)}), "Unpublish with UNSURE, settled, and no client left")
		excluded(t, vol)
	})

	t.Run("a statement ends nothing of another host's client", func(t *testing.T) {
		volA, volB := s.newVolume(t), s.newVolume(t)
		a, clientA := connected(t, volA, 1, active)
		b := held{binding: rebound(authorizeReq(unique("att"), volB, 1, active, s.f.HostAddresses))}
		_, err := s.publish(t, publishReq(b.binding.GetAttachmentId(), volB, 1, active))
		expectOK(t, err, "Publish")
		resp, err := s.client(t).AuthorizeHost(t.Context(), b.binding)
		expectOK(t, err, "AuthorizeHost on host B")
		b.credential = resp.GetCredential()
		if b.binding.GetHost().GetName() == a.binding.GetHost().GetName() {
			t.Fatal("both attachments are on one host: the row shows nothing")
		}
		clientB := f.Connect(t, b.binding, b.credential)
		s.fence(t, volA, 1)
		s.fence(t, volB, 1)
		expectOK(t, s.unpublishWith(t, a, letGo(t, a, clientA, clientB)), "Unpublish with host A's statement that names host B's client")
		excluded(t, volA)
		excluded(t, volB, clientB)
		expectOK(t, s.unpublishWith(t, b, letGo(t, b, clientB)), "Unpublish with host B's own statement")
		excluded(t, volB)
	})

	t.Run("a late FLUSHED ends the exclusion of those it names, and vouches for the writes only if it names all", func(t *testing.T) {
		vol := s.newVolume(t)
		h, first := connected(t, vol, 1, active)
		second := f.Connect(t, h.binding, h.credential)
		s.fence(t, vol, 1)
		s.ends(t, h, s.hosts.says(t, h.binding, flushed, first), true, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_UNSPECIFIED, "with FLUSHED that leaves out a client")
		excluded(t, vol, left([]string{first, second}, second)...)
		s.ends(t, h, letGo(t, h, first, second), true, flushed, "with FLUSHED that names both")
		excluded(t, vol)
	})

	t.Run("nobody writes while a Fence is recorded and not in effect", func(t *testing.T) {
		if f.HoldExclusion == nil {
			t.Skip("ReleaseFixture.HoldExclusion is not set")
		}
		// The next holder is a migration's target, or one of a later epoch.
		for name, mode := range map[string]corev1alpha1.GrantMode{"Promote": target, "AuthorizeHost": active} {
			t.Run(name, func(t *testing.T) {
				vol := s.newVolume(t)
				old, client := connected(t, vol, 1, active)
				var takeOver func() error
				if mode == target {
					dst := s.hold(t, vol, 2, target)
					takeOver = func() error { return s.promote(t, dst) }
				} else {
					pub := publishReq(unique("att"), vol, 2, active)
					_, err := s.publish(t, pub)
					expectOK(t, err, "Publish")
					next := authorizeReq(pub.GetAttachmentId(), vol, 2, active, s.f.HostAddresses)
					takeOver = func() error { _, err := s.client(t).AuthorizeHost(t.Context(), next); return err }
				}
				fence := func() error {
					_, err := s.client(t).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: vol, UpToEpoch: 1, Reason: "conformance"})
					return err
				}
				works := f.HoldExclusion(t, vol)
				t.Cleanup(works) // more than once is fine
				for range 2 {
					if fence() == nil {
						t.Fatal("Fence is OK before the exclusion is in effect")
					}
					if takeOver() == nil {
						t.Fatalf("%s succeeded while the client of the fenced holder may write", name)
					}
					// The backend must not forget what it still owes.
					_ = s.unpublishWith(t, old, nil)
					s.restart(t)
				}
				works()
				if takeOver() == nil {
					excluded(t, vol, client)
				}
				expectOK(t, fence(), "the repeated Fence")
				excluded(t, vol, client)
				expectOK(t, takeOver(), name+" once the Fence is in effect")
			})
		}
	})

	t.Run("a late statement ends no newer exclusion", func(t *testing.T) {
		vol := s.newVolume(t)
		old, oldClient := connected(t, vol, 1, active)
		s.fence(t, vol, 1)
		cur, curClient := connected(t, vol, 2, active)
		s.fence(t, vol, 2)
		excluded(t, vol, oldClient, curClient)
		// The old host names the newer holder's client: that is not its to say.
		expectOK(t, s.unpublishWith(t, old, letGo(t, old, oldClient, curClient)), "the late Unpublish of the old holder")
		excluded(t, vol, curClient)
		expectOK(t, s.unpublishWith(t, cur, letGo(t, cur, curClient)), "Unpublish of the newer holder")
		excluded(t, vol)
	})
}
