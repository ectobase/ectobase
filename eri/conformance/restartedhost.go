// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// restartedHostRows check what every backend that needs statements makes of
// GENERATION_OVER, whether it ends generations or not: the attachment ends without a
// Fence, what its host had of it is cut off, and the same host gets the volume again.
func restartedHostRows(t *testing.T, s releaseSuite) {
	f := s.f.Release
	generations := advertises(t, s.f.Dial, newTiming(s.f.CallTimeout, 0, 0, 0), capability.GenerationFencing)
	// The clients that such a backend blocks are the generation rows' (GenerationFixture).
	clients := f.Connect != nil && !generations
	over := func(t *testing.T, b *volumeruntimev1alpha1.AuthorizeHostRequest, settled bool) []*corev1alpha1.SignedStatement {
		t.Helper()
		st := releaseOf(b, unsure) // it names no client, as the plugin knows of none
		st.UnsureReason, st.Settled = generationOver, settled
		return []*corev1alpha1.SignedStatement{f.Sign(t, b.GetCellUid(), st)}
	}
	unpublish := func(t *testing.T, h held, signed []*corev1alpha1.SignedStatement) (*volumeruntimev1alpha1.UnpublishResponse, error) {
		t.Helper()
		b := h.binding
		return s.raw(t).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: b.GetAttachmentId(), VolumeId: b.GetVolumeId(), Epoch: b.GetEpoch(), Statements: signed})
	}
	authorize := func(t *testing.T, req *volumeruntimev1alpha1.AuthorizeHostRequest) ([]byte, error) {
		t.Helper()
		resp, err := s.client(t).AuthorizeHost(t.Context(), req)
		return resp.GetCredential(), err
	}
	// onTheSameHost is req bound to the host of b after its restart, at b's addresses.
	onTheSameHost := func(req, b *volumeruntimev1alpha1.AuthorizeHostRequest) *volumeruntimev1alpha1.AuthorizeHostRequest {
		req.Host, req.Addresses, req.CellUid = restarted(b.GetHost()), b.GetAddresses(), b.GetCellUid()
		return req
	}

	// Each way ends h by the word signed, and returns the binding that comes after it, on
	// the same host.
	ways := map[string]func(t *testing.T, h held, signed []*corev1alpha1.SignedStatement) (*volumeruntimev1alpha1.AuthorizeHostRequest, []byte, error){
		"a later epoch": func(t *testing.T, h held, signed []*corev1alpha1.SignedStatement) (*volumeruntimev1alpha1.AuthorizeHostRequest, []byte, error) {
			b := h.binding
			resp, err := unpublish(t, h, signed)
			if err != nil {
				return nil, nil, err
			}
			if !resp.GetExcluded() || resp.GetFenced() || resp.GetOutcome() != unsure {
				t.Fatalf("Unpublish answers %v, want excluded, not fenced, and UNSURE", resp)
			}
			pub := publishReq(unique("att"), b.GetVolumeId(), b.GetEpoch()+1, active)
			_, err = s.publish(t, pub)
			expectOK(t, err, "Publish of the next holder")
			next := onTheSameHost(authorizeReq(pub.GetAttachmentId(), b.GetVolumeId(), pub.GetEpoch(), active, nil), b)
			credential, err := authorize(t, next)
			expectOK(t, err, "AuthorizeHost of the next holder")
			return next, credential, nil
		},
		"a newer binding": func(t *testing.T, h held, signed []*corev1alpha1.SignedStatement) (*volumeruntimev1alpha1.AuthorizeHostRequest, []byte, error) {
			next := onTheSameHost(rebound(h.binding), h.binding)
			next.Statements = signed
			credential, err := authorize(t, next)
			return next, credential, err
		},
	}
	for way, end := range ways {
		for name, settled := range map[string]bool{"": false, ", settled": true} {
			t.Run("a host that restarted gets the volume back at "+way+name+", and what it had before stays out", func(t *testing.T) {
				vol := s.newVolume(t)
				h := s.hold(t, vol, 1, active)
				var old string
				if clients {
					old = f.Connect(t, h.binding, h.credential)
				}
				expectRequired(t, s.unpublishWith(t, h, nil), "Unpublish without a word of the host")
				s.stays(t, h, "before its host said anything")

				if clients && f.HoldExclusion != nil {
					works := f.HoldExclusion(t, vol)
					t.Cleanup(works)
					for range 2 {
						if _, _, err := end(t, h, over(t, h.binding, settled)); err == nil {
							t.Fatal("the volume is free before the old client is cut off")
						}
					}
					works()
				}
				next, credential, err := end(t, h, over(t, h.binding, settled))
				expectOK(t, err, "the release by the word that the host restarted")
				if bytes.Equal(credential, h.credential) {
					t.Fatal("the next binding has the credential of the one that is cut off")
				}
				s.restart(t)
				again, err := authorize(t, proto.CloneOf(next))
				expectOK(t, err, "AuthorizeHost of the next binding, repeated")
				if !bytes.Equal(again, credential) {
					t.Fatal("the next binding got another credential")
				}
				if s.f.CredentialWorks != nil {
					if s.f.CredentialWorks(t, h.binding.GetAttachmentId(), h.credential) {
						t.Fatal("the credential of the boot before still works")
					}
					if !s.f.CredentialWorks(t, next.GetAttachmentId(), credential) {
						t.Fatal("the host's next credential does not work")
					}
				}
				if clients {
					client := f.Connect(t, next, credential)
					if out := f.Exclusions(t, vol); len(out) != 1 || out[0] != old || client == old {
						t.Fatalf("the backend keeps %q excluded, want only %q, the client of the boot before; the next one is %q", out, old, client)
					}
					st := releaseOf(next, flushed, client)
					st.NoClientLeft = f.ExcludesCredentials
					expectOK(t, s.unpublishWith(t, held{binding: next}, []*corev1alpha1.SignedStatement{f.Sign(t, next.GetCellUid(), st)}), "Unpublish of the next holder")
				}
			})
		}
	}

	t.Run("the word that a host restarted ends no other binding", func(t *testing.T) {
		h := s.hold(t, s.newVolume(t), 1, active)
		other := proto.CloneOf(h.binding)
		other.BindingRevision++
		_, err := unpublish(t, h, over(t, other, false))
		expectRequired(t, err, "Unpublish with the word about another binding")
		s.stays(t, h, "after it")
	})
}
