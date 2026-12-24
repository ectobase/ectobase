// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

const (
	noReason       = corev1alpha1.UnsureReason_UNSURE_REASON_UNSPECIFIED
	generationOver = corev1alpha1.UnsureReason_UNSURE_REASON_GENERATION_OVER
	cutOff         = corev1alpha1.UnsureReason_UNSURE_REASON_CUT_OFF
)

// says is the statement of b's host that it is unsure of the attachment, and why.
func (v *generationVolume) says(t *testing.T, b boundTo, why corev1alpha1.UnsureReason, settled bool) []*corev1alpha1.SignedStatement {
	t.Helper()
	binding := v.bindings[attachmentOf(v.prefix, b)]
	st := releaseOf(binding, unsure)
	st.Host, st.UnsureReason, st.Settled = proto.CloneOf(b.host), why, settled
	return []*corev1alpha1.SignedStatement{v.g.f.Release.Sign(t, binding.GetCellUid(), st)}
}

// lets says that b's host let go with every write stored.
func (v *generationVolume) lets(t *testing.T, b boundTo) []*corev1alpha1.SignedStatement {
	t.Helper()
	binding := v.bindings[attachmentOf(v.prefix, b)]
	return []*corev1alpha1.SignedStatement{v.g.f.Release.Sign(t, binding.GetCellUid(), releaseOf(binding, flushed))}
}

func (v *generationVolume) unpublish(t *testing.T, b boundTo, signed []*corev1alpha1.SignedStatement) (*volumeruntimev1alpha1.UnpublishResponse, error) {
	t.Helper()
	return v.g.client(t, v.dial).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{
		AttachmentId: attachmentOf(v.prefix, b), VolumeId: v.id, Epoch: b.epoch, Statements: signed})
}

// excluded checks that b ends with signed as a cut-off holder, every time.
func (v *generationVolume) excluded(t *testing.T, b boundTo, signed []*corev1alpha1.SignedStatement, when string) {
	t.Helper()
	for range 2 {
		resp, err := v.unpublish(t, b, signed)
		expectOK(t, err, "Unpublish "+when)
		if !resp.GetExcluded() || resp.GetOutcome() != unsure {
			t.Fatalf("Unpublish %s answers excluded %v and %v, want true and %v", when, resp.GetExcluded(), resp.GetOutcome(), unsure)
		}
	}
}

func expectUnsure(t *testing.T, err error, what string) {
	t.Helper()
	expectRefused(t, err, eristatus.ReasonReleaseUnsure, what)
}

// rows are the generation rows of a volume's release: they need the word of a
// host.
func (g *volumeGenerations) rows(t *testing.T) {
	if g.f.Release == nil || !advertises(t, g.f.Dial, g.tm, capability.GenerationFencing) {
		return
	}
	s := generationSuite{f: g.f.Generations, restart: g.f.Restart, generationEndpoint: g.on(t, g.f.Dial)}
	// held is a new volume that host holds at epoch 1.
	held := func(t *testing.T, dial Dialer, host *corev1alpha1.HostIncarnation) (*generationVolume, boundTo) {
		t.Helper()
		v, b := g.newVolume(t, dial), boundTo{epoch: 1, host: host}
		expectOK(t, v.take(t, b), "a new attachment")
		return v, b
	}
	next := func(host *corev1alpha1.HostIncarnation) boundTo { return boundTo{epoch: 2, host: host} }

	t.Run("generations at a volume's release", func(t *testing.T) {
		for name, settled := range map[string]bool{"with a request unanswered": false, "settled": true} {
			t.Run("G8: a host that restarted ends its old generation with the first release, "+name, func(t *testing.T) {
				x := testIncarnation()
				v, b := held(t, g.f.Dial, x)
				other, ob := held(t, g.f.Dial, x)
				y := restarted(x)
				expectRequired(t, v.take(t, next(y)), "the next writer without a statement")
				s.ended(t, x, false, "before the release")
				v.excluded(t, b, v.says(t, b, generationOver, settled), "after a restart")
				s.ended(t, x, true, "after the release")
				expectOK(t, v.take(t, next(y)), "the next writer, on the same host")
				s.restart(t)
				other.excluded(t, ob, other.says(t, ob, generationOver, settled), "of its other volume")
				s.ended(t, y, false, "of the host's next generation")
			})
		}

		t.Run("G8: a newer binding of the attachment takes the statement too", func(t *testing.T) {
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			req := rebound(v.bindings[attachmentOf(v.prefix, b)])
			req.Host, req.Statements = restarted(x), v.says(t, b, generationOver, false)
			_, err := g.client(t, g.f.Dial).AuthorizeHost(t.Context(), req)
			expectOK(t, err, "AuthorizeHost at the next revision")
			s.ended(t, x, true, "after it")
			s.ended(t, req.GetHost(), false, "of the new binding")
		})

		t.Run("a statement about another generation than the binding's ends nothing", func(t *testing.T) {
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			wrong := boundTo{epoch: 1, host: restarted(x)}
			_, err := v.unpublish(t, b, v.says(t, wrong, generationOver, false))
			expectRequired(t, err, "Unpublish with another generation's statement")
			s.ended(t, x, false, "of the binding")
			s.ended(t, wrong.host, false, "of the statement")
			expectOK(t, v.take(t, b), "the holder afterwards")
		})

		t.Run("G9: a planned restart ends nothing", func(t *testing.T) {
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			other, ob := held(t, g.f.Dial, x)
			for w, wb := range map[*generationVolume]boundTo{v: b, other: ob} {
				resp, err := w.unpublish(t, wb, w.lets(t, wb))
				expectOK(t, err, "Unpublish")
				if resp.GetExcluded() || resp.GetOutcome() != flushed {
					t.Fatalf("Unpublish of a flushed volume answers excluded %v and %v", resp.GetExcluded(), resp.GetOutcome())
				}
			}
			expectOK(t, v.take(t, next(restarted(x))), "the next writer on the restarted host")
			s.ended(t, x, false, "after a restart that left nothing open")
			if g.f.Release.Exclusions != nil {
				if left := g.f.Release.Exclusions(t, v.id); len(left) > 0 {
					t.Fatalf("the backend keeps %q excluded", left)
				}
			}
		})

		t.Run("G10, G23: CUT_OFF counts only once the generation has ended", func(t *testing.T) {
			for _, settled := range []bool{true, false} {
				x := testIncarnation()
				v, b := held(t, g.f.Dial, x)
				said := v.says(t, b, cutOff, settled)
				for range 2 {
					_, err := v.unpublish(t, b, said)
					expectUnsure(t, err, "Unpublish with CUT_OFF of a generation that works")
				}
				s.ended(t, x, false, "after CUT_OFF alone")
				expectOK(t, v.take(t, b), "the holder afterwards")
				s.lose(t, x)
				v.excluded(t, b, said, "with CUT_OFF after the generation ended")
				expectOK(t, v.take(t, next(testIncarnation())), "the next writer")
			}
		})

		t.Run("G11, G22, G23: missing data is not lost with the generation, nor with the grant", func(t *testing.T) {
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			s.lose(t, x)
			for _, settled := range []bool{false, true} {
				_, err := v.unpublish(t, b, v.says(t, b, noReason, settled))
				expectUnsure(t, err, "Unpublish with UNSURE and no reason")
			}
			after := next(testIncarnation())
			for range 2 {
				// Nobody speaks of the old attachment any more.
				expectUnsure(t, v.take(t, after), "the next writer")
				s.restart(t)
			}
			for _, why := range []corev1alpha1.UnsureReason{cutOff, generationOver} {
				_, err := v.unpublish(t, b, v.says(t, b, why, false))
				expectUnsure(t, err, "Unpublish with "+why.String()+" after it said that a flush failed")
			}
			expectUnsure(t, v.take(t, after), "the next writer after a restart of the old host")
			expectOK(t, v.fence(t, lostFence{upTo: 1}), "Fence of the epoch, the operator's word")
			expectOK(t, v.take(t, after), "the next writer after the Fence")
		})

		t.Run("G12: a late statement about an ended generation changes nothing for the next", func(t *testing.T) {
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			said := v.says(t, b, generationOver, false)
			v.excluded(t, b, said, "after a restart")
			y := restarted(x)
			expectOK(t, v.take(t, next(y)), "the next writer on the same host")
			for range 2 {
				v.excluded(t, b, said, "again, while the host works in its next generation")
				s.ended(t, y, false, "after the late statement")
				expectOK(t, v.take(t, next(y)), "the holder of the next generation")
				s.restart(t)
			}
		})

		t.Run("G14: a crash while a release ends the generation leaves no OK", func(t *testing.T) {
			if s.f.StopEnding == nil {
				t.Skip("GenerationFixture.StopEnding is not set")
			}
			for _, step := range []EndingStep{BeforeRecord, BeforeBlock, BeforeReadBack} {
				works := s.f.StopEnding(t, step)
				if works == nil {
					continue
				}
				t.Cleanup(works) // more than once is fine
				x := testIncarnation()
				v, b := held(t, g.f.Dial, x)
				said := v.says(t, b, generationOver, false)
				for range 2 {
					if _, err := v.unpublish(t, b, said); err == nil {
						t.Fatal("Unpublish is OK before the block was seen in effect")
					}
					if v.take(t, next(restarted(x))) == nil {
						t.Fatal("the next writer got access before the block was seen in effect")
					}
					s.restart(t)
				}
				works()
				v.excluded(t, b, said, "once the backend works")
				expectOK(t, v.take(t, next(restarted(x))), "the next writer")
			}
		})

		t.Run("G21: CUT_OFF counts at every endpoint of the backend", func(t *testing.T) {
			x := testIncarnation()
			theirs, b := held(t, s.f.Shared, x)
			s.lose(t, x)
			theirs.excluded(t, b, theirs.says(t, b, cutOff, true), "with CUT_OFF at the other endpoint")
		})

		connect := func(t *testing.T, v *generationVolume, b boundTo) string {
			t.Helper()
			req := v.bindings[attachmentOf(v.prefix, b)]
			resp, err := g.client(t, v.dial).AuthorizeHost(t.Context(), req)
			expectOK(t, err, "AuthorizeHost")
			return g.f.Release.Connect(t, req, resp.GetCredential())
		}
		g.reliesRows(t, s, held, connect)

		t.Run("no client of an ended generation writes beside the next holder", func(t *testing.T) {
			if g.f.Release.Connect == nil || s.f.Writes == nil {
				t.Skip("ReleaseFixture.Connect or GenerationFixture.Writes is not set")
			}
			x := testIncarnation()
			v, b := held(t, g.f.Dial, x)
			other, ob := held(t, g.f.Dial, x)
			old := []string{connect(t, v, b), connect(t, other, ob)}
			for _, name := range old {
				if !s.f.Writes(t, name) {
					t.Fatalf("client %s cannot write while its generation works", name)
				}
			}
			expectOK(t, v.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, required: true}), "Fence of the lost host")
			// The other volume's client may write on: nobody relied on its end yet.
			for i, w := range []*generationVolume{v, other} {
				if i == 0 && s.f.Writes(t, old[i]) {
					t.Fatalf("client %s of the fenced volume still writes", old[i])
				}
				after := next(restarted(x))
				expectOK(t, w.take(t, after), "the next writer on the same host")
				if name := connect(t, w, after); !s.f.Writes(t, name) {
					t.Fatalf("client %s of the next generation cannot write", name)
				}
				if s.f.Writes(t, old[i]) {
					t.Fatal("the old client writes beside the new one")
				}
			}
		})
	})
}
