// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// The generation rows (core.HostIncarnation), on a backend that declares
// eri.ectobase.dev/generation-fencing. Those of this file hold for both runtimes;
// generationrelease.go has a volume's release, and generationplugins.go the
// plugins. A name such as G4 is that of the case in the contract.

// EndingStep is a moment at which a backend may crash while it ends a generation
// (core.HostIncarnation).
type EndingStep int

// The moments, in their order.
const (
	BeforeRecord EndingStep = iota + 1
	BeforeBlock
	BeforeReadBack
)

// GenerationFixture is what the generation rows need besides the endpoint. Shared
// is required of a backend that declares generation-fencing. Every other field is
// optional: the rows on it are skipped without it.
type GenerationFixture struct {
	// Shared connects to another endpoint of the service on the same backend, and
	// Separate to one on another backend. Both declare generation-fencing too.
	Shared, Separate Dialer
	// StopEnding makes every end of a generation stop at a moment, as in a crash,
	// until the returned func runs. nil from a backend that has no such moment.
	StopEnding func(t *testing.T, before EndingStep) (works func())
	// Unblock removes the backend's block of what an attachment got under a
	// generation, as an operator would.
	Unblock func(t *testing.T, generation, attachmentID string)
	// Blocked reports whether the backend blocks now what an attachment got under a
	// generation that has ended, asked of the backend itself. Without it, and without
	// Writes, the rows go by the provider's word.
	Blocked func(t *testing.T, generation, attachmentID string) bool
	// Writes reports whether a write of a client that ReleaseFixture.Connect
	// connected takes effect now.
	Writes func(t *testing.T, client string) bool
}

// generationEndpoint is a runtime as the rows of both services need it.
type generationEndpoint struct {
	// newSubject returns a new volume or network interface.
	newSubject func(t *testing.T) generationSubject
	// assess is AssessHosts of one host for a cell ("" is central).
	assess func(t *testing.T, cell string, host *corev1alpha1.HostIncarnation) (*corev1alpha1.HostReadiness, error)
	// writer: one holder at a time gets access (a volume).
	writer bool
}

// generationSubject is one volume or network interface. Its attachment ids follow
// from the epoch.
type generationSubject struct {
	// attachment is the id of the attachment at an epoch.
	attachment func(h boundTo) string
	// take gives the attachment at an epoch access on a host: Publish and
	// AuthorizeHost, or Commit.
	take func(t *testing.T, h boundTo) error
	// promote promotes the target at an epoch on its host; nil if the service
	// refuses no generation there.
	promote func(t *testing.T, h boundTo) error
	// fence is Fence. If f names lost hosts and the answer is no proof that the host
	// is cut off, it is HOST_ADDRESSES_REQUIRED, for a network too.
	fence func(t *testing.T, f lostFence) error
	// release ends the attachment at an epoch by its host's word.
	release  func(t *testing.T, h boundTo)
	delegate func(t *testing.T, d *corev1alpha1.Delegation) error
}

// boundTo is an attachment on a host. of is set for a cell's.
type boundTo struct {
	epoch int64
	mode  corev1alpha1.GrantMode // active if unset
	host  *corev1alpha1.HostIncarnation
	of    *corev1alpha1.Delegation
}

func (b boundTo) attachment() string {
	if b.of != nil {
		return at(b.of, b.epoch).id
	}
	return ""
}

func (b boundTo) grantMode() corev1alpha1.GrantMode {
	if b.mode == corev1alpha1.GrantMode_GRANT_MODE_UNSPECIFIED {
		return active
	}
	return b.mode
}

// lostFence is a Fence that may name lost hosts.
type lostFence struct {
	upTo     int64
	lost     []*corev1alpha1.HostIncarnation
	cellLost bool
	required bool
	cell     *corev1alpha1.DelegationRef
}

// restarted is host in its next generation: the same Host.
func restarted(host *corev1alpha1.HostIncarnation) *corev1alpha1.HostIncarnation {
	next := proto.CloneOf(host)
	next.Generation = unique("gen")
	return next
}

type generationSuite struct {
	f       GenerationFixture
	restart func(t *testing.T)
	generationEndpoint
}

// ended checks that the backend says of host's generation whether it has ended. That
// says of no attachment that it is cut off (out).
func (s generationSuite) ended(t *testing.T, host *corev1alpha1.HostIncarnation, want bool, when string) {
	t.Helper()
	got, err := s.assess(t, "", host)
	expectOK(t, err, "AssessHosts "+when)
	if got.GetGenerationEnded() != want {
		t.Fatalf("AssessHosts %s says generation_ended %v of %s, want %v", when, got.GetGenerationEnded(), host.GetGeneration(), want)
	}
}

// out checks that the backend cuts off what sub's attachment h got, whose generation
// has ended: a call that relied on it was OK.
func (s generationSuite) out(t *testing.T, sub generationSubject, h boundTo, when string) {
	t.Helper()
	if s.f.Blocked != nil && !s.f.Blocked(t, h.host.GetGeneration(), sub.attachment(h)) {
		t.Fatalf("the backend does not block the old attachment at epoch %d %s", h.epoch, when)
	}
}

// refused checks that nothing new starts under host's generation, and that the
// refused request left nothing behind.
func (s generationSuite) refused(t *testing.T, host *corev1alpha1.HostIncarnation, when string) {
	t.Helper()
	sub := s.newSubject(t)
	for range 2 {
		expectRefused(t, sub.take(t, boundTo{epoch: 1, host: host}), eristatus.ReasonGenerationEnded, "a new attachment under the ended generation "+when)
	}
	expectOK(t, sub.take(t, boundTo{epoch: 1, host: restarted(host)}), "the same attachment on the host's next generation "+when)
}

// on returns a new subject that host holds at epoch 1.
func (s generationSuite) on(t *testing.T, host *corev1alpha1.HostIncarnation) generationSubject {
	t.Helper()
	sub := s.newSubject(t)
	expectOK(t, sub.take(t, boundTo{epoch: 1, host: host}), "a new attachment on "+host.GetName())
	return sub
}

// lose ends host's generation by the Fence of an attachment on it, and returns
// the subject.
func (s generationSuite) lose(t *testing.T, host *corev1alpha1.HostIncarnation) generationSubject {
	t.Helper()
	sub := s.on(t, host)
	expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{host}, required: true}), "Fence of a lost host")
	s.out(t, sub, boundTo{epoch: 1, host: host}, "after its Fence")
	return sub
}

// unproven checks the answer to a Fence that names lost hosts, but not the one of
// the binding: a refusal that names host as it is on record, or OK if the backend
// cut off the attachment's own clients.
func (s generationSuite) unproven(t *testing.T, err error, host *corev1alpha1.HostIncarnation) {
	t.Helper()
	if err == nil && s.writer {
		return
	}
	expectRefused(t, err, eristatus.ReasonHostAddressesRequired, "Fence that does not name the generation on record")
	if !strings.Contains(err.Error(), host.GetName()) || !strings.Contains(err.Error(), host.GetGeneration()) {
		t.Fatalf("the refusal does not name host %s and its generation %s: %v", host.GetName(), host.GetGeneration(), err)
	}
}

func generationRows(t *testing.T, f GenerationFixture, dial Dialer, tm timing, restart func(t *testing.T), on func(t *testing.T, dial Dialer) generationEndpoint) {
	if !advertises(t, dial, tm, capability.GenerationFencing) {
		withoutGenerationFencing(t, on(t, dial))
		return
	}
	required(t, "GenerationFixture", "Shared", f.Shared == nil)
	if restart == nil {
		t.Fatalf("the endpoint reports %s, so the fixture's Restart is required", capability.GenerationFencing)
	}
	s := generationSuite{f: f, restart: restart, generationEndpoint: on(t, dial)}
	t.Run("generations", func(t *testing.T) {
		s.endingRows(t)
		s.scopeRows(t)
		s.crashRows(t)
		s.sharingRows(t, tm, on)
	})
}

// endingRows check what an ended generation means.
func (s generationSuite) endingRows(t *testing.T) {
	t.Run("a request needs a generation, and so does a lost host", func(t *testing.T) {
		bare := testIncarnation()
		bare.Generation = ""
		odd := testIncarnation()
		odd.Generation = "not a label value"
		sub := s.newSubject(t)
		expectCode(t, sub.take(t, boundTo{epoch: 1, host: bare}), codes.InvalidArgument, "a new attachment without a generation")
		expectCode(t, sub.take(t, boundTo{epoch: 1, host: odd}), codes.InvalidArgument, "a new attachment with a generation that is no label value")
		expectOK(t, sub.take(t, boundTo{epoch: 1, host: testIncarnation()}), "a new attachment")
		expectCode(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{bare}}), codes.InvalidArgument, "Fence of a lost host without a generation")
	})

	t.Run("G1: a name the provider never saw is never refused", func(t *testing.T) {
		s.lose(t, testIncarnation())
		fresh := testIncarnation()
		s.ended(t, fresh, false, "of a new name")
		s.on(t, fresh)
		s.ended(t, fresh, false, "of a name in use")
	})

	t.Run("G2, G3: nothing starts under an ended generation, and the host works under its next", func(t *testing.T) {
		x := testIncarnation()
		other := s.on(t, x)
		var migrating generationSubject
		if s.writer {
			migrating = s.on(t, testIncarnation())
			expectOK(t, migrating.take(t, boundTo{epoch: 2, mode: target, host: x}), "a migration target under the generation")
		}
		lost := s.lose(t, x)
		y := restarted(x)
		for _, when := range []string{"after the Fence", "after a restart"} {
			s.ended(t, x, true, when)
			s.refused(t, x, when)
			expectRefused(t, other.take(t, boundTo{epoch: 1, host: x}), eristatus.ReasonGenerationEnded, "an attachment from before "+when)
			if migrating.promote != nil {
				expectRefused(t, migrating.promote(t, boundTo{epoch: 2, mode: target, host: x}), eristatus.ReasonGenerationEnded, "Promote "+when)
			}
			s.ended(t, y, false, "of the next generation "+when)
			s.restart(t)
		}
		expectOK(t, lost.take(t, boundTo{epoch: 2, host: y}), "the lost subject's next epoch on the same host")
		s.on(t, y)
	})

	t.Run("G12: a late Fence about an ended generation changes nothing for the next", func(t *testing.T) {
		x := testIncarnation()
		sub := s.lose(t, x)
		y := restarted(x)
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: y}), "the next epoch on the same host")
		beside := s.on(t, y)
		for range 2 {
			expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, required: true}), "the same Fence again")
			s.ended(t, x, true, "after the same Fence again")
			s.ended(t, y, false, "after the same Fence again")
			expectOK(t, sub.take(t, boundTo{epoch: 2, host: y}), "the holder of the next generation")
			expectOK(t, beside.take(t, boundTo{epoch: 1, host: y}), "another holder of the next generation")
			s.restart(t)
		}
	})

	t.Run("G13: a binding of an ended generation stands in nobody's way, whatever became of its grant", func(t *testing.T) {
		x := testIncarnation()
		left := s.on(t, x)
		if s.writer {
			expectRequired(t, left.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next writer beside the holder")
		}
		s.lose(t, x)
		s.restart(t)
		expectOK(t, left.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder")
		s.out(t, left, boundTo{epoch: 1, host: x}, "once the next holder has access")

		delegated := s.on(t, testIncarnation())
		d := newDelegation(delegatedBase, delegatedEnd)
		err := delegated.delegate(t, d)
		if isUnimplemented(err) {
			return
		}
		expectReason(t, err, eristatus.ReasonInUse, "Delegate beside a holder")
		over := testIncarnation()
		delegated = s.on(t, over)
		s.lose(t, over)
		expectOK(t, delegated.delegate(t, d), "Delegate beside a holder of an ended generation")
		s.out(t, delegated, boundTo{epoch: 1, host: over}, "once the volume or interface is delegated")
	})
}

// scopeRows check which generations a Fence ends.
func (s generationSuite) scopeRows(t *testing.T) {
	t.Run("G4: a Fence that names an older generation than the record ends nothing, and is no proof", func(t *testing.T) {
		x := testIncarnation()
		older := restarted(x)
		sub, beside := s.on(t, x), s.on(t, x)
		for range 2 {
			s.unproven(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{older}, required: true}), x)
			s.ended(t, x, false, "of the one on record")
			s.ended(t, older, false, "of the one the caller named")
			expectOK(t, beside.take(t, boundTo{epoch: 1, host: x}), "another holder on the host")
			s.restart(t)
		}
		s.lose(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{older, x}, required: true}), "Fence that names both")
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder")
	})

	t.Run("G4: the Fence with the right name after one with an older name ends it", func(t *testing.T) {
		x := testIncarnation()
		sub := s.on(t, x)
		s.unproven(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{restarted(x)}, required: true}), x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, required: true}), "Fence that names the one on record")
		s.ended(t, x, true, "after the right name")
	})

	t.Run("G27: a Fence without lost_hosts, then the same with the host, ends its generation", func(t *testing.T) {
		x := testIncarnation()
		sub, beside := s.on(t, x), s.on(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1}), "Fence without lost_hosts")
		s.ended(t, x, false, "after the Fence without lost_hosts")
		s.restart(t)
		s.unproven(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{restarted(x)}, required: true}), x)
		s.ended(t, x, false, "after a Fence with another generation of the host")
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: x}), "another holder on the host")
		expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, required: true}), "Fence that names the one on record")
		s.ended(t, x, true, "after the right name")
		s.refused(t, x, "after the right name")
		expectOK(t, beside.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder of another subject of the host")
	})

	t.Run("G28: a later Fence about another host does not wait for an attachment that was cut off before", func(t *testing.T) {
		x, y := testIncarnation(), testIncarnation()
		sub := s.on(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1}), "Fence of the first epoch, on a live host")
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: y}), "the second epoch")
		s.restart(t)
		expectOK(t, sub.fence(t, lostFence{upTo: 2, lost: []*corev1alpha1.HostIncarnation{y}, required: true}), "Fence of the second epoch, on a lost host")
		s.ended(t, y, true, "of the lost host")
		s.ended(t, x, false, "of the host that was alive at the earlier Fence")
	})

	t.Run("G24: a late Fence about a host that is back leaves its new generation alone", func(t *testing.T) {
		x := testIncarnation()
		sub := s.on(t, x)
		sub.release(t, boundTo{epoch: 1, host: x})
		y := restarted(x)
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: y}), "the next epoch on the same host")
		beside := s.on(t, y)
		s.unproven(t, sub.fence(t, lostFence{upTo: 2, lost: []*corev1alpha1.HostIncarnation{x}, required: true}), y)
		s.ended(t, y, false, "of the host that is back")
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: y}), "another holder on the host that is back")
		s.on(t, y)
	})

	t.Run("G5: a Fence does not end the generation of a host it does not call lost", func(t *testing.T) {
		x, another := testIncarnation(), testIncarnation()
		sub, beside := s.on(t, x), s.on(t, x)
		s.unproven(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{another}, required: true}), x)
		s.ended(t, x, false, "of the binding's host")
		s.ended(t, another, false, "of the host called lost, which has nothing on record")
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: x}), "another holder on the binding's host")
	})

	t.Run("G6: the Fence of a live host ends no generation, and its other attachments go on", func(t *testing.T) {
		x := testIncarnation()
		sub, beside := s.on(t, x), s.on(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1}), "Fence without lost_hosts")
		s.ended(t, x, false, "after the Fence of a live host")
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: x}), "another holder on the host")
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: x}), "the next epoch on the host, in the same generation")
	})

	t.Run("a Fence leaves the generation of a binding that was cut off before", func(t *testing.T) {
		x, y := testIncarnation(), testIncarnation()
		sub := s.on(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1}), "Fence of the first epoch")
		expectOK(t, sub.take(t, boundTo{epoch: 2, host: y}), "the second epoch")
		expectOK(t, sub.fence(t, lostFence{upTo: 2, cellLost: true}), "Fence of the lost cell")
		s.ended(t, y, true, "of the open holder's host")
		s.ended(t, x, false, "of the host whose attachment was cut off before")
	})

	t.Run("G7: a lost cell ends every generation in the range, and none outside", func(t *testing.T) {
		x, foreign := testIncarnation(), testIncarnation()
		sub, beside := s.on(t, x), s.on(t, foreign)
		expectOK(t, sub.fence(t, lostFence{upTo: 1, cellLost: true, required: true}), "Fence of a lost cell")
		s.ended(t, x, true, "of the range's host")
		s.ended(t, foreign, false, "of another host")
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: foreign}), "the holder on the other host")
	})

	t.Run("a cell ends generations of its own hosts only, and calls no cell lost", func(t *testing.T) {
		d, other := newDelegation(delegatedBase, delegatedEnd), newDelegation(delegatedBase, delegatedEnd)
		sub, foreign := s.newSubject(t), s.newSubject(t)
		err := sub.delegate(t, d)
		if isUnimplemented(err) {
			t.Skip("the backend takes no delegation")
		}
		expectOK(t, err, "Delegate")
		expectOK(t, foreign.delegate(t, other), "Delegate to another cell")
		own, theirs := testIncarnation(), testIncarnation()
		for cell, host := range map[string]*corev1alpha1.HostIncarnation{d.GetCellUid(): own, other.GetCellUid(): theirs} {
			_, err := s.assess(t, cell, host)
			expectOK(t, err, "AssessHosts of the cell")
		}
		expectOK(t, sub.take(t, boundTo{epoch: delegatedBase + 1, host: own, of: d}), "a cell's attachment")
		expectOK(t, foreign.take(t, boundTo{epoch: delegatedBase + 1, host: theirs, of: other}), "another cell's attachment")

		expectCode(t, sub.fence(t, lostFence{upTo: delegatedBase + 1, cellLost: true, cell: ref(d)}), codes.InvalidArgument, "a cell's Fence with cell_lost")
		s.ended(t, own, false, "after the invalid Fence")
		expectOK(t, sub.fence(t, lostFence{upTo: delegatedBase + 1, lost: []*corev1alpha1.HostIncarnation{own, theirs}, required: true, cell: ref(d)}), "a cell's Fence that names another cell's host too")
		s.ended(t, own, true, "of the cell's host")
		s.ended(t, theirs, false, "of the other cell's host")
		expectOK(t, foreign.take(t, boundTo{epoch: delegatedBase + 1, host: theirs, of: other}), "the other cell's attachment")
	})
}

// crashRows check the order of the steps that end a generation.
func (s generationSuite) crashRows(t *testing.T) {
	for step, name := range map[EndingStep]string{BeforeRecord: "before the record", BeforeBlock: "before the block", BeforeReadBack: "before the block is read back"} {
		t.Run("G14: a crash "+name+" leaves no OK, and the Fence finishes later", func(t *testing.T) {
			if s.f.StopEnding == nil {
				t.Skip("GenerationFixture.StopEnding is not set")
			}
			x := testIncarnation()
			sub, beside, refusing := s.on(t, x), s.on(t, x), s.newSubject(t)
			works := s.f.StopEnding(t, step)
			if works == nil {
				t.Skip("the backend has no such moment")
			}
			t.Cleanup(works) // more than once is fine
			fence := func() error {
				return sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, required: true})
			}
			for range 2 {
				if fence() == nil {
					t.Fatal("Fence is OK before the block was seen in effect")
				}
				if step > BeforeRecord {
					expectRefused(t, refusing.take(t, boundTo{epoch: 1, host: x}), eristatus.ReasonGenerationEnded, "a new attachment once the generation is on record")
				}
				if s.writer {
					if sub.take(t, boundTo{epoch: 2, host: testIncarnation()}) == nil {
						t.Fatal("the next writer got access while the old one's block is not known to be in effect")
					}
					if beside.take(t, boundTo{epoch: 2, host: testIncarnation()}) == nil {
						t.Fatal("the next writer of another volume got access while the block is not known to be in effect")
					}
				}
				s.restart(t)
			}
			works()
			expectOK(t, fence(), "the repeated Fence")
			s.ended(t, x, true, "after the repeated Fence")
			s.refused(t, x, "after the repeated Fence")
			expectOK(t, sub.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder")
			expectOK(t, beside.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder of the other subject")
			s.out(t, beside, boundTo{epoch: 1, host: x}, "once the next holder of the other subject has access")
		})
	}

	t.Run("G15: a generation stays ended when an operator removes the block", func(t *testing.T) {
		if s.f.Unblock == nil {
			t.Skip("GenerationFixture.Unblock is not set")
		}
		x := testIncarnation()
		s.f.Unblock(t, x.GetGeneration(), s.lose(t, x).attachment(boundTo{epoch: 1, host: x}))
		for _, when := range []string{"without its block", "without its block, after a restart"} {
			got, err := s.assess(t, "", x)
			expectOK(t, err, "AssessHosts "+when)
			if !got.GetGenerationEnded() {
				t.Fatalf("AssessHosts %s no longer says generation_ended", when)
			}
			s.refused(t, x, when)
			s.restart(t)
		}
	})
}

// sharingRows check that the record of ended generations is the backend's.
func (s generationSuite) sharingRows(t *testing.T, tm timing, on func(t *testing.T, dial Dialer) generationEndpoint) {
	t.Run("G21: every endpoint of the backend knows what one of them ended", func(t *testing.T) {
		if !advertises(t, s.f.Shared, tm, capability.GenerationFencing) {
			t.Fatalf("the endpoints of one backend do not all declare %s", capability.GenerationFencing)
		}
		shared := generationSuite{f: s.f, restart: func(*testing.T) {}, generationEndpoint: on(t, s.f.Shared)}
		x := testIncarnation()
		theirs := shared.on(t, x)
		s.lose(t, x)
		shared.ended(t, x, true, "at the other endpoint")
		shared.refused(t, x, "at the other endpoint")
		expectOK(t, theirs.take(t, boundTo{epoch: 2, host: testIncarnation()}), "the next holder after the other endpoint's own binding")
	})

	t.Run("G21: another backend still takes the generation", func(t *testing.T) {
		if s.f.Separate == nil {
			t.Skip("GenerationFixture.Separate is not set")
		}
		// Its blocks are not those the fixture asks about.
		separate := generationSuite{restart: func(*testing.T) {}, generationEndpoint: on(t, s.f.Separate)}
		x := testIncarnation()
		theirs := separate.on(t, x)
		s.lose(t, x)
		separate.ended(t, x, false, "at another backend")
		separate.on(t, x)
		expectOK(t, theirs.take(t, boundTo{epoch: 1, host: x}), "its holder under the generation")
	})
}

// withoutGenerationFencing checks G19: a backend without the capability reads
// none of the fields.
func withoutGenerationFencing(t *testing.T, e generationEndpoint) {
	t.Run("G19: without generation-fencing, generations and lost_hosts mean nothing", func(t *testing.T) {
		s := generationSuite{generationEndpoint: e}
		x := testIncarnation()
		sub, beside := s.on(t, x), s.on(t, x)
		expectOK(t, sub.fence(t, lostFence{upTo: 1, lost: []*corev1alpha1.HostIncarnation{x}, cellLost: true}), "Fence with lost_hosts and cell_lost")
		if got, err := s.assess(t, "", x); err == nil && got.GetGenerationEnded() {
			t.Fatal("AssessHosts says generation_ended")
		}
		s.on(t, x)
		expectOK(t, beside.take(t, boundTo{epoch: 1, host: x}), "another holder on the host")
		// Core never asks for this: another generation comes with another binding. A backend
		// that ignores the generation knows the holder, and one that keeps the host as it is
		// named has another binding.
		if err := beside.take(t, boundTo{epoch: 1, host: restarted(x)}); err != nil {
			reason := eristatus.ReasonBindingRevisionConflict
			if !s.writer {
				reason = eristatus.ReasonConflict
			}
			expectRefused(t, err, reason, "the same holder, named with another generation")
		}
	})
}

// networkGenerations is a NetworkRuntime as the generation rows need it.
func networkGenerations(f NetworkRuntimeFixture, tm timing, newNetwork func(t *testing.T) network) func(t *testing.T, dial Dialer) generationEndpoint {
	return func(_ *testing.T, dial Dialer) generationEndpoint {
		client := func(t *testing.T) networkruntimev1alpha1.NetworkRuntimeClient {
			return networkruntimev1alpha1.NewNetworkRuntimeClient(connect(t, dial, tm.call))
		}
		return generationEndpoint{
			assess: func(t *testing.T, cell string, host *corev1alpha1.HostIncarnation) (*corev1alpha1.HostReadiness, error) {
				resp, err := client(t).AssessHosts(t.Context(), &networkruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: []*corev1alpha1.HostTarget{{Host: host}}})
				return only(resp.GetHosts()), err
			},
			newSubject: func(t *testing.T) generationSubject {
				n, prefix := newNetwork(t), unique("att")
				taken := map[string]int64{}
				cleanup(t, tm, func(ctx context.Context) error {
					c := client(t)
					if _, err := c.Fence(ctx, &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: delegatedEnd, Reason: "conformance"}); err != nil {
						return err
					}
					for id, epoch := range taken {
						if _, err := c.Withdraw(ctx, &networkruntimev1alpha1.WithdrawRequest{AttachmentId: id, Subject: n.subject, Epoch: epoch}); err != nil {
							return err
						}
					}
					return nil
				})
				return generationSubject{
					attachment: func(b boundTo) string { return attachmentOf(prefix, b) },
					take: func(t *testing.T, b boundTo) error {
						req := n.commitReq(attachmentOf(prefix, b), b.epoch, b.grantMode())
						req.Host, taken[req.GetAttachmentId()] = b.host, b.epoch
						if b.of != nil {
							req.Delegation = ref(b.of)
							req.Context = b.of.GetContext()
						}
						_, err := client(t).Commit(t.Context(), req)
						return err
					},
					fence: func(t *testing.T, l lostFence) error {
						resp, err := client(t).Fence(t.Context(), &networkruntimev1alpha1.FenceRequest{Subject: n.subject, UpToEpoch: l.upTo, Reason: "HostLost",
							LostHosts: l.lost, CellLost: l.cellLost, Delegation: l.cell})
						if missed := resp.GetHostNotCutOff(); err == nil && missed != "" {
							return eristatus.New(codes.FailedPrecondition, eristatus.ReasonHostAddressesRequired, "%s", missed)
						}
						return err
					},
					release: func(t *testing.T, b boundTo) {
						t.Helper()
						_, err := client(t).Withdraw(t.Context(), &networkruntimev1alpha1.WithdrawRequest{AttachmentId: attachmentOf(prefix, b), Subject: n.subject, Epoch: b.epoch})
						expectOK(t, err, "Withdraw")
					},
					delegate: func(t *testing.T, d *corev1alpha1.Delegation) error {
						_, err := client(t).Delegate(t.Context(), &networkruntimev1alpha1.DelegateRequest{Subject: n.subject, Delegation: d})
						return err
					},
				}
			},
		}
	}
}

func attachmentOf(prefix string, b boundTo) string {
	if b.of != nil {
		return b.attachment()
	}
	return prefix + "-" + string(rune('a'+b.epoch%26))
}

func only(hosts []*corev1alpha1.HostReadiness) *corev1alpha1.HostReadiness {
	if len(hosts) != 1 {
		return nil
	}
	return hosts[0]
}

// volumeGenerations is a VolumeRuntime as the generation rows need it.
type volumeGenerations struct {
	f         VolumeRuntimeFixture
	tm        timing
	createReq func(id string) *volumeruntimev1alpha1.CreateVolumeRequest
}

func (g *volumeGenerations) client(t *testing.T, dial Dialer) volumeruntimev1alpha1.VolumeRuntimeClient {
	return volumeruntimev1alpha1.NewVolumeRuntimeClient(connect(t, dial, g.tm.call))
}

// generationVolume is a volume of the generation rows. bindings are what its
// attachments were last authorized with, or tried to be.
type generationVolume struct {
	g          *volumeGenerations
	dial       Dialer
	id, prefix string
	published  map[string]bool
	bindings   map[string]*volumeruntimev1alpha1.AuthorizeHostRequest
}

func (g *volumeGenerations) newVolume(t *testing.T, dial Dialer) *generationVolume {
	t.Helper()
	v := &generationVolume{g: g, dial: dial, id: unique("vol"), prefix: unique("att"), published: map[string]bool{}, bindings: map[string]*volumeruntimev1alpha1.AuthorizeHostRequest{}}
	_, err := g.client(t, dial).CreateVolume(t.Context(), g.createReq(v.id))
	expectOK(t, err, "CreateVolume")
	cleanup(t, g.tm, func(ctx context.Context) error {
		c := g.client(t, dial)
		if _, err := c.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: v.id, UpToEpoch: delegatedEnd, Reason: "conformance"}); err != nil {
			return err
		}
		for id, b := range v.bindings {
			if _, err := c.Unpublish(ctx, &volumeruntimev1alpha1.UnpublishRequest{AttachmentId: id, VolumeId: v.id, Epoch: b.GetEpoch()}); err != nil {
				return err
			}
		}
		_, err := c.DeleteVolume(ctx, &volumeruntimev1alpha1.DeleteVolumeRequest{VolumeId: v.id})
		return err
	})
	return v
}

// take publishes b's attachment, once, and authorizes it with the statements.
func (v *generationVolume) take(t *testing.T, b boundTo, said ...*corev1alpha1.SignedStatement) error {
	t.Helper()
	req := authorizeReq(attachmentOf(v.prefix, b), v.id, b.epoch, b.grantMode(), v.g.f.HostAddresses)
	req.Host, req.Statements = b.host, said
	pub := publishReq(req.GetAttachmentId(), v.id, b.epoch, b.grantMode())
	if b.of != nil {
		req.CellUid, req.Delegation, pub.Delegation = b.of.GetCellUid(), ref(b.of), ref(b.of)
	}
	c := v.g.client(t, v.dial)
	v.bindings[req.GetAttachmentId()] = req
	if !v.published[req.GetAttachmentId()] {
		if _, err := c.Publish(t.Context(), pub); err != nil {
			return err
		}
		v.published[req.GetAttachmentId()] = true
	}
	_, err := c.AuthorizeHost(t.Context(), req)
	return err
}

func (v *generationVolume) fence(t *testing.T, l lostFence) error {
	t.Helper()
	_, err := v.g.client(t, v.dial).Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: v.id, UpToEpoch: l.upTo, Reason: "HostLost",
		LostHosts: l.lost, CellLost: l.cellLost, HostExclusionRequired: l.required, Delegation: l.cell})
	return err
}

func (g *volumeGenerations) on(_ *testing.T, dial Dialer) generationEndpoint {
	return generationEndpoint{
		writer: true,
		assess: func(t *testing.T, cell string, host *corev1alpha1.HostIncarnation) (*corev1alpha1.HostReadiness, error) {
			resp, err := g.client(t, dial).AssessHosts(t.Context(), &volumeruntimev1alpha1.AssessHostsRequest{CellUid: cell, Hosts: []*corev1alpha1.HostTarget{{Host: host}}})
			return only(resp.GetHosts()), err
		},
		newSubject: func(t *testing.T) generationSubject {
			t.Helper()
			v := g.newVolume(t, dial)
			return generationSubject{
				attachment: func(b boundTo) string { return attachmentOf(v.prefix, b) },
				take:       func(t *testing.T, b boundTo) error { t.Helper(); return v.take(t, b) },
				promote: func(t *testing.T, b boundTo) error {
					_, err := g.client(t, dial).Promote(t.Context(), promoteBound(v.bindings[attachmentOf(v.prefix, b)]))
					return err
				},
				fence: v.fence,
				release: func(t *testing.T, b boundTo) {
					t.Helper()
					var said []*corev1alpha1.SignedStatement
					if g.f.Release != nil {
						said = v.lets(t, b)
					}
					_, err := v.unpublish(t, b, said)
					expectOK(t, err, "Unpublish")
				},
				delegate: func(t *testing.T, d *corev1alpha1.Delegation) error {
					_, err := g.client(t, dial).Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: v.id, Delegation: d})
					return err
				},
			}
		},
	}
}
