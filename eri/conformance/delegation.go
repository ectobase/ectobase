// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// The delegation rows check core.Delegation, of every backend: what Delegate
// answers, what a cell's call does and what central's does, by what the backend
// has on record. "The holder stays" means that its next call is served.
//
// Of the provider boundary's eight cases, a backend answers seven, and the rows
// cover them: a subject delegated to another cell, a Fence above the own range,
// a cell's call that would end the delegation, an attachment_id of another
// cell, a call delayed past the revocation, a restart after it, and a subject
// without a record. The eighth, a Fence of another cell's host addresses, is
// not the backend's: the provider process checks a cell's addresses against its
// own configuration. What the backend owes there is to cut off no host for a
// Fence it refuses or that fences nothing (addressRows).

const (
	// delegatedBase and delegatedEnd are the range the rows delegate: the
	// cell's epochs are 11 to 20.
	delegatedBase, delegatedEnd = 10, 20
)

// grantCall is one call on an attachment. cell is set on a cell's, ends on
// central's release of a base grant.
type grantCall struct {
	id    string
	epoch int64
	mode  corev1alpha1.GrantMode
	cell  *corev1alpha1.DelegationRef
	ends  *corev1alpha1.EndedDelegation
	// host is the one AuthorizeHost names; nil: a new one with the fixture's
	// addresses.
	host *corev1alpha1.HostTarget
}

// on is c on host h.
func (c grantCall) on(h *corev1alpha1.HostTarget) grantCall {
	c.host = h
	return c
}

type fenceCall struct {
	upTo      int64
	cell      *corev1alpha1.DelegationRef
	ends      *corev1alpha1.EndedDelegation
	addresses []string
	exclusion bool // host_exclusion_required
}

// delegable are a service's verbs on one subject. authorize is nil on a
// service without AuthorizeHost, and unfence on one without Unfence.
type delegable struct {
	delegate                             func(context.Context, *corev1alpha1.Delegation) error
	acquire, authorize, promote, release func(context.Context, grantCall) error
	fence                                func(context.Context, fenceCall) error
	unfence                              func(context.Context, *corev1alpha1.DelegationRef) error
	// assess asks about hosts for the cell with this UID, "" for central.
	assess func(ctx context.Context, cell string, hosts ...*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error)
}

// delegationSuite adapts one service to the delegation rows.
type delegationSuite struct {
	dial                     Dialer
	tm                       timing
	acquireVerb, releaseVerb string
	// writer: a holder ends released or fenced, never by another call.
	writer bool
	// maxEpoch is the highest epoch the backend orders; 0 if it has no limit
	// of its own.
	maxEpoch int64
	restart  func(t *testing.T)
	// noAddressFences: the backend ignores a Fence's host_addresses.
	noAddressFences bool
	// newSubject returns a subject no other subtest uses, as a function that
	// connects to the backend and returns the verbs on it.
	newSubject func(t *testing.T) (connect func(t *testing.T) delegable)
}

// delegated is a subject under test. It releases what a row left when the row
// ends: it fences everything, then releases every delegation and attachment the
// row named, as central does.
type delegated struct {
	delegable
	t       *testing.T
	suite   delegationSuite
	connect func(t *testing.T) delegable
	given   []*corev1alpha1.Delegation
	calls   []grantCall
}

func (s delegationSuite) subject(t *testing.T) *delegated {
	t.Helper()
	d := &delegated{t: t, suite: s, connect: s.newSubject(t)}
	d.delegable = d.connect(t)
	cleanup(t, s.tm, func(ctx context.Context) error {
		var high int64
		for _, g := range d.given {
			high = max(high, g.GetUpToEpoch())
		}
		if high > 0 {
			if err := d.fence(ctx, fenceCall{upTo: high}); err != nil {
				return err
			}
			if d.unfence != nil {
				if err := d.unfence(ctx, nil); err != nil {
					return err
				}
			}
		}
		for _, g := range d.given {
			if err := d.release(ctx, baseRelease(g)); err != nil {
				return err
			}
		}
		for _, c := range d.calls {
			if err := d.release(ctx, grantCall{id: c.id, epoch: c.epoch}); err != nil {
				return err
			}
		}
		return nil
	})
	return d
}

// restart restarts the backend and connects to it again.
func (d *delegated) restart() {
	d.t.Helper()
	d.suite.restart(d.t)
	d.delegable = d.connect(d.t)
}

func newDelegation(base, upTo int64) *corev1alpha1.Delegation {
	return &corev1alpha1.Delegation{
		AssignmentUid: unique("assignment"), CellUid: unique("cell"), BaseAttachmentId: unique("base"),
		BaseEpoch: base, UpToEpoch: upTo,
	}
}

func ref(d *corev1alpha1.Delegation) *corev1alpha1.DelegationRef {
	return &corev1alpha1.DelegationRef{AssignmentUid: d.GetAssignmentUid(), CellUid: d.GetCellUid()}
}

func ended(d *corev1alpha1.Delegation) *corev1alpha1.EndedDelegation {
	return &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: d.GetUpToEpoch()}
}

// at is the call of d's cell on its attachment at epoch.
func at(d *corev1alpha1.Delegation, epoch int64) grantCall {
	return grantCall{id: d.GetBaseAttachmentId() + "." + strconv.FormatInt(epoch, 10), epoch: epoch, mode: active, cell: ref(d)}
}

// baseRelease is central's release of the grant d was given with.
func baseRelease(d *corev1alpha1.Delegation) grantCall {
	return grantCall{id: d.GetBaseAttachmentId(), epoch: d.GetBaseEpoch(), ends: ended(d)}
}

// give delegates d, which must succeed.
func (d *delegated) give(g *corev1alpha1.Delegation) *corev1alpha1.Delegation {
	d.t.Helper()
	expectOK(d.t, d.tryGive(g), "Delegate")
	return g
}

func (d *delegated) tryGive(g *corev1alpha1.Delegation) error {
	d.given = append(d.given, g)
	return d.delegate(d.t.Context(), g)
}

func (d *delegated) tryAcquire(c grantCall) error {
	d.calls = append(d.calls, c)
	return d.acquire(d.t.Context(), c)
}

// before gives the subject an earlier delegation, of the epochs 2 to 8, whose cell
// held it at 5. It has ended, and its attachment is fenced and not released.
func (d *delegated) before() (earlier *corev1alpha1.Delegation, older grantCall) {
	d.t.Helper()
	earlier = d.give(newDelegation(1, 8))
	older = at(earlier, 5)
	d.serves(older, "of an earlier cell")
	d.mustFence(fenceCall{upTo: 8, ends: ended(earlier)})
	older.cell = nil
	return earlier, older
}

// serves checks that c holds the subject: its calls are served.
func (d *delegated) serves(c grantCall, when string) {
	d.t.Helper()
	expectOK(d.t, d.tryAcquire(c), d.suite.acquireVerb+" "+when)
	if d.authorize != nil {
		expectOK(d.t, d.authorize(d.t.Context(), c), "AuthorizeHost "+when)
	}
}

func (d *delegated) mustFence(f fenceCall) {
	d.t.Helper()
	expectOK(d.t, d.fence(d.t.Context(), f), "Fence")
}

func (d *delegated) mustRelease(c grantCall) {
	d.t.Helper()
	expectOK(d.t, d.release(d.t.Context(), c), d.suite.releaseVerb)
}

// endHolder releases c, a holder of the cell's, before the release of its base
// grant, where that one ends no holder itself.
func (d *delegated) endHolder(c grantCall) {
	d.t.Helper()
	if d.suite.writer {
		d.mustRelease(c)
	}
}

// verb is one call by its name.
type verb struct {
	name string
	call func() error
}

// taking are the verbs that take, use or promote c's attachment.
func (d *delegated) taking(c grantCall) []verb {
	ctx := d.t.Context()
	verbs := []verb{
		{d.suite.acquireVerb, func() error { return d.tryAcquire(c) }},
		{"Promote", func() error { return d.promote(ctx, c) }},
	}
	if d.authorize != nil {
		verbs = append(verbs, verb{"AuthorizeHost", func() error { return d.authorize(ctx, c) }})
	}
	return verbs
}

// every are the verbs of c's caller: taking, the release of c, a Fence up to
// its epoch, and Unfence if the backend has it.
func (d *delegated) every(c grantCall) []verb {
	ctx := d.t.Context()
	verbs := append(d.taking(c),
		verb{d.suite.releaseVerb, func() error { return d.release(ctx, c) }},
		verb{"Fence", func() error { return d.fence(ctx, fenceCall{upTo: c.epoch, cell: c.cell}) }})
	if d.unfence != nil {
		verbs = append(verbs, verb{"Unfence", func() error { return d.unfence(ctx, c.cell) }})
	}
	return verbs
}

// expectRefused fails the test unless err is the refusal reason, with its code.
func expectRefused(t *testing.T, err error, reason, what string) {
	t.Helper()
	expectReason(t, err, reason, what)
	expectCode(t, err, codes.FailedPrecondition, what)
}

func (d *delegated) allRefused(verbs []verb, reason, when string) {
	d.t.Helper()
	for _, v := range verbs {
		expectRefused(d.t, v.call(), reason, v.name+" "+when)
	}
}

// expectAnother checks that err is DELEGATED_TO_ANOTHER and names nothing of g.
func expectAnother(t *testing.T, err error, g *corev1alpha1.Delegation, what string) {
	t.Helper()
	expectRefused(t, err, eristatus.ReasonDelegatedToAnother, what)
	for _, id := range []string{g.GetAssignmentUid(), g.GetCellUid(), g.GetBaseAttachmentId()} {
		if strings.Contains(err.Error(), id) {
			t.Fatalf("%s: the refusal names %s of the active delegation: %v", what, id, err)
		}
	}
}

// expectEnd checks that err is reason and names the delegation's end.
func expectEnd(t *testing.T, err error, reason, what string) {
	t.Helper()
	expectRefused(t, err, reason, what)
	if end, ok := eristatus.DelegatedUpToEpoch(err); !ok || end != delegatedEnd {
		t.Fatalf("%s: the refusal names the end %d (%v), want %d: %v", what, end, ok, delegatedEnd, err)
	}
}

// advertises reports whether the endpoint dial reaches reports key as "true".
func advertises(t *testing.T, dial Dialer, tm timing, key string) bool {
	t.Helper()
	info, err := identityv1alpha1.NewIdentityClient(connect(t, dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo")
	return info.GetCapabilities()[key] == "true"
}

// delegationRows checks the rules of core.Delegation through s's verbs. extra
// are the service's own.
func delegationRows(t *testing.T, s delegationSuite, extra func(t *testing.T)) {
	t.Run("delegation", func(t *testing.T) {
		requireDelegation(t, advertises(t, s.dial, s.tm, capability.Delegation))
		epochRows(t, s)
		delegateRows(t, s)
		cellRows(t, s)
		addressRows(t, s)
		centralRows(t, s)
		endRows(t, s)
		takeoverRows(t, s)
		restartRows(t, s)
		extra(t)
	})
}

// requireDelegation fails a backend that does not report the capability: it is a duty.
func requireDelegation(t interface {
	Helper()
	Fatalf(format string, args ...any)
}, advertised bool) {
	t.Helper()
	if !advertised {
		t.Fatalf("the endpoint does not report %s, which every VolumeRuntime and NetworkRuntime has to", capability.Delegation)
	}
}

// delegateRows checks what Delegate answers.
func delegateRows(t *testing.T, s delegationSuite) {
	t.Run("Delegate without a field or a range is InvalidArgument", func(t *testing.T) {
		sub := s.subject(t)
		invalid := map[string]func(*corev1alpha1.Delegation){
			"no assignment_uid":           func(d *corev1alpha1.Delegation) { d.AssignmentUid = "" },
			"no cell_uid":                 func(d *corev1alpha1.Delegation) { d.CellUid = "" },
			"no base_attachment_id":       func(d *corev1alpha1.Delegation) { d.BaseAttachmentId = "" },
			"no base_epoch":               func(d *corev1alpha1.Delegation) { d.BaseEpoch = 0 },
			"up_to_epoch at base_epoch":   func(d *corev1alpha1.Delegation) { d.UpToEpoch = d.GetBaseEpoch() },
			"up_to_epoch below the base":  func(d *corev1alpha1.Delegation) { d.UpToEpoch = d.GetBaseEpoch() - 1 },
			"a range above every ordered": func(d *corev1alpha1.Delegation) { d.UpToEpoch = s.maxEpoch + 1 },
		}
		if s.maxEpoch == 0 {
			delete(invalid, "a range above every ordered")
		}
		for what, change := range invalid {
			d := newDelegation(delegatedBase, delegatedEnd)
			change(d)
			expectCode(t, sub.delegate(t.Context(), d), codes.InvalidArgument, "Delegate with "+what)
		}
		expectCode(t, sub.delegate(t.Context(), nil), codes.InvalidArgument, "Delegate without a delegation")
		// None of them left anything.
		sub.give(newDelegation(delegatedBase, delegatedEnd))
	})

	t.Run("Delegate is idempotent, and the cell's holder stays", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.give(d)
		sub.serves(at(d, 11), "of the cell")
		sub.give(d)
		sub.serves(at(d, 11), "after a repeated Delegate")
	})

	t.Run("Delegate of anything else beside an active delegation is DELEGATED_TO_ANOTHER", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.serves(at(d, 11), "of the cell")
		for what, change := range map[string]func(*corev1alpha1.Delegation){
			"another assignment":         func(o *corev1alpha1.Delegation) { o.AssignmentUid = unique("assignment") },
			"another cell":               func(o *corev1alpha1.Delegation) { o.CellUid = unique("cell") },
			"another base_attachment_id": func(o *corev1alpha1.Delegation) { o.BaseAttachmentId = unique("base") },
			"another base_epoch":         func(o *corev1alpha1.Delegation) { o.BaseEpoch++ },
			"another up_to_epoch":        func(o *corev1alpha1.Delegation) { o.UpToEpoch++ },
			"a later range":              func(o *corev1alpha1.Delegation) { o.BaseEpoch, o.UpToEpoch = 21, 30 },
			"an earlier range":           func(o *corev1alpha1.Delegation) { o.BaseEpoch, o.UpToEpoch = 1, 9 },
		} {
			other := proto.CloneOf(d)
			change(other)
			expectRefused(t, sub.tryGive(other), eristatus.ReasonDelegatedToAnother, "Delegate with "+what)
		}
		sub.serves(at(d, 11), "after the refused Delegates")
	})

	t.Run("Delegate at or below an ended range is DELEGATION_ENDED, and above it OK", func(t *testing.T) {
		for how, end := range map[string]func(*delegated, *corev1alpha1.Delegation){
			"a Fence":     func(sub *delegated, _ *corev1alpha1.Delegation) { sub.mustFence(fenceCall{upTo: delegatedEnd}) },
			"the release": func(sub *delegated, d *corev1alpha1.Delegation) { sub.mustRelease(baseRelease(d)) },
			"both, a call": func(sub *delegated, d *corev1alpha1.Delegation) {
				sub.mustFence(fenceCall{upTo: delegatedEnd, ends: ended(d)})
			},
		} {
			sub := s.subject(t)
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			end(sub, d)
			expectRefused(t, sub.tryGive(d), eristatus.ReasonDelegationEnded, "the delayed Delegate, ended by "+how)
			expectRefused(t, sub.tryGive(newDelegation(delegatedEnd, 30)), eristatus.ReasonDelegationEnded, "Delegate from the last epoch of the range ended by "+how)
			// A volume removed and added again: a new range of one assignment.
			next := newDelegation(delegatedEnd+1, 30)
			next.AssignmentUid = d.GetAssignmentUid()
			sub.give(next)
			sub.serves(at(next, delegatedEnd+2), "in the range after one ended by "+how)
		}
	})

	t.Run("Delegate at or below the watermark is FENCED", func(t *testing.T) {
		sub := s.subject(t)
		sub.mustFence(fenceCall{upTo: 10})
		expectRefused(t, sub.tryGive(newDelegation(9, 20)), eristatus.ReasonFenced, "Delegate below the watermark")
		expectRefused(t, sub.tryGive(newDelegation(10, 20)), eristatus.ReasonFenced, "Delegate at the watermark")
		sub.give(newDelegation(11, 20))
	})

	t.Run("Delegate beside the holders of an ended delegation is OK", func(t *testing.T) {
		// Nobody has to have released them: they are fenced.
		sub := s.subject(t)
		first := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.serves(at(first, 11), "of the cell")
		sub.serves(targetAt(first, 12), "of its migration target")
		sub.mustFence(fenceCall{upTo: delegatedEnd})
		next := sub.give(newDelegation(delegatedEnd+1, 30))
		sub.serves(at(next, delegatedEnd+2), "of the next cell")
	})
}

// testHost is a host of a row's own. Its address is one of those set aside for
// benchmarks (RFC 2544): fenced, it cuts off nobody, also where a backend keeps
// the fence until an operator releases it.
func testHost() *corev1alpha1.HostTarget {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return &corev1alpha1.HostTarget{Host: testIncarnation(), Addresses: []string{fmt.Sprintf("198.%d.%d.%d", 18+b[0]%2, b[1], b[2])}}
}

// testIncarnation is a host of a row's own, in a generation of its own.
func testIncarnation() *corev1alpha1.HostIncarnation {
	return &corev1alpha1.HostIncarnation{Name: unique("host"), Uid: unique("host-uid"), Generation: unique("gen")}
}

// expectServed checks that the backend serves h, or that an address fence cuts
// it off, whoever asks: the cell of the row's first delegation, or central.
func (d *delegated) expectServed(h *corev1alpha1.HostTarget, served bool, when string) {
	d.t.Helper()
	callers := []string{""}
	if len(d.given) > 0 {
		callers = append(callers, d.given[0].GetCellUid())
	}
	for _, caller := range callers {
		got, err := d.assess(d.t.Context(), caller, h)
		expectOK(d.t, err, "AssessHosts "+when)
		if len(got) != 1 {
			d.t.Fatalf("AssessHosts %s: %d answers for one host", when, len(got))
		}
		if got[0].GetReady() != served {
			d.t.Fatalf("AssessHosts %s: the host is Ready %v, want %v (%s: %s)", when, got[0].GetReady(), served, got[0].GetReadyReason(), got[0].GetMessage())
		}
	}
}

// addressRows checks which Fences cut a host off by its addresses. The backend
// tells through AssessHosts.
func addressRows(t *testing.T, s delegationSuite) {
	needsAddressFences := func(t *testing.T) {
		t.Helper()
		if s.noAddressFences {
			t.Skip("the backend does not fence by address")
		}
	}

	t.Run("a Fence that is refused, or that fences nothing, cuts off no host", func(t *testing.T) {
		needsAddressFences(t)
		sub := s.subject(t)
		none, h := newDelegation(delegatedBase, delegatedEnd), testHost()
		expectRefused(t, sub.fence(t.Context(), fenceCall{upTo: 11, cell: ref(none), addresses: h.GetAddresses()}), eristatus.ReasonNotDelegated, "a cell's Fence without a delegation")
		sub.expectServed(h, true, "after a cell's Fence without a delegation")

		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		for _, c := range []struct {
			what   string
			fence  fenceCall
			reason string
		}{
			{"a cell's Fence below its base", fenceCall{upTo: delegatedBase - 1, cell: ref(d)}, ""},
			{"a cell's Fence at its base", fenceCall{upTo: delegatedBase, cell: ref(d)}, ""},
			{"a cell's Fence up to the end", fenceCall{upTo: delegatedEnd, cell: ref(d)}, eristatus.ReasonDelegatedRangeExceeded},
			{"another cell's Fence", fenceCall{upTo: 11, cell: ref(none)}, eristatus.ReasonDelegatedToAnother},
			{"central's Fence short of the end", fenceCall{upTo: 11}, eristatus.ReasonDelegatedRangeNotCovered},
		} {
			h := testHost()
			c.fence.addresses = h.GetAddresses()
			if err := sub.fence(t.Context(), c.fence); c.reason != "" {
				expectRefused(t, err, c.reason, c.what)
			} else {
				expectOK(t, err, c.what)
			}
			sub.expectServed(h, true, "after "+c.what)
			sub.serves(held, "after "+c.what)
		}
		// Without this the others would say nothing.
		h = testHost()
		sub.mustFence(fenceCall{upTo: 11, cell: ref(d), addresses: h.GetAddresses()})
		sub.expectServed(h, false, "after a cell's Fence in its range")

		sub.mustFence(fenceCall{upTo: delegatedEnd})
		h = testHost()
		expectRefused(t, sub.fence(t.Context(), fenceCall{upTo: 12, cell: ref(d), addresses: h.GetAddresses()}), eristatus.ReasonDelegationEnded, "a cell's Fence after the end")
		sub.expectServed(h, true, "after a cell's Fence of an ended delegation")
	})

	t.Run("a cell's Unfence leaves central's address fences", func(t *testing.T) {
		needsAddressFences(t)
		sub := s.subject(t)
		before, below, own := testHost(), testHost(), testHost()
		sub.mustFence(fenceCall{upTo: 5, addresses: before.GetAddresses()})
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.mustFence(fenceCall{upTo: 6, addresses: below.GetAddresses()})
		sub.serves(at(d, 11), "of the cell")
		sub.mustFence(fenceCall{upTo: 11, cell: ref(d), addresses: own.GetAddresses()})
		expectOK(t, sub.unfence(t.Context(), ref(d)), "a cell's Unfence")
		sub.expectServed(before, false, "after a cell's Unfence, fenced before the delegation")
		sub.expectServed(below, false, "after a cell's Unfence, fenced below its base")
	})
}

// cellRows checks what a cell's call answers.
func cellRows(t *testing.T, s delegationSuite) {
	acq, rel := s.acquireVerb, s.releaseVerb

	t.Run("a cell's call without a delegation on record is NOT_DELEGATED", func(t *testing.T) {
		sub := s.subject(t)
		d := newDelegation(delegatedBase, delegatedEnd)
		sub.allRefused(sub.every(at(d, 11)), eristatus.ReasonNotDelegated, "of a cell on a new subject")
		sub.mustFence(fenceCall{upTo: 5})
		sub.allRefused(sub.every(at(d, 11)), eristatus.ReasonNotDelegated, "of a cell on a subject that central fenced")
		// The refused calls left neither a holder nor a tombstone.
		sub.give(d)
		sub.serves(at(d, 11), "of the cell, once delegated")
	})

	t.Run("nobody holds a subject without a delegation: NOT_DELEGATED, or DELEGATED_TO_ANOTHER beside one", func(t *testing.T) {
		sub := s.subject(t)
		d := newDelegation(delegatedBase, delegatedEnd)
		nobody := func(when, reason string) {
			t.Helper()
			for _, epoch := range []int64{1, 11, delegatedEnd, 100} {
				for _, mode := range []corev1alpha1.GrantMode{active, target} {
					// Under a name of its own, and under the cell's.
					for _, id := range []string{unique("att"), at(d, epoch).id} {
						sub.allRefused(sub.taking(grantCall{id: id, epoch: epoch, mode: mode}), reason, "without a delegation, "+when)
					}
				}
			}
		}
		nobody("on a new subject", eristatus.ReasonNotDelegated)
		// They left nothing.
		sub.give(d)
		held := at(d, 11)
		sub.serves(held, "of the cell")
		nobody("beside the cell's holder", eristatus.ReasonDelegatedToAnother)
		sub.serves(held, "after the refused calls")
		sub.mustFence(fenceCall{upTo: delegatedEnd})
		nobody("after the delegation ended", eristatus.ReasonNotDelegated)
	})

	t.Run("a call of another cell or assignment is DELEGATED_TO_ANOTHER, and says not whose", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		for what, change := range map[string]func(*corev1alpha1.DelegationRef){
			"another cell's":       func(r *corev1alpha1.DelegationRef) { r.CellUid = unique("cell") },
			"another assignment's": func(r *corev1alpha1.DelegationRef) { r.AssignmentUid = unique("assignment") },
			"an unnamed cell's":    func(r *corev1alpha1.DelegationRef) { r.AssignmentUid, r.CellUid = "", "" },
		} {
			// The epoch and the attachment are right, or below the range: the
			// caller is what counts.
			for _, epoch := range []int64{5, 11, 12} {
				c := at(d, epoch)
				change(c.cell)
				for _, v := range sub.every(c) {
					expectAnother(t, v.call(), d, what+" "+v.name)
				}
			}
		}
		sub.serves(held, "after the calls of others")
	})

	t.Run("an ended delegation answers its own "+rel+" with OK and every other call with DELEGATION_ENDED", func(t *testing.T) {
		for how, end := range map[string]grantCall{"a Fence": {}, "the release": {ends: &corev1alpha1.EndedDelegation{}}} {
			sub := s.subject(t)
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			held := at(d, 11)
			sub.serves(held, "of the cell")
			if end.ends == nil {
				sub.mustFence(fenceCall{upTo: delegatedEnd})
			} else {
				sub.endHolder(held)
				sub.mustRelease(baseRelease(d))
			}
			when := "of the cell, after " + how + " ended the delegation"
			for _, epoch := range []int64{11, 12} {
				c := at(d, epoch)
				sub.allRefused(sub.taking(c), eristatus.ReasonDelegationEnded, when)
				expectRefused(t, sub.fence(t.Context(), fenceCall{upTo: epoch, cell: ref(d)}), eristatus.ReasonDelegationEnded, "Fence "+when)
				for range 2 {
					expectOK(t, sub.release(t.Context(), c), rel+" "+when)
				}
			}
			if sub.unfence != nil {
				expectRefused(t, sub.unfence(t.Context(), ref(d)), eristatus.ReasonDelegationEnded, "Unfence "+when)
			}
			foreign := at(newDelegation(delegatedBase, delegatedEnd), 11)
			for what, c := range map[string]grantCall{
				"another attachment":             {id: foreign.id, epoch: 11, cell: ref(d)},
				"its attachment, another epoch":  {id: held.id, epoch: 12, cell: ref(d)},
				"an attachment above the range":  at(d, delegatedEnd+1),
				"its attachment by another cell": {id: held.id, epoch: 11, cell: foreign.cell},
			} {
				expectRefused(t, sub.release(t.Context(), c), eristatus.ReasonDelegationEnded, rel+" of "+what+" after "+how)
			}
		}
	})

	t.Run("a cell's "+rel+" and Fence at or below the base are OK and change nothing", func(t *testing.T) {
		// A restored cell, or one with a grant of an earlier range of the same
		// assignment, still names the old epochs.
		sub := s.subject(t)
		first := sub.give(newDelegation(delegatedBase, delegatedEnd))
		old := at(first, 11)
		sub.serves(old, "of the cell")
		sub.mustFence(fenceCall{upTo: delegatedEnd})
		d := newDelegation(30, 40)
		d.AssignmentUid, d.CellUid = first.GetAssignmentUid(), first.GetCellUid()
		sub.give(d)
		held := at(d, 31)
		sub.serves(held, "of the cell, in the new range")
		for _, epoch := range []int64{1, 11, 30} {
			c := at(first, epoch)
			expectOK(t, sub.release(t.Context(), c), rel+" at an epoch up to the base")
			expectOK(t, sub.fence(t.Context(), fenceCall{upTo: epoch, cell: c.cell}), "Fence at an epoch up to the base")
			// The attachment named is not checked, and not touched.
			c.id = held.id
			expectOK(t, sub.release(t.Context(), c), rel+" of the holder's name at an epoch up to the base")
			sub.serves(held, "after calls at or below the base")
		}
	})

	t.Run("a cell's other calls at or below the base are STALE_EPOCH", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		for _, epoch := range []int64{1, 9, 10} {
			sub.allRefused(sub.taking(at(d, epoch)), eristatus.ReasonStaleEpoch, "at an epoch up to the base")
		}
		sub.serves(at(d, 11), "of the cell, at the first epoch above the base")
	})

	t.Run("a cell's call above its range is DELEGATED_RANGE_EXCEEDED and names the end", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		above := at(d, delegatedEnd+1)
		for _, v := range append(sub.taking(above), verb{rel, func() error { return sub.release(t.Context(), above) }}) {
			expectEnd(t, v.call(), eristatus.ReasonDelegatedRangeExceeded, v.name+" above the range")
		}
		// Only central ends the delegation.
		for _, upTo := range []int64{delegatedEnd, delegatedEnd + 1} {
			expectEnd(t, sub.fence(t.Context(), fenceCall{upTo: upTo, cell: ref(d)}), eristatus.ReasonDelegatedRangeExceeded, "a cell's Fence up to the end or above")
		}
		sub.serves(held, "after the refused calls")
		sub.mustFence(fenceCall{upTo: delegatedEnd - 1, cell: ref(d)})
		sub.serves(at(d, delegatedEnd), "of the cell, at its last epoch")
	})

	t.Run("a cell names no attachment but its own of the epoch", func(t *testing.T) {
		sub := s.subject(t)
		_, older := sub.before()
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		for what, id := range map[string]string{
			"another base grant's":     at(newDelegation(delegatedBase, delegatedEnd), 12).id,
			"its own of another epoch": held.id,
			"its base grant":           d.GetBaseAttachmentId(),
			"an earlier cell's":        older.id,
			"one with a longer name":   at(d, 12).id + "0",
		} {
			c := grantCall{id: id, epoch: 12, mode: active, cell: ref(d)}
			for _, v := range append(sub.taking(c), verb{rel, func() error { return sub.release(t.Context(), c) }}) {
				expectCode(t, v.call(), codes.InvalidArgument, v.name+" of "+what)
			}
		}
		sub.serves(held, "after the refused calls")
	})

	migrationRows(t, s)

	t.Run("a cell's "+acq+" beside a holder at a lower epoch is IN_USE until that is fenced or released", func(t *testing.T) {
		for how, end := range map[string]func(sub *delegated, held grantCall) (next int64){
			"a Fence": func(sub *delegated, held grantCall) int64 {
				sub.mustFence(fenceCall{upTo: 12, cell: held.cell})
				return 13
			},
			"a " + rel: func(sub *delegated, held grantCall) int64 {
				sub.mustRelease(held)
				return 12
			},
		} {
			sub := s.subject(t)
			d := sub.give(newDelegation(delegatedBase, delegatedEnd))
			held := at(d, 11)
			sub.serves(held, "of the cell")
			for range 2 {
				expectRefused(t, sub.tryAcquire(at(d, 12)), eristatus.ReasonInUse, acq+" beside the holder before "+how)
			}
			expectRefused(t, sub.tryAcquire(at(d, delegatedEnd)), eristatus.ReasonInUse, acq+" at the last epoch beside the holder")
			if sub.authorize != nil {
				expectRefused(t, sub.authorize(t.Context(), at(d, 12)), eristatus.ReasonInUse, "AuthorizeHost beside the holder")
			}
			// Nothing changed: the active epoch neither.
			sub.serves(held, "after the refused "+acq)
			next := end(sub, held)
			sub.serves(at(d, next), "after "+how+" of the lower epoch")
		}
	})

	t.Run("a cell's Fence up to a lower epoch leaves the later holder", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 13)
		sub.serves(held, "of the cell")
		sub.mustFence(fenceCall{upTo: 12, cell: ref(d)})
		sub.serves(held, "after a Fence below it")
		expectRefused(t, sub.tryAcquire(at(d, 12)), eristatus.ReasonFenced, acq+" at the fenced epoch")
	})

	t.Run("in its range a cell's calls follow the rules of every call", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 12)
		sub.serves(held, "of the cell")
		sub.serves(held, "of the cell, repeated")
		expectRefused(t, sub.tryAcquire(at(d, 11)), eristatus.ReasonStaleEpoch, acq+" below the active epoch")
		sub.mustRelease(held)
		expectRefused(t, sub.tryAcquire(at(d, 11)), eristatus.ReasonStaleEpoch, acq+" below the epoch of a released holder")
		sub.mustFence(fenceCall{upTo: 13, cell: ref(d)})
		expectRefused(t, sub.tryAcquire(at(d, 13)), eristatus.ReasonFenced, acq+" at the watermark")
		if sub.unfence != nil {
			expectOK(t, sub.unfence(t.Context(), ref(d)), "a cell's Unfence")
			expectRefused(t, sub.tryAcquire(at(d, 13)), eristatus.ReasonFenced, acq+" at the watermark after a cell's Unfence")
		}
		sub.serves(at(d, 14), "above the watermark")
	})

	t.Run("a cell's "+rel+" is for good, also before its "+acq, func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		// The first call of the delegation: the backend has no holder yet.
		unseen := at(d, 11)
		sub.mustRelease(unseen)
		expectReason(t, sub.tryAcquire(unseen), eristatus.ReasonConflict, "the "+acq+" its "+rel+" overtook")
		held := at(d, 12)
		sub.serves(held, "of the cell")
		for range 2 {
			sub.mustRelease(held)
		}
		expectReason(t, sub.tryAcquire(held), eristatus.ReasonConflict, acq+" of the released attachment")
		sub.serves(at(d, 13), "of the next attachment")
	})

	t.Run("a call with both delegation and ends_delegation is InvalidArgument", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		both := baseRelease(d)
		both.cell = ref(d)
		expectCode(t, sub.release(t.Context(), both), codes.InvalidArgument, rel+" with both")
		expectCode(t, sub.fence(t.Context(), fenceCall{upTo: delegatedEnd, cell: ref(d), ends: ended(d)}), codes.InvalidArgument, "Fence with both")
		sub.serves(held, "after the refused calls")
	})
}

// targetAt is the call of d's cell on its attachment at epoch as a migration target.
func targetAt(d *corev1alpha1.Delegation, epoch int64) grantCall {
	c := at(d, epoch)
	c.mode = target
	return c
}

// migrationRows checks a live migration by a cell, inside its range.
func migrationRows(t *testing.T, s delegationSuite) {
	acq, rel := s.acquireVerb, s.releaseVerb
	// migrating is a subject that the cell holds at 11, with a target at 12.
	migrating := func(t *testing.T) (sub *delegated, d *corev1alpha1.Delegation, source, dst grantCall) {
		t.Helper()
		sub = s.subject(t)
		d = sub.give(newDelegation(delegatedBase, delegatedEnd))
		source, dst = at(d, 11), targetAt(d, 12)
		sub.serves(source, "of the cell")
		sub.serves(dst, "of the cell's migration target")
		sub.restart()
		return sub, d, source, dst
	}

	t.Run("a cell's MIGRATION_TARGET comes beside its active holder, and its Promote ends the migration", func(t *testing.T) {
		sub, d, source, dst := migrating(t)
		sub.serves(source, "beside its migration target")
		sub.serves(dst, "of the target, repeated")
		if s.writer {
			expectRefused(t, sub.promote(t.Context(), dst), eristatus.ReasonReleaseRequired, "Promote before the source is released")
			sub.serves(source, "after the refused Promote")
			sub.mustRelease(source)
		}
		for range 2 {
			expectOK(t, sub.promote(t.Context(), dst), "Promote")
			expectOK(t, sub.tryAcquire(dst), "the promoted target's "+acq+" as MIGRATION_TARGET")
			sub.serves(at(d, 12), "of the promoted target, as ACTIVE")
			expectRefused(t, sub.tryAcquire(source), eristatus.ReasonStaleEpoch, "the source's "+acq+" after the Promote")
		}
		if !s.writer {
			// The source still holds what is left of it: nobody comes beside both.
			expectRefused(t, sub.tryAcquire(targetAt(d, 13)), eristatus.ReasonInUse, "the next target's "+acq+" before the source is released")
			sub.mustRelease(source)
		}
		sub.serves(targetAt(d, 13), "of the next migration's target")
		sub.serves(at(d, 12), "beside the next target")
	})

	t.Run("a cell's MIGRATION_TARGET whose source is fenced is promoted", func(t *testing.T) {
		sub, d, source, dst := migrating(t)
		sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
		expectRefused(t, sub.tryAcquire(source), eristatus.ReasonFenced, "the fenced source's "+acq)
		expectOK(t, sub.promote(t.Context(), dst), "Promote")
		sub.serves(at(d, 12), "of the promoted target")
	})

	t.Run("a cell's "+acq+" as ACTIVE beside a migration target is IN_USE until both are gone", func(t *testing.T) {
		sub, d, source, dst := migrating(t)
		expectRefused(t, sub.tryAcquire(at(d, 13)), eristatus.ReasonInUse, acq+" beside the source and the target")
		sub.mustRelease(source)
		expectRefused(t, sub.tryAcquire(at(d, 13)), eristatus.ReasonInUse, acq+" beside the target")
		sub.mustRelease(dst)
		sub.serves(at(d, 13), "after the target's "+rel)
	})

	t.Run("a cell's target that was released is gone for good, and the source goes on", func(t *testing.T) {
		sub, d, source, dst := migrating(t)
		sub.mustRelease(dst)
		expectReason(t, sub.tryAcquire(dst), eristatus.ReasonConflict, acq+" of the released target")
		expectRefused(t, sub.promote(t.Context(), dst), eristatus.ReasonModeConflict, "Promote of the released target")
		sub.serves(source, "after the migration that failed")
		sub.serves(targetAt(d, 13), "of the target of the next attempt")
	})

	t.Run("a cell's MIGRATION_TARGET without an active holder is MODE_CONFLICT", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		expectRefused(t, sub.tryAcquire(targetAt(d, 11)), eristatus.ReasonModeConflict, acq+" of a target on a new subject")
		held := at(d, 11)
		sub.serves(held, "of the cell")
		sub.mustRelease(held)
		expectRefused(t, sub.tryAcquire(targetAt(d, 12)), eristatus.ReasonModeConflict, acq+" of a target beside a released holder")
		sub.serves(at(d, 12), "after the refused calls")
	})

	t.Run("a migration target's calls are judged by the delegation first", func(t *testing.T) {
		sub, d, source, dst := migrating(t)
		other := newDelegation(delegatedBase, delegatedEnd)
		foreign := dst
		foreign.cell = ref(other)
		for _, v := range sub.taking(foreign) {
			expectAnother(t, v.call(), d, "another cell's "+v.name+" of the target")
		}
		sub.allRefused(sub.taking(targetAt(d, delegatedBase)), eristatus.ReasonStaleEpoch, "of a target at the base")
		for _, v := range sub.taking(targetAt(d, delegatedEnd+1)) {
			expectEnd(t, v.call(), eristatus.ReasonDelegatedRangeExceeded, v.name+" of a target above the range")
		}
		sub.serves(source, "after the refused calls")
		sub.mustFence(fenceCall{upTo: delegatedEnd})
		sub.allRefused(sub.taking(dst), eristatus.ReasonDelegationEnded, "of the target, after central ended the delegation")
		expectOK(t, sub.release(t.Context(), dst), rel+" of the target after the end")
	})
}

// centralRows checks central's calls that leave an active delegation active.
func centralRows(t *testing.T, s delegationSuite) {
	acq, rel := s.acquireVerb, s.releaseVerb
	// held is a subject with an older, fenced attachment of an earlier cell and a
	// delegation whose cell holds it at 11.
	held := func(t *testing.T) (sub *delegated, older grantCall, d *corev1alpha1.Delegation, holder grantCall) {
		t.Helper()
		sub = s.subject(t)
		_, older = sub.before()
		d = sub.give(newDelegation(delegatedBase, delegatedEnd))
		holder = at(d, 11)
		sub.serves(holder, "of the cell")
		return sub, older, d, holder
	}

	t.Run("central's "+acq+" and Promote of a delegated subject are DELEGATED_TO_ANOTHER at any epoch", func(t *testing.T) {
		sub, older, d, holder := held(t)
		calls := []grantCall{older, {id: holder.id, epoch: holder.epoch, mode: active}}
		for _, epoch := range []int64{1, delegatedBase, 11, 12, delegatedEnd, delegatedEnd + 1, 100} {
			calls = append(calls, grantCall{id: unique("att"), epoch: epoch, mode: active})
		}
		calls = append(calls, grantCall{id: unique("att"), epoch: 100, mode: target})
		for _, c := range calls {
			for _, v := range sub.taking(c) {
				expectAnother(t, v.call(), d, "central's "+v.name)
			}
		}
		sub.serves(holder, "after central's refused calls")
	})

	t.Run("central's "+rel+" frees an older attachment, and none of the delegation", func(t *testing.T) {
		sub, older, d, holder := held(t)
		for range 2 {
			sub.mustRelease(older)
		}
		for _, id := range []string{d.GetBaseAttachmentId(), holder.id, at(d, 12).id} {
			expectAnother(t, sub.release(t.Context(), grantCall{id: id, epoch: 11}), d, "central's "+rel+" of an attachment of the delegation")
		}
		sub.serves(holder, "after central's "+rel)
	})

	t.Run("central's Fence below the base is OK and leaves the delegation", func(t *testing.T) {
		sub, _, d, holder := held(t)
		sub.mustFence(fenceCall{upTo: 6})
		sub.serves(holder, "after central's Fence below the base")
		sub.mustFence(fenceCall{upTo: delegatedBase - 1, ends: &corev1alpha1.EndedDelegation{AssignmentUid: unique("assignment"), UpToEpoch: delegatedBase - 1}})
		sub.serves(holder, "after central's Fence of an earlier delegation")
		sub.give(d)
	})

	t.Run("central's Fence short of the end is DELEGATED_RANGE_NOT_COVERED and fences nothing", func(t *testing.T) {
		sub, _, d, holder := held(t)
		for _, upTo := range []int64{delegatedBase, 11, delegatedEnd - 1} {
			for _, ends := range []*corev1alpha1.EndedDelegation{nil, {AssignmentUid: d.GetAssignmentUid(), UpToEpoch: upTo}} {
				expectEnd(t, sub.fence(t.Context(), fenceCall{upTo: upTo, ends: ends}), eristatus.ReasonDelegatedRangeNotCovered, "central's Fence short of the end")
				sub.serves(holder, "after central's refused Fence")
			}
		}
	})

	t.Run("central's Unfence lowers no watermark of a delegated subject", func(t *testing.T) {
		sub, _, d, _ := held(t)
		if sub.unfence == nil {
			t.Skip("the backend has no Unfence")
		}
		sub.mustFence(fenceCall{upTo: 11, cell: ref(d)})
		expectOK(t, sub.unfence(t.Context(), nil), "central's Unfence")
		expectRefused(t, sub.tryAcquire(at(d, 11)), eristatus.ReasonFenced, acq+" at the epoch the cell fenced")
		sub.serves(at(d, 12), "above it")
	})

	t.Run("a Fence that ends more than it fences is InvalidArgument", func(t *testing.T) {
		sub, _, d, holder := held(t)
		expectCode(t, sub.fence(t.Context(), fenceCall{upTo: delegatedEnd, ends: &corev1alpha1.EndedDelegation{AssignmentUid: d.GetAssignmentUid(), UpToEpoch: delegatedEnd + 1}}),
			codes.InvalidArgument, "Fence below its ends_delegation")
		sub.serves(holder, "after the refused Fence")
	})
}

// endRows checks central's calls that end a delegation, or name one that is
// over.
func endRows(t *testing.T, s delegationSuite) {
	rel := s.releaseVerb

	t.Run("central's Fence at the end or above ends the delegation", func(t *testing.T) {
		for _, upTo := range []int64{delegatedEnd, delegatedEnd + 3} {
			for _, named := range []bool{false, true} {
				sub := s.subject(t)
				d := sub.give(newDelegation(delegatedBase, delegatedEnd))
				sub.serves(at(d, 11), "of the cell")
				f := fenceCall{upTo: upTo}
				if named {
					f.ends = ended(d)
				}
				for range 2 {
					sub.mustFence(f)
				}
				sub.allRefused(sub.taking(at(d, 11)), eristatus.ReasonDelegationEnded, "of the revoked cell")
				sub.allRefused(sub.taking(at(d, 12)), eristatus.ReasonDelegationEnded, "of the revoked cell")
				expectRefused(t, sub.tryGive(d), eristatus.ReasonDelegationEnded, "the delayed Delegate")
				// The watermark is the Fence's, also where that is above the end.
				reason := eristatus.ReasonDelegationEnded
				if upTo > delegatedEnd {
					reason = eristatus.ReasonFenced
				}
				expectRefused(t, sub.tryGive(newDelegation(upTo, upTo+5)), reason, "Delegate from the watermark")
				next := sub.give(newDelegation(upTo+1, upTo+5))
				sub.serves(at(next, upTo+2), "of the next cell, above the watermark")
			}
		}
	})

	t.Run("a Fence with ends_delegation records it also where none was known", func(t *testing.T) {
		sub := s.subject(t)
		d := newDelegation(delegatedBase, delegatedEnd)
		sub.mustFence(fenceCall{upTo: delegatedEnd, ends: ended(d)})
		expectRefused(t, sub.tryGive(d), eristatus.ReasonDelegationEnded, "the Delegate its Fence overtook")
		sub.allRefused(sub.taking(at(d, 11)), eristatus.ReasonDelegationEnded, "of the cell that never got it")
	})

	t.Run(rel+" with ends_delegation records it also where none was known", func(t *testing.T) {
		sub := s.subject(t)
		d := newDelegation(delegatedBase, delegatedEnd)
		for range 2 {
			sub.mustRelease(baseRelease(d))
		}
		expectRefused(t, sub.tryGive(d), eristatus.ReasonDelegationEnded, "the Delegate its "+rel+" overtook")
		expectRefused(t, sub.tryGive(newDelegation(delegatedEnd, 30)), eristatus.ReasonDelegationEnded, "Delegate from the end")
		next := sub.give(newDelegation(delegatedEnd+1, 30))
		sub.serves(at(next, delegatedEnd+2), "of the next cell")
	})

	t.Run(rel+" with ends_delegation ends the delegation and releases its attachments", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		if s.writer {
			expectRefused(t, sub.release(t.Context(), baseRelease(d)), eristatus.ReasonReleaseRequired, rel+" with ends_delegation beside the cell's holder")
			sub.serves(held, "after the refused "+rel)
		}
		sub.endHolder(held)
		for range 2 {
			sub.mustRelease(baseRelease(d))
		}
		sub.allRefused(sub.taking(held), eristatus.ReasonDelegationEnded, "of the cell")
		expectRefused(t, sub.tryGive(newDelegation(delegatedEnd, 30)), eristatus.ReasonDelegationEnded, "Delegate from the end")
		// Nothing holds the subject any more.
		next := sub.give(newDelegation(delegatedEnd+1, 30))
		sub.serves(at(next, delegatedEnd+2), "of the next cell")
	})

	t.Run(rel+" with ends_delegation of a range below the active one is OK and changes nothing", func(t *testing.T) {
		for _, same := range []bool{true, false} {
			sub := s.subject(t)
			first := sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.mustRelease(baseRelease(first))
			next := newDelegation(delegatedEnd+1, 30)
			if same {
				next.AssignmentUid, next.CellUid = first.GetAssignmentUid(), first.GetCellUid()
			}
			sub.give(next)
			held := at(next, delegatedEnd+2)
			sub.serves(held, "of the later delegation")
			sub.mustRelease(baseRelease(first))
			sub.serves(held, "after the delayed "+rel+" of the earlier delegation")
			sub.give(next)
		}
	})

	t.Run(rel+" with ends_delegation of another that reaches the active one is DELEGATED_TO_ANOTHER", func(t *testing.T) {
		// Central, restored from a backup, releases one the backend never saw.
		// An OK would let its delayed Delegate through later.
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		for _, other := range []*corev1alpha1.Delegation{newDelegation(5, delegatedBase), newDelegation(delegatedBase, delegatedEnd)} {
			expectAnother(t, sub.release(t.Context(), baseRelease(other)), d, rel+" with ends_delegation of another")
		}
		sub.serves(held, "after the refused "+rel)
		other := newDelegation(30, 40)
		sub.mustFence(fenceCall{upTo: 40, ends: ended(other)})
		expectRefused(t, sub.tryGive(other), eristatus.ReasonDelegationEnded, "the delayed Delegate after the Fence")
	})

	t.Run(rel+" with ends_delegation of another above the active one notes that one as ended", func(t *testing.T) {
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		held := at(d, 11)
		sub.serves(held, "of the cell")
		other := newDelegation(30, 40)
		sub.mustRelease(baseRelease(other))
		sub.serves(held, "after the "+rel+" of another")
		expectAnother(t, sub.tryGive(other), d, "the delayed Delegate beside the active one")
		sub.endHolder(held)
		sub.mustRelease(baseRelease(d))
		expectRefused(t, sub.tryGive(other), eristatus.ReasonDelegationEnded, "the delayed Delegate after the active one ended")
	})

	t.Run("only a later ended delegation replaces an ended one on record", func(t *testing.T) {
		// DELEGATION_ENDED, not FENCED, is the answer up to the end on record.
		later := newDelegation(delegatedEnd+1, 30)
		between := func() *corev1alpha1.Delegation { return newDelegation(delegatedEnd+5, 40) }
		for what, end := range map[string]func(sub *delegated, d *corev1alpha1.Delegation){
			"Fence": func(sub *delegated, d *corev1alpha1.Delegation) {
				sub.mustFence(fenceCall{upTo: d.GetUpToEpoch(), ends: ended(d)})
			},
			rel: func(sub *delegated, d *corev1alpha1.Delegation) { sub.mustRelease(baseRelease(d)) },
		} {
			sub := s.subject(t)
			first := sub.give(newDelegation(delegatedBase, delegatedEnd))
			sub.mustFence(fenceCall{upTo: delegatedEnd})
			end(sub, later)
			expectRefused(t, sub.tryGive(between()), eristatus.ReasonDelegationEnded, "Delegate in the later range, ended by "+what)
			end(sub, first)
			expectRefused(t, sub.tryGive(between()), eristatus.ReasonDelegationEnded, "Delegate in the later range, after a repeated "+what+" of the earlier one")
			sub.give(newDelegation(31, 40))
		}
	})
}

// requireRestart fails a row on what outlives the backend's process if the
// fixture cannot restart it. A skipped one would let a backend pass that keeps
// its delegations in memory.
func requireRestart(t interface {
	Helper()
	Fatalf(format string, args ...any)
}, restart func(*testing.T)) {
	t.Helper()
	if restart == nil {
		t.Fatalf("the fixture's Restart is required: every backend keeps its delegations over a restart")
	}
}

// restartRows checks that the answers come from what the backend stored.
func restartRows(t *testing.T, s delegationSuite) {
	acq, rel := s.acquireVerb, s.releaseVerb
	t.Run("a restarted backend answers from its record", func(t *testing.T) {
		requireRestart(t, s.restart)
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.restart()
		sub.give(d)
		expectRefused(t, sub.tryGive(newDelegation(30, 40)), eristatus.ReasonDelegatedToAnother, "another Delegate after a restart")
		unseen, held := at(d, 11), at(d, 12)
		sub.mustRelease(unseen)
		sub.serves(held, "of the cell, after a restart")

		sub.restart()
		expectReason(t, sub.tryAcquire(unseen), eristatus.ReasonStaleEpoch, acq+" of an attachment released before the restart")
		expectRefused(t, sub.tryAcquire(at(d, 13)), eristatus.ReasonInUse, acq+" beside the holder from before the restart")
		released := at(d, 13)
		sub.mustRelease(released)
		sub.mustRelease(held)
		sub.restart()
		expectReason(t, sub.tryAcquire(released), eristatus.ReasonConflict, "the "+acq+" its "+rel+" overtook before the restart")
		sub.serves(at(d, 14), "of the cell")

		sub.mustFence(fenceCall{upTo: delegatedEnd, ends: ended(d)})
		sub.restart()
		sub.allRefused(sub.taking(at(d, 14)), eristatus.ReasonDelegationEnded, "delayed past the revocation and a restart")
		sub.allRefused(sub.taking(at(d, 15)), eristatus.ReasonDelegationEnded, "delayed past the revocation and a restart")
		expectOK(t, sub.release(t.Context(), at(d, 14)), "the cell's "+rel+" after the revocation and a restart")
		expectRefused(t, sub.tryGive(d), eristatus.ReasonDelegationEnded, "the Delegate delayed past the revocation and a restart")
	})
}
