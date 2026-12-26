// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// preparedBase and preparedEnd are the range prepared beside the one from
// delegatedBase to delegatedEnd: the epochs of the second cell are 22 to 30.
const preparedBase, preparedEnd = 21, 30

func beside(d *corev1alpha1.Delegation, base, upTo int64) *corev1alpha1.Delegation {
	next := newDelegation(base, upTo)
	next.HandoverFromAssignmentUid = d.GetAssignmentUid()
	return next
}

// receiving is the call of d's cell for a target at epoch.
func receiving(d *corev1alpha1.Delegation, epoch int64) grantCall {
	c := at(d, epoch)
	c.mode = target
	return c
}

// handedOver is a subject that the cell of a holds at 11, with b prepared.
func handedOver(t *testing.T, s delegationSuite) (sub *delegated, a, b *corev1alpha1.Delegation) {
	t.Helper()
	sub = s.subject(t)
	a = sub.give(newDelegation(delegatedBase, delegatedEnd))
	sub.serves(at(a, 11), "of the first cell")
	return sub, a, sub.give(beside(a, preparedBase, preparedEnd))
}

// over checks that nothing under d, which ended, is served any more, at its first epoch,
// one in the middle and its last.
func (d *delegated) over(g *corev1alpha1.Delegation, when string) {
	d.t.Helper()
	for _, epoch := range []int64{g.GetBaseEpoch() + 1, (g.GetBaseEpoch() + g.GetUpToEpoch()) / 2, g.GetUpToEpoch()} {
		for _, c := range []grantCall{at(g, epoch), receiving(g, epoch)} {
			d.allRefused(d.taking(c), eristatus.ReasonDelegationEnded, when)
		}
		d.mustRelease(at(g, epoch))
	}
	expectRefused(d.t, d.delegate(d.t.Context(), g), eristatus.ReasonDelegationEnded, "the delayed Delegate "+when)
}

// takeoverRows checks a prepared delegation (core.Delegation): the Machine moves live
// from one cell to another, and one write on the record says who has it.
func takeoverRows(t *testing.T, s delegationSuite) {
	t.Run("a delegation is prepared beside the active one it takes over from, and changes nothing for that", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(at(a, 11), "beside a prepared delegation")
		sub.give(b)
		for what, change := range map[string]func(*corev1alpha1.Delegation){
			"a later range":                   func(o *corev1alpha1.Delegation) { o.BaseEpoch, o.UpToEpoch = 31, 40 },
			"another cell":                    func(o *corev1alpha1.Delegation) { o.CellUid = unique("cell") },
			"another delegation to take from": func(o *corev1alpha1.Delegation) { o.HandoverFromAssignmentUid = unique("assignment") },
			"none to take from":               func(o *corev1alpha1.Delegation) { o.HandoverFromAssignmentUid = "" },
		} {
			other := proto.CloneOf(b)
			change(other)
			expectRefused(t, sub.tryGive(other), eristatus.ReasonDelegatedToAnother, "Delegate beside a prepared delegation, with "+what)
		}
		sub.mustRelease(at(a, 11))
		sub.serves(at(a, 12), "of the first cell, which goes on beside a prepared delegation")

		sub = s.subject(t)
		a = sub.give(newDelegation(delegatedBase, delegatedEnd))
		expectRefused(t, sub.tryGive(beside(a, delegatedEnd, preparedEnd)), eristatus.ReasonDelegationEnded, "Delegate beside the active one, from its last epoch")
		sub.mustFence(fenceCall{upTo: delegatedEnd})
		expectRefused(t, sub.tryGive(beside(a, preparedBase, preparedEnd)), eristatus.ReasonDelegationEnded, "Delegate to take over from one that ended")
	})

	t.Run("a prepared delegation gives no right while the other cell holds the subject", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		expectRefused(t, sub.tryAcquire(at(b, 23)), eristatus.ReasonInUse, s.acquireVerb+" in ACTIVE under a prepared delegation")
		expectRefused(t, sub.promote(t.Context(), receiving(b, 22)), eristatus.ReasonReleaseRequired, "Promote under a prepared delegation")
		for _, v := range sub.every(at(b, 22)) {
			if v.name == "Fence" || v.name == "Unfence" {
				expectAnother(t, v.call(), a, v.name+" under a prepared delegation")
			}
		}
		sub.allRefused(sub.taking(grantCall{id: unique("att"), epoch: 31, mode: active}), eristatus.ReasonDelegatedToAnother, "of central")
		sub.serves(at(a, 11), "beside the target of another cell")
		// The first cell goes on, at an epoch below the target's.
		sub.mustRelease(at(a, 11))
		sub.serves(at(a, 12), "of the first cell, beside the target of another")
	})

	t.Run("Promote hands the subject over in one write", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		sub.mustRelease(at(a, 11))
		for range 2 { // the first answer may be lost
			expectOK(t, sub.promote(t.Context(), receiving(b, 22)), "Promote")
		}
		sub.restart()
		sub.serves(at(b, 22), "after it took over")
		for _, v := range sub.every(at(a, 12)) {
			expectAnother(t, v.call(), b, v.name+" of the cell that had it before")
		}
		sub.give(b)
		// Central's late calls for the first one, and its decision, end nothing.
		sub.mustRelease(baseRelease(a))
		err := sub.fence(t.Context(), fenceCall{upTo: preparedBase})
		expectRefused(t, err, eristatus.ReasonDelegatedRangeNotCovered, "central's Fence at the base epoch of the delegation that took over")
		if end, ok := eristatus.DelegatedUpToEpoch(err); !ok || end != preparedEnd {
			t.Fatalf("the refusal names the end %d (%v), want %d: %v", end, ok, preparedEnd, err)
		}
		sub.serves(at(b, 22), "after central's late calls")
		sub.mustRelease(at(b, 22))
		sub.serves(at(b, 23), "at its next epoch")
	})

	t.Run("an active holder takes over where the guest did not arrive", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		sub.mustRelease(at(a, 11))
		sub.mustRelease(at(b, 22))
		sub.serves(at(b, 23), "of the second cell, which has the Machine")
		expectAnother(t, sub.tryAcquire(at(a, 12)), b, s.acquireVerb+" of the cell that had it before")
	})

	t.Run("the release of a prepared delegation ends that one alone", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		for range 2 {
			sub.mustRelease(baseRelease(b))
		}
		sub.restart()
		sub.serves(at(a, 11), "after the release of a prepared delegation")
		sub.over(b, "after the release of a prepared delegation")

		next := sub.give(beside(a, 31, 40))
		sub.overBeside(t, b, next)
		sub.serves(receiving(next, 32), "of the second attempt, as a target")
		sub.mustRelease(at(a, 11))
		expectOK(t, sub.promote(t.Context(), receiving(next, 32)), "Promote of the second attempt")
		sub.serves(at(next, 32), "of the second attempt")
	})

	t.Run("the release of a prepared delegation keeps out the Delegate that it overtook", func(t *testing.T) {
		sub := s.subject(t)
		a := sub.give(newDelegation(delegatedBase, delegatedEnd))
		sub.serves(at(a, 11), "of the first cell")
		b := beside(a, preparedBase, preparedEnd)
		sub.mustRelease(baseRelease(b))
		expectRefused(t, sub.tryGive(b), eristatus.ReasonDelegationEnded, "the delayed Delegate")
		sub.serves(at(a, 11), "after it")
		sub.give(beside(a, 31, 40))
	})

	t.Run("central's Fence at the base epoch of a prepared delegation ends both", func(t *testing.T) {
		sub, a, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		sub.mustFence(fenceCall{upTo: preparedBase})
		sub.restart()
		sub.over(b, "after central's Fence at its base epoch")
		sub.allRefused(sub.taking(at(a, 11)), eristatus.ReasonDelegationEnded, "of the first cell after central's Fence")

		// The Machine's next delegation is above both ranges.
		c := sub.give(newDelegation(31, 40))
		sub.serves(at(c, 32), "of the next cell, above both ranges")
		for _, v := range sub.taking(at(b, 22)) {
			if err := v.call(); err == nil {
				t.Fatalf("%s under the ended one is OK beside the next", v.name)
			}
		}
		sub.mustRelease(at(b, 22))
		sub.serves(at(c, 32), "after the late calls under the ended one")
	})

	t.Run("a target that central's Fence cut off stands in the way of no later move", func(t *testing.T) {
		// Its cell is lost, and never releases it. Its epoch lies above the Fence.
		sub, _, b := handedOver(t, s)
		sub.serves(receiving(b, 22), "of the second cell, as a target")
		sub.mustFence(fenceCall{upTo: preparedBase})
		sub.restart()
		c := sub.give(newDelegation(31, 40))
		sub.serves(at(c, 32), "of the cell that has the Machine next")
		next := sub.give(beside(c, 41, 50))
		sub.serves(receiving(next, 42), "of the next move, as a target")
		sub.mustRelease(at(c, 32))
		expectOK(t, sub.promote(t.Context(), receiving(next, 42)), "Promote of the next move")
		sub.serves(at(next, 42), "of the next move")
		sub.mustRelease(baseRelease(b))
		sub.serves(at(next, 42), "after the late release of the one that central fenced")
	})

	t.Run("an assignment whose prepared delegation ended can have a new one, active at once", func(t *testing.T) {
		// A volume or an interface was removed while its Machine moved live, and added again.
		sub, a, b := handedOver(t, s)
		sub.mustRelease(baseRelease(b))
		sub.mustRelease(at(a, 11))
		sub.mustRelease(baseRelease(a))
		again := newDelegation(31, 40)
		again.AssignmentUid, again.CellUid = b.GetAssignmentUid(), b.GetCellUid()
		sub.give(again)
		sub.restart()
		sub.mustRelease(at(again, 33)) // it overtook the Publish or Commit
		sub.serves(at(again, 32), "under the new delegation of the same assignment")
		sub.mustRelease(at(b, 22))
		sub.mustRelease(baseRelease(b))
		sub.serves(at(again, 32), "after the late releases of the ended one")
		sub.mustRelease(at(again, 32))
		sub.give(beside(again, 41, 50))
		expectReason(t, sub.tryAcquire(at(again, 33)), eristatus.ReasonConflict, "the "+s.acquireVerb+" that its release overtook, beside the next prepared delegation")
	})
}

// overBeside is over beside next, prepared for a second attempt: the late Delegate meets
// that one.
func (d *delegated) overBeside(t *testing.T, g, next *corev1alpha1.Delegation) {
	t.Helper()
	for _, v := range d.taking(receiving(g, 22)) {
		expectAnother(t, v.call(), next, v.name+" of the attempt before")
	}
	expectAnother(t, d.delegate(t.Context(), g), next, "the delayed Delegate of the attempt before")
	d.mustRelease(baseRelease(g))
	d.give(next)
}
