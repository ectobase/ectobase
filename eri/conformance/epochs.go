// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// epochRows checks the epoch rules of ERI spec §3, as revised by §7.4 and §7.5,
// of the backends that cells hold subjects of: grantRows and fenceRows as a cell's
// calls. A cell has one attachment per epoch, and no epoch supersedes a holder.
// What is a rule of core.Delegation as well is in cellRows and migrationRows.
func epochRows(t *testing.T, s delegationSuite) {
	acq, rel := s.acquireVerb, s.releaseVerb
	// held is a subject whose cell holds it at 11.
	held := func(t *testing.T) (*delegated, func(epoch int64) grantCall, func(epoch int64) grantCall) {
		t.Helper()
		sub := s.subject(t)
		d := sub.give(newDelegation(delegatedBase, delegatedEnd))
		as := func(epoch int64) grantCall { return at(d, epoch) }
		to := func(epoch int64) grantCall { return targetAt(d, epoch) }
		sub.serves(as(11), "of the cell")
		return sub, as, to
	}
	fence := func(sub *delegated, upTo int64) {
		t.Helper()
		sub.mustFence(fenceCall{upTo: upTo, cell: ref(sub.given[0])})
	}
	// moved is held after a live migration to 12, its source released.
	moved := func(t *testing.T) (*delegated, func(epoch int64) grantCall, func(epoch int64) grantCall) {
		t.Helper()
		sub, as, to := held(t)
		sub.serves(to(12), "of the target")
		sub.mustRelease(as(11))
		expectOK(t, sub.promote(t.Context(), to(12)), "Promote")
		return sub, as, to
	}

	t.Run("a holder that another came after is STALE_EPOCH, and its "+rel+" always succeeds", func(t *testing.T) {
		sub, as, to := held(t)
		sub.mustRelease(as(11))
		sub.serves(as(12), "of the next holder")
		expectRefused(t, sub.tryAcquire(as(11)), eristatus.ReasonStaleEpoch, "re-"+acq+" of the holder before")
		expectRefused(t, sub.tryAcquire(to(11)), eristatus.ReasonStaleEpoch, acq+" of a MIGRATION_TARGET below the active epoch")
		for range 2 {
			sub.mustRelease(as(11))
		}
		expectRefused(t, sub.tryAcquire(as(11)), eristatus.ReasonStaleEpoch, "re-"+acq+" after another "+rel)
		sub.serves(as(12), "after the calls of the holder before")
	})

	t.Run("a holder's mode changes by its Promote alone", func(t *testing.T) {
		// An ACTIVE acquire accepted at a target's epoch proves its Promote, which
		// core promotes the guest on (ERI spec §3 rule 4).
		sub, as, to := held(t)
		expectReason(t, sub.tryAcquire(to(11)), eristatus.ReasonConflict, "re-"+acq+" of the ACTIVE holder as MIGRATION_TARGET")
		sub.serves(to(12), "of the target")
		expectReason(t, sub.tryAcquire(as(12)), eristatus.ReasonConflict, "re-"+acq+" of the unpromoted target as ACTIVE")
		sub.serves(as(11), "after the refused calls")
		sub.serves(to(12), "of the target, after the refused calls")
	})

	t.Run("a second MIGRATION_TARGET is IN_USE, and the first stays", func(t *testing.T) {
		sub, as, to := held(t)
		sub.serves(to(12), "of the target")
		expectRefused(t, sub.tryAcquire(to(13)), eristatus.ReasonInUse, acq+" of a second target")
		sub.serves(as(11), "beside its target")
		sub.serves(to(12), "of the first target")
	})

	t.Run("a repeated Promote is OK whatever came since, and one below it STALE_EPOCH", func(t *testing.T) {
		// ERI spec §7.4.
		sub, as, to := moved(t)
		sub.serves(to(13), "of the next target")
		expectOK(t, sub.promote(t.Context(), to(12)), "repeated Promote beside a new target")
		expectRefused(t, sub.promote(t.Context(), as(11)), eristatus.ReasonStaleEpoch, "Promote below the active epoch")
		sub.mustRelease(as(12))
		expectOK(t, sub.promote(t.Context(), to(12)), "repeated Promote after the "+rel+" of the promoted holder")
	})

	t.Run("a Fence counts for good", func(t *testing.T) {
		sub, as, _ := held(t)
		for range 2 {
			fence(sub, 11)
			expectRefused(t, sub.tryAcquire(as(11)), eristatus.ReasonFenced, "re-"+acq+" of the fenced holder")
		}
		sub.serves(as(12), "above the watermark")
		fence(sub, 13)
		fence(sub, 11)
		expectRefused(t, sub.tryAcquire(as(13)), eristatus.ReasonFenced, acq+" at the watermark, after a lower Fence")
		sub.serves(as(14), "above the watermark")
	})

	t.Run("Promote of a fenced target is FENCED", func(t *testing.T) {
		// ERI spec §7.4, §7.7: the fence is checked before promotion.
		sub, _, to := held(t)
		sub.serves(to(12), "of the target")
		fence(sub, 12)
		expectRefused(t, sub.promote(t.Context(), to(12)), eristatus.ReasonFenced, "Promote under the Fence")
	})
}
