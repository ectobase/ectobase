// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

const (
	active = corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
	target = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
)

// tier is the ERI tier of the service under test; the tiers differ in when a
// MIGRATION_TARGET is admitted (ERI spec §7.3) and in fencing.
type tier int

const (
	nodeTier tier = iota + 1
	backendTier
)

// grants adapts one service's grant verbs to the shared epoch rows. S is the
// service's subject handle, as newSubject prepares it.
type grants[S any] struct {
	tier tier
	// acquireVerb and releaseVerb name the service's acquire and cleanup
	// verbs in row names and failure messages.
	acquireVerb, releaseVerb string
	// newSubject returns a subject no other subtest uses, ready to acquire.
	newSubject func(t *testing.T) S
	// acquire runs the acquire verb for holder id at epoch in mode. The
	// request for a given id must be the same whatever the epoch and mode,
	// apart from those two fields.
	acquire func(t *testing.T, s S, id string, epoch int64, mode corev1alpha1.GrantMode) error
	// release runs the cleanup verb for holder id at epoch.
	release func(t *testing.T, s S, id string, epoch int64) error
	// promote runs Promote for holder id at epoch. It is nil for
	// MachineRuntime, whose Promote needs a completed migration; its suite
	// checks the Promote rows through real migrations instead.
	promote func(t *testing.T, s S, id string, epoch int64) error
	// handover, if the backend wants it, ends the active holder id at epoch
	// before a Promote takes over from it.
	handover func(t *testing.T, s S, id string, epoch int64) error
	// fence and unfence run the backend tier's fence verbs. unfence is nil for a
	// backend without Unfence.
	fence   func(t *testing.T, s S, upTo int64) error
	unfence func(t *testing.T, s S) error
}

// grantRows checks the epoch rules of ERI spec §3, as revised by §7.3–§7.5,
// through g's verbs.
func grantRows[S any](t *testing.T, g grants[S]) {
	acq, rel := g.acquireVerb, g.releaseVerb
	ok := func(t *testing.T, s S, id string, epoch int64, mode corev1alpha1.GrantMode, what string) {
		t.Helper()
		expectOK(t, g.acquire(t, s, id, epoch, mode), what)
	}
	reason := func(t *testing.T, s S, id string, epoch int64, mode corev1alpha1.GrantMode, want, what string) {
		t.Helper()
		expectReason(t, g.acquire(t, s, id, epoch, mode), want, what)
	}

	t.Run(acq+" with the same id at a different epoch is CONFLICT", func(t *testing.T) {
		s, a := g.newSubject(t), unique("a")
		ok(t, s, a, 1, active, acq+" a@1")
		reason(t, s, a, 2, active, eristatus.ReasonConflict, acq+" a@2")
	})

	t.Run(acq+" of a second holder at the active epoch is CONFLICT", func(t *testing.T) {
		s := g.newSubject(t)
		ok(t, s, unique("a"), 1, active, acq+" a@1")
		reason(t, s, unique("b"), 1, active, eristatus.ReasonConflict, acq+" b@1")
	})

	t.Run(acq+" below the active epoch is STALE_EPOCH", func(t *testing.T) {
		s := g.newSubject(t)
		ok(t, s, unique("a"), 2, active, acq+" a@2")
		reason(t, s, unique("b"), 1, active, eristatus.ReasonStaleEpoch, acq+" b@1")
	})

	t.Run("a superseded holder's re-"+acq+" is STALE_EPOCH", func(t *testing.T) {
		s, a := g.newSubject(t), unique("a")
		ok(t, s, a, 1, active, acq+" a@1")
		ok(t, s, unique("b"), 2, active, acq+" b@2 supersedes a@1")
		reason(t, s, a, 1, active, eristatus.ReasonStaleEpoch, "re-"+acq+" of the superseded a@1")
	})

	t.Run("a MIGRATION_TARGET at the active epoch is MODE_CONFLICT", func(t *testing.T) {
		s := g.newSubject(t)
		ok(t, s, unique("a"), 2, active, acq+" a@2 ACTIVE")
		reason(t, s, unique("b"), 2, target, eristatus.ReasonModeConflict, acq+" b@2 MIGRATION_TARGET")
	})

	t.Run("a MIGRATION_TARGET below the active epoch is STALE_EPOCH", func(t *testing.T) {
		// Rule 2 (staleness) is checked before the target placement rule.
		s := g.newSubject(t)
		ok(t, s, unique("a"), 2, active, acq+" a@2 ACTIVE")
		reason(t, s, unique("b"), 1, target, eristatus.ReasonStaleEpoch, acq+" b@1 MIGRATION_TARGET")
	})

	switch g.tier {
	case nodeTier:
		t.Run("a MIGRATION_TARGET with no local holder is admitted (cross-host target)", func(t *testing.T) {
			// ERI spec §7.3: a host sees only its own holders, so the target
			// of a cross-host migration arrives on a host with no active holder.
			ok(t, g.newSubject(t), unique("b"), 2, target, acq+" b@2 MIGRATION_TARGET with no local holder")
		})
		if g.promote != nil {
			t.Run("a cross-host target is promoted locally, and then an older holder is STALE_EPOCH", func(t *testing.T) {
				// ERI spec §7.3: node-tier Promote is the target host's local
				// finalization; it needs no local source.
				s, b := g.newSubject(t), unique("b")
				ok(t, s, b, 2, target, acq+" b@2 MIGRATION_TARGET with no local holder")
				expectOK(t, g.promote(t, s, b, 2), "Promote b@2")
				reason(t, s, unique("a"), 1, active, eristatus.ReasonStaleEpoch, acq+" a@1 after Promote of epoch 2")
			})
		}
	case backendTier:
		t.Run("a MIGRATION_TARGET with no active holder is MODE_CONFLICT", func(t *testing.T) {
			// ERI spec §7.3: the backend tier sees both sides of a migration,
			// so a target needs an active holder at a lower epoch.
			reason(t, g.newSubject(t), unique("b"), 2, target, eristatus.ReasonModeConflict, acq+" b@2 MIGRATION_TARGET with no active holder")
		})
		t.Run("an unpromoted MIGRATION_TARGET's re-"+acq+" as ACTIVE is CONFLICT", func(t *testing.T) {
			// ERI spec §3 rule 4: an ACTIVE acquire accepted at a target's
			// epoch proves its Promote, which core promotes the guest on.
			s, b := g.newSubject(t), unique("b")
			ok(t, s, unique("a"), 1, active, acq+" a@1 ACTIVE")
			ok(t, s, b, 2, target, acq+" b@2 MIGRATION_TARGET")
			reason(t, s, b, 2, active, eristatus.ReasonConflict, "re-"+acq+" of the unpromoted b@2 as ACTIVE")
		})
	}

	t.Run("a second MIGRATION_TARGET is CONFLICT", func(t *testing.T) {
		s := g.newSubject(t)
		ok(t, s, unique("a"), 1, active, acq+" a@1 ACTIVE")
		ok(t, s, unique("b"), 2, target, acq+" b@2 MIGRATION_TARGET")
		reason(t, s, unique("c"), 3, target, eristatus.ReasonConflict, acq+" c@3 MIGRATION_TARGET")
	})

	// dualHold acquires a@1 ACTIVE and b@2 MIGRATION_TARGET, re-acquires both,
	// and promotes b@2.
	dualHold := func(t *testing.T) (s S, a, b string) {
		t.Helper()
		s, a, b = g.newSubject(t), unique("a"), unique("b")
		ok(t, s, a, 1, active, acq+" a@1 ACTIVE")
		ok(t, s, b, 2, target, acq+" b@2 MIGRATION_TARGET")
		ok(t, s, a, 1, active, "re-"+acq+" of the active a@1 during dual-hold")
		ok(t, s, b, 2, target, "re-"+acq+" of the target b@2 during dual-hold")
		if g.handover != nil {
			expectReason(t, g.promote(t, s, b, 2), eristatus.ReasonReleaseRequired, "Promote b@2 beside a@1")
			expectOK(t, g.handover(t, s, a, 1), rel+" a@1")
		}
		expectOK(t, g.promote(t, s, b, 2), "Promote b@2")
		return s, a, b
	}

	if g.promote != nil {
		t.Run("dual-hold, then Promote, then the old holder is STALE_EPOCH", func(t *testing.T) {
			s, a, b := dualHold(t)
			expectOK(t, g.promote(t, s, b, 2), "repeated Promote b@2 (no-op)")
			reason(t, s, a, 1, active, eristatus.ReasonStaleEpoch, "re-"+acq+" of a@1 after Promote")
		})

		t.Run("Promote is a no-op after a new target is acquired", func(t *testing.T) {
			// ERI spec §7.4.
			s, _, b := dualHold(t)
			ok(t, s, unique("c"), 3, target, acq+" c@3 MIGRATION_TARGET")
			expectOK(t, g.promote(t, s, b, 2), "repeated Promote b@2 after a new target")
		})

		t.Run("Promote is a no-op after the promoted holder is released", func(t *testing.T) {
			// ERI spec §7.4.
			s, _, b := dualHold(t)
			expectOK(t, g.release(t, s, b, 2), rel+" b@2")
			expectOK(t, g.promote(t, s, b, 2), "repeated Promote b@2 after "+rel)
		})

		t.Run("Promote below the active epoch is STALE_EPOCH", func(t *testing.T) {
			// ERI spec §7.4.
			s, a, _ := dualHold(t)
			expectReason(t, g.promote(t, s, a, 1), eristatus.ReasonStaleEpoch, "Promote a@1 after epoch 2 was promoted")
		})

		t.Run("a promoted holder is re-acquired in either mode", func(t *testing.T) {
			// ERI spec §7.4: Promote flips the holder's mode to ACTIVE, and a
			// retried acquire in its original mode stays idempotent.
			s, _, b := dualHold(t)
			ok(t, s, b, 2, active, "re-"+acq+" of the promoted b@2 as ACTIVE")
			ok(t, s, b, 2, target, "re-"+acq+" of the promoted b@2 as MIGRATION_TARGET")
		})
	}

	t.Run("a released holder id can't be acquired again (CONFLICT)", func(t *testing.T) {
		// ERI spec §7.5: a delayed retry must not resurrect a released holder.
		s, a := g.newSubject(t), unique("a")
		ok(t, s, a, 1, active, acq+" a@1")
		expectOK(t, g.release(t, s, a, 1), rel+" a@1")
		reason(t, s, a, 1, active, eristatus.ReasonConflict, "re-"+acq+" of the released a@1")
	})

	t.Run("a released MIGRATION_TARGET epoch can't be a target again (MODE_CONFLICT)", func(t *testing.T) {
		// ERI spec §7.5: rollback is cleanup of the target, and must not
		// leave room for a zombie target. The source stays usable.
		s, a, b := g.newSubject(t), unique("a"), unique("b")
		ok(t, s, a, 1, active, acq+" a@1 ACTIVE")
		ok(t, s, b, 2, target, acq+" b@2 MIGRATION_TARGET")
		expectOK(t, g.release(t, s, b, 2), rel+" of the target b@2 (rollback)")
		ok(t, s, a, 1, active, "re-"+acq+" of the source a@1 after the rollback")
		reason(t, s, unique("c"), 2, target, eristatus.ReasonModeConflict, acq+" c@2 MIGRATION_TARGET at the released target epoch")
	})

	t.Run(rel+" before its "+acq+" tombstones the id (CONFLICT)", func(t *testing.T) {
		// ERI spec §7.5: on a known subject, releasing a holder id that was
		// never acquired tombstones it, so the delayed acquire can't
		// resurrect what was already cleaned up.
		s, y := g.newSubject(t), unique("y")
		ok(t, s, unique("a"), 1, active, acq+" a@1")
		expectOK(t, g.release(t, s, y, 2), rel+" y@2 before its "+acq)
		reason(t, s, y, 2, active, eristatus.ReasonConflict, "the delayed "+acq+" y@2 after its "+rel)
	})

	t.Run(rel+" always succeeds", func(t *testing.T) {
		s, old := g.newSubject(t), unique("a")
		expectOK(t, g.release(t, g.newSubject(t), unique("x"), 1), rel+" of an unknown holder")
		ok(t, s, old, 1, active, acq+" a@1")
		ok(t, s, unique("b"), 2, active, acq+" b@2")
		for range 2 {
			expectOK(t, g.release(t, s, old, 1), rel+" of the superseded a@1")
		}
		reason(t, s, old, 1, active, eristatus.ReasonStaleEpoch, "re-"+acq+" of a@1 after "+rel)
	})

	if g.tier == backendTier {
		fenceRows(t, g)
	}
}
