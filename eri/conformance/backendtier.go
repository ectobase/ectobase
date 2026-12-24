// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// fenceRows checks the backend-tier fence rules (ERI spec §3, as revised by
// §7.4) through g's verbs: FENCED at or below the watermark, idempotent Fence,
// recovery above the watermark, a watermark that nothing lowers, Unfence
// included, and Promote under a fence.
func fenceRows[S any](t *testing.T, g grants[S]) {
	acq := g.acquireVerb
	// fenced acquires a@1 and fences epoch 1.
	fenced := func(t *testing.T) (S, string) {
		t.Helper()
		s, a := g.newSubject(t), unique("a")
		expectOK(t, g.acquire(t, s, a, 1, active), acq+" a@1")
		expectOK(t, g.fence(t, s, 1), "Fence(1)")
		return s, a
	}

	t.Run("Fence: a fenced holder's re-"+acq+" is FENCED", func(t *testing.T) {
		s, a := fenced(t)
		expectReason(t, g.acquire(t, s, a, 1, active), eristatus.ReasonFenced, "re-"+acq+" of the fenced a@1")
	})

	t.Run("Fence is idempotent", func(t *testing.T) {
		s, a := fenced(t)
		expectOK(t, g.fence(t, s, 1), "repeated Fence(1)")
		expectReason(t, g.acquire(t, s, a, 1, active), eristatus.ReasonFenced, "re-"+acq+" of the fenced a@1")
	})

	t.Run("Fence: recovery above the watermark is allowed", func(t *testing.T) {
		s, _ := fenced(t)
		expectOK(t, g.acquire(t, s, unique("b"), 2, active), acq+" b@2 ACTIVE")
	})

	t.Run("Unfence never lowers the watermark", func(t *testing.T) {
		if g.unfence == nil {
			t.Skip("the backend has no Unfence")
		}
		s, a := fenced(t)
		expectOK(t, g.unfence(t, s), "Unfence")
		expectReason(t, g.acquire(t, s, a, 1, active), eristatus.ReasonFenced, "re-"+acq+" of the fenced a@1 after Unfence")
		expectOK(t, g.acquire(t, s, unique("b"), 2, active), acq+" b@2 ACTIVE")
		expectReason(t, g.acquire(t, s, unique("c"), 1, active), eristatus.ReasonFenced, acq+" c@1 after Unfence")
	})

	t.Run("Fence: the watermark never lowers", func(t *testing.T) {
		s, _ := fenced(t)
		expectOK(t, g.acquire(t, s, unique("b"), 2, active), acq+" b@2 ACTIVE")
		if g.unfence != nil {
			expectOK(t, g.unfence(t, s), "Unfence")
		}
		expectOK(t, g.fence(t, s, 3), "Fence(3)")
		expectOK(t, g.fence(t, s, 1), "Fence(1) after Fence(3)")
		expectReason(t, g.acquire(t, s, unique("d"), 3, active), eristatus.ReasonFenced, acq+" d@3")
		expectOK(t, g.acquire(t, s, unique("e"), 4, active), acq+" e@4 ACTIVE, above the watermark")
	})

	if g.promote != nil {
		t.Run("Promote of a fenced target is FENCED", func(t *testing.T) {
			// ERI spec §7.4, §7.7: the fence is checked before promotion.
			s, b := g.newSubject(t), unique("b")
			expectOK(t, g.acquire(t, s, unique("a"), 1, active), acq+" a@1 ACTIVE")
			expectOK(t, g.acquire(t, s, b, 2, target), acq+" b@2 MIGRATION_TARGET")
			expectOK(t, g.fence(t, s, 2), "Fence(2)")
			expectReason(t, g.promote(t, s, b, 2), eristatus.ReasonFenced, "Promote b@2 under Fence(2)")
		})
	}
}
