// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// fencing adapts one backend-tier service to the shared fence rows. S is the
// service's subject handle, as newSubject prepares it.
type fencing[S any] struct {
	// verb names the service's acquire verb in failure messages.
	verb string
	// newSubject returns a subject no other subtest uses, ready to acquire.
	newSubject func(t *testing.T) S
	// acquire runs the acquire verb for holder id at epoch in ACTIVE mode.
	acquire func(t *testing.T, s S, id string, epoch int64) error
	fence   func(t *testing.T, s S, upTo int64) error
	unfence func(t *testing.T, s S) error
}

// fenceRows checks the backend-tier fence rules (ERI spec §3) through f's
// acquire verb: FENCED at or below the watermark, idempotent Fence, recovery
// above the watermark, Unfence, and a watermark that never lowers.
func fenceRows[S any](t *testing.T, f fencing[S]) {
	// fenced acquires a@1 and fences epoch 1.
	fenced := func(t *testing.T) (S, string) {
		t.Helper()
		s, a := f.newSubject(t), unique("a")
		expectOK(t, f.acquire(t, s, a, 1), f.verb+" a@1")
		expectOK(t, f.fence(t, s, 1), "Fence(1)")
		return s, a
	}

	t.Run("Fence: a fenced holder's re-"+f.verb+" is FENCED", func(t *testing.T) {
		s, a := fenced(t)
		expectReason(t, f.acquire(t, s, a, 1), eristatus.ReasonFenced)
	})

	t.Run("Fence is idempotent", func(t *testing.T) {
		s, a := fenced(t)
		expectOK(t, f.fence(t, s, 1), "repeated Fence(1)")
		expectReason(t, f.acquire(t, s, a, 1), eristatus.ReasonFenced)
	})

	t.Run("Fence: recovery above the watermark is allowed", func(t *testing.T) {
		s, _ := fenced(t)
		expectOK(t, f.acquire(t, s, unique("b"), 2), f.verb+" b@2 ACTIVE")
	})

	t.Run("Unfence: a holder below the active epoch is still STALE_EPOCH", func(t *testing.T) {
		s, _ := fenced(t)
		expectOK(t, f.acquire(t, s, unique("b"), 2), f.verb+" b@2 ACTIVE")
		expectOK(t, f.unfence(t, s), "Unfence")
		expectReason(t, f.acquire(t, s, unique("c"), 1), eristatus.ReasonStaleEpoch)
	})

	t.Run("Fence: the watermark never lowers", func(t *testing.T) {
		s, _ := fenced(t)
		expectOK(t, f.acquire(t, s, unique("b"), 2), f.verb+" b@2 ACTIVE")
		expectOK(t, f.unfence(t, s), "Unfence")
		expectOK(t, f.fence(t, s, 3), "Fence(3)")
		expectOK(t, f.fence(t, s, 1), "Fence(1) after Fence(3)")
		expectReason(t, f.acquire(t, s, unique("d"), 3), eristatus.ReasonFenced)
		expectOK(t, f.acquire(t, s, unique("e"), 4), f.verb+" e@4 ACTIVE, above the watermark")
	})
}
