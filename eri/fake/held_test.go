// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake_test

import (
	"testing"

	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// TestHeld: an attachment is held until it is released, and a block until it is
// ended. The number of blocks ever made keeps one that ended.
func TestHeld(t *testing.T) {
	onBothBackends(t, func(t *testing.T, w *releaseWorld, needsStatements bool) {
		held := func(when string, attachments, blocks, blocked int) {
			t.Helper()
			if h := w.backend.Held(); len(h.Attachments) != attachments || len(h.Blocks) != blocks || h.Blocked != blocked {
				t.Fatalf("%s: %+v; want %d attachments, %d blocks and %d ever made", when, h, attachments, blocks, blocked)
			}
		}
		w.volume("vol")
		held("nothing attached", 0, 0, 0)
		first := w.attach("vol", "a", 1, modeActive)
		held("attached", 1, 0, 0)
		if err := w.unpublish(first, w.letsGo(first)); err != nil {
			t.Fatal(err)
		}
		held("released", 0, 0, 0)

		lost := w.attach("vol", "b", 2, modeActive)
		w.must("Fence", func() error { return w.fence("vol", 2) })
		if !needsStatements {
			held("fenced, by a backend that keeps nothing against a client", 1, 0, 0)
		} else {
			held("fenced", 1, 1, 1)
			w.must("a repeated Fence", func() error { return w.fence("vol", 2) })
			held("fenced twice", 1, 1, 1)
			if err := w.unpublish(lost, w.letsGo(lost)); err != nil {
				t.Fatal(err)
			}
			held("the client is gone", 0, 0, 1)
		}

		// The addresses of a Fence are blocks as well, until Unfence.
		w.volume("addressed")
		before := w.backend.Held()
		if _, err := w.runtime.Fence(t.Context(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "addressed", UpToEpoch: 1, Reason: "HostLost", HostAddresses: []string{"192.0.2.1"}}); err != nil {
			t.Fatal(err)
		}
		held("an address", len(before.Attachments), len(before.Blocks)+1, before.Blocked+1)
	})
}
