// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

// Subjects reports how many subjects t keeps state for. It is a test-only
// hook (this file compiles only under `go test`, so it adds no public API):
// "Use and Release of an unknown subject create no state" (ERI spec §7.9) has
// no observable effect other than memory growth, so the tests need to look
// inside.
func Subjects(t *Tracker) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.subjects)
}
