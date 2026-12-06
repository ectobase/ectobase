// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import "testing"

func TestTheMachineReconcilerRunsOneWorker(t *testing.T) {
	if got := controllerOptions().MaxConcurrentReconciles; got != 1 {
		t.Fatalf("MaxConcurrentReconciles = %d, want 1: the lifecycle controller runs a single worker", got)
	}
}
