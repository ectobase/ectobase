// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "testing"

// TestAuthorizedReasonsAreNotTheHandoffs: a live migration's handoff reads a
// grant's Ready reasons Ready and MigrationTarget. No reason of Authorized
// is one of them, and Authorized is another condition.
func TestAuthorizedReasonsAreNotTheHandoffs(t *testing.T) {
	if ConditionAuthorized == ConditionReady {
		t.Fatal("Authorized and Ready are one condition")
	}
	for _, r := range []string{ReasonAuthorized, ReasonHostNotAuthorized, ReasonStaleHostIncarnation, ReasonProviderNotReady, ReasonIntegrityIncident,
		ReasonStaleBindingRevision, ReasonBindingRevisionConflict, ReasonPreviousBindingNotRevoked, ReasonReleaseRequired, ReasonReleaseUnsure, ReasonSuperseded, ReasonConflict, ReasonInvalid} {
		if r == ReasonReady || r == ReasonMigrationTarget {
			t.Errorf("reason %q is one the handoff reads", r)
		}
	}
}
