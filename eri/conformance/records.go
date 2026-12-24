// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/ectobase/ectobase/eri/eristatus"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

// withoutRecords runs refused on a plugin that lost its durable records, and again
// after another restart in the same boot, which must not begin new ones. The plugin
// has its records back when it returns.
func withoutRecords(t *testing.T, lose func(*testing.T) func(), restart func(*testing.T), dial Dialer, tm timing, refused func()) {
	t.Helper()
	if lose == nil {
		t.Skip("the fixture's LoseRecords is not set")
	}
	back := lose(t)
	given := false
	giveBack := func() {
		if !given {
			given = true
			back()
		}
	}
	defer giveBack() // the other rows and the cleanups need them
	for _, when := range []string{"without its records", "without them after another restart"} {
		if isReady(t, dial, tm) {
			t.Fatalf("the plugin is ready %s", when)
		}
		refused()
		if restart != nil {
			restart(t)
		}
	}
	giveBack()
	if !isReady(t, dial, tm) {
		t.Fatal("the plugin is not ready with its records back")
	}
}

// isReady asks the plugin itself, which answers also without its records.
func isReady(t *testing.T, dial Dialer, tm timing) bool {
	t.Helper()
	c := identityv1alpha1.NewIdentityClient(connect(t, dial, tm.call))
	_, err := c.GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo")
	probe, err := c.Probe(t.Context(), &identityv1alpha1.ProbeRequest{})
	expectOK(t, err, "Probe")
	return probe.GetReady()
}

// expectNoRecords fails the test unless err says that the plugin serves nothing
// without its records: FailedPrecondition, with no ERI reason, as each has another cause.
func expectNoRecords(t *testing.T, err error, what string) {
	t.Helper()
	expectCode(t, err, codes.FailedPrecondition, what+" without records")
	if reason := eristatus.Reason(err); reason != "" {
		t.Fatalf("%s without records gives the reason %s, want none", what, reason)
	}
}
