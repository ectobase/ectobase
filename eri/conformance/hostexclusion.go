// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// lostHolder is a holder on a lost host and the Fence that is to exclude it.
type lostHolder struct {
	old   grantCall
	fence fenceCall
	// reason is what refuses old once it is fenced.
	reason string
	// ended is the delegation the Fence ends; nil if it ends none.
	ended *corev1alpha1.Delegation
	// next is the next holder's call. After the end of a delegation that is one under
	// then, given first.
	next grantCall
	then *corev1alpha1.Delegation
}

// excludable is a subject for a row whose Fence names a lost host's address; it
// skips the row on a backend that can exclude no host by that.
func excludable(t *testing.T, s delegationSuite, excludes bool) *delegated {
	t.Helper()
	if s.noAddressFences && !excludes {
		t.Skip("the backend does not fence by address")
	}
	sub := s.subject(t)
	cleanup(t, s.tm, func(ctx context.Context) error { return sub.unfence(ctx, nil) })
	return sub
}

// exclusionRow checks FenceRequest.host_exclusion_required on the holder lose
// makes and authorizes on the host given: a Fence that cannot establish the
// exclusion of that host fences all the same, durably, also if it names another
// host's address. It is OK once the host is cut off by its own, or once an
// operator vouches for it. A backend that excludes the host without an address
// is OK at once.
func exclusionRow(t *testing.T, s delegationSuite, excludes bool, which string, lose func(sub *delegated, h *corev1alpha1.HostTarget) lostHolder) {
	fenced := func(t *testing.T, sub *delegated, l lostHolder, when string) {
		t.Helper()
		expectRefused(t, sub.tryAcquire(l.old), l.reason, s.acquireVerb+" of the fenced holder "+when)
		expectRefused(t, sub.authorize(t.Context(), l.old), l.reason, "AuthorizeHost of the fenced holder "+when)
		if l.ended != nil {
			expectRefused(t, sub.tryGive(l.ended), eristatus.ReasonDelegationEnded, "Delegate of the ended delegation "+when)
		}
	}
	for how, address := range map[string]bool{"the host's address": true, "an operator's word": false} {
		t.Run("a Fence "+which+" that requires the lost host's exclusion fences without an address, and is OK with "+how, func(t *testing.T) {
			if address && s.noAddressFences {
				t.Skip("the backend does not fence by address")
			}
			sub := s.subject(t)
			cleanup(t, s.tm, func(ctx context.Context) error { return sub.unfence(ctx, nil) })
			h := testHost()
			l := lose(sub, h)
			lost := l.fence
			lost.exclusion = true

			attempt := func(when string) {
				t.Helper()
				err := sub.fence(t.Context(), lost)
				if excludes {
					expectOK(t, err, "Fence "+when)
				} else {
					expectRefused(t, err, eristatus.ReasonHostAddressesRequired, "Fence without an address "+when)
				}
			}
			attempt("of a lost host")
			fenced(t, sub, l, "whose exclusion is not confirmed")
			attempt("again")
			if !excludes {
				wrong := lost
				wrong.addresses = testHost().GetAddresses()
				expectRefused(t, sub.fence(t.Context(), wrong), eristatus.ReasonHostAddressesRequired, "Fence with another host's address only")
			}
			if s.restart != nil {
				sub.restart()
				fenced(t, sub, l, "after a restart")
				attempt("after a restart")
			}

			if address {
				named := lost
				named.addresses = h.GetAddresses()
				sub.mustFence(named)
				sub.expectServed(h, false, "after the Fence with its address")
			}
			sub.mustFence(l.fence)
			fenced(t, sub, l, "whose host is excluded")
			if l.then != nil {
				l.next = at(sub.give(l.then), l.then.GetBaseEpoch()+1)
			}
			sub.serves(l.next, "after the Fence")
		})
	}
}
