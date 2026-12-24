// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/internal/cellconn"
)

// TestRefusals is the table of the M5 contracts, section 8.
func TestRefusals(t *testing.T) {
	for _, c := range []struct {
		err      error
		reason   string // "": not a refusal of a cell's call
		delegate string // of Delegate and a release
		final    bool
		over     bool
	}{
		{err: eristatus.DelegatedToAnother("x"), reason: runtimev1alpha1.ReasonDelegatedToAnother, over: true},
		{err: eristatus.DelegationEnded("x"), reason: runtimev1alpha1.ReasonDelegationEnded, final: true, over: true},
		{err: eristatus.NotDelegated("x"), reason: runtimev1alpha1.ReasonNotDelegated},
		{err: eristatus.DelegatedRangeExceeded(9, "x"), reason: runtimev1alpha1.ReasonDelegatedRangeExceeded, final: true},
		{err: eristatus.Fenced("x"), reason: runtimev1alpha1.ReasonSuperseded, final: true},
		{err: eristatus.StaleEpoch("x"), reason: runtimev1alpha1.ReasonSuperseded, final: true},
		{err: eristatus.InUse("x"), reason: runtimev1alpha1.ReasonInUse},
		{err: status.Error(codes.Unimplemented, "x"), reason: runtimev1alpha1.ReasonDelegationUnsupported},
		{err: cellconn.ErrUnsupported, reason: runtimev1alpha1.ReasonDelegationUnsupported},
		{err: cellconn.ErrAddress, reason: runtimev1alpha1.ReasonInvalid},
		{err: eristatus.ReleaseRequired("x"), delegate: runtimev1alpha1.ReasonReleaseRequired},
		{err: eristatus.ReleaseUnsure("x"), delegate: runtimev1alpha1.ReasonReleaseUnsure},
		{err: eristatus.Conflict("x"), delegate: runtimev1alpha1.ReasonConflict},
		{err: status.Error(codes.InvalidArgument, "x"), delegate: runtimev1alpha1.ReasonInvalid},
		{err: status.Error(codes.NotFound, "x"), delegate: runtimev1alpha1.ReasonProviderNotReady},
		{err: status.Error(codes.FailedPrecondition, "x"), delegate: runtimev1alpha1.ReasonProviderNotReady},
		{err: status.Error(codes.Unavailable, "x")},
		{err: status.Error(codes.DeadlineExceeded, "x")},
		{err: errors.New("x")},
	} {
		err := fmt.Errorf("calling: %w", c.err)
		if r, ok := cellconn.RefusalOf(err); ok != (c.reason != "") || r.Reason != c.reason || r.Final != c.final {
			t.Errorf("RefusalOf(%v) = %+v, %v", err, r, ok)
		}
		want := c.reason
		if want == "" {
			want = c.delegate
		}
		if r, ok := cellconn.DelegateRefusal(err); ok != (want != "") || r.Reason != want {
			t.Errorf("DelegateRefusal(%v) = %+v, %v; want %q", err, r, ok, want)
		}
		if cellconn.Over(err) != c.over {
			t.Errorf("Over(%v) = %v", err, !c.over)
		}
	}
}

func TestFenceRefusal(t *testing.T) {
	undelegated := &runtimev1alpha1.Fence{}
	delegated := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "a", UID: "u"}}}
	short := eristatus.DelegatedRangeNotCovered(1007, "x")
	for _, f := range []*runtimev1alpha1.Fence{undelegated, delegated} {
		if msg := cellconn.FenceRefusal(f, "fencing", short); !strings.HasPrefix(msg, "DelegatedRangeNotCovered: ") || !strings.Contains(msg, "1007") {
			t.Errorf("a Fence that ends too early: %q", msg)
		}
	}
	if msg := cellconn.FenceRefusal(delegated, "fencing", eristatus.NotDelegated("x")); !strings.HasPrefix(msg, "NotDelegated: ") {
		t.Errorf("NOT_DELEGATED: %q", msg)
	}
	if msg := cellconn.FenceRefusal(undelegated, "fencing", status.Error(codes.Unimplemented, "x")); msg != "" {
		t.Errorf("an undelegated Machine's Fence: %q", msg)
	}
}

func TestOursToFence(t *testing.T) {
	ref := &runtimev1alpha1.AssignmentReference{Name: "a", UID: "u"}
	for _, c := range []struct {
		what            string
		spec            runtimev1alpha1.FenceSpec
		central, inCell bool
	}{
		{"an undelegated Machine's", runtimev1alpha1.FenceSpec{}, true, false},
		{"a whole assignment's", runtimev1alpha1.FenceSpec{AssignmentRef: ref, DelegatedUpToEpoch: 1005}, true, true},
		{"an execution's", runtimev1alpha1.FenceSpec{AssignmentRef: ref}, false, true},
	} {
		f := &runtimev1alpha1.Fence{Spec: c.spec}
		if cellconn.OursToFence(f, false) != c.central || cellconn.OursToFence(f, true) != c.inCell {
			t.Errorf("%s: central %v, cell %v", c.what, !c.central, !c.inCell)
		}
		if (cellconn.WholeInCell(f) != "") != (c.spec.DelegatedUpToEpoch != 0) {
			t.Errorf("%s: WholeInCell %q", c.what, cellconn.WholeInCell(f))
		}
	}
}

// TestExclusionOpen: one word of an operator is enough, for the Fence or for the cell.
func TestExclusionOpen(t *testing.T) {
	confirmed := map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: "powered off"}
	for name, tc := range map[string]struct {
		annotations map[string]string
		spec        runtimev1alpha1.FenceSpec
		want        bool
	}{
		"not required":             {},
		"required":                 {spec: runtimev1alpha1.FenceSpec{HostExclusionRequired: true}, want: true},
		"confirmed on the Fence":   {annotations: confirmed, spec: runtimev1alpha1.FenceSpec{HostExclusionRequired: true}},
		"confirmed without a word": {annotations: map[string]string{runtimev1alpha1.AnnotationHostExclusionConfirmed: " "}, spec: runtimev1alpha1.FenceSpec{HostExclusionRequired: true}, want: true},
		"confirmed for the cell":   {spec: runtimev1alpha1.FenceSpec{HostExclusionRequired: true, CellLost: true}},
	} {
		if got := cellconn.ExclusionOpen(&runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations}, Spec: tc.spec}); got != tc.want {
			t.Errorf("%s: open %v, want %v", name, got, tc.want)
		}
	}
}
