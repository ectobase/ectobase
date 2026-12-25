// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn

import (
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// Refusal is what a refused call on a delegated Machine's subject shows (M5
// contracts, section 8).
type Refusal struct {
	// Reason is the condition's reason: Delegated's on a base grant, Ready's on
	// an execution's grant.
	Reason string
	// Final: the same call is never served. Any other refusal can end, so the
	// call is repeated after the resync interval.
	Final bool
	// NoAuthority: the caller has no right to the subject any more, or not yet.
	NoAuthority bool
}

// RefusalOf returns the refusal err is, and false for any other error.
func RefusalOf(err error) (Refusal, bool) {
	switch eristatus.Reason(err) {
	case eristatus.ReasonDelegatedToAnother:
		return Refusal{Reason: runtimev1alpha1.ReasonDelegatedToAnother, NoAuthority: true}, true
	case eristatus.ReasonDelegationEnded:
		return Refusal{Reason: runtimev1alpha1.ReasonDelegationEnded, Final: true, NoAuthority: true}, true
	case eristatus.ReasonNotDelegated:
		return Refusal{Reason: runtimev1alpha1.ReasonNotDelegated, NoAuthority: true}, true
	case eristatus.ReasonDelegatedRangeExceeded:
		return Refusal{Reason: runtimev1alpha1.ReasonDelegatedRangeExceeded, Final: true, NoAuthority: true}, true
	case eristatus.ReasonFenced, eristatus.ReasonStaleEpoch:
		return Refusal{Reason: runtimev1alpha1.ReasonSuperseded, Final: true, NoAuthority: true}, true
	case eristatus.ReasonInUse:
		return Refusal{Reason: runtimev1alpha1.ReasonInUse}, true
	}
	switch {
	case errors.Is(err, ErrUnsupported), status.Code(err) == codes.Unimplemented:
		return Refusal{Reason: runtimev1alpha1.ReasonDelegationUnsupported}, true
	case errors.Is(err, ErrAddress), errors.Is(err, ErrNotACells):
		return Refusal{Reason: runtimev1alpha1.ReasonInvalid}, true
	}
	return Refusal{}, false
}

// Over reports whether err says that the caller's delegation is over. For a
// cell's Unpublish, Withdraw or Fence that is as good as done: central
// has fenced or released every holder and answers for a lost host's exclusion,
// or another delegation was accepted since, which takes that. NOT_DELEGATED says
// neither.
func Over(err error) bool {
	switch eristatus.Reason(err) {
	case eristatus.ReasonDelegationEnded, eristatus.ReasonDelegatedToAnother:
		return true
	}
	return false
}

// DelegateRefusal is RefusalOf for central's Delegate, and for the release of a
// base grant or of a cell's. Every answer of the backend is one, also those it
// gives for a reason of its own; without an answer, the call is repeated and
// nothing is shown.
func DelegateRefusal(err error) (Refusal, bool) {
	if r, ok := RefusalOf(err); ok {
		return r, true
	}
	switch eristatus.Reason(err) {
	case eristatus.ReasonReleaseRequired:
		return Refusal{Reason: runtimev1alpha1.ReasonReleaseRequired}, true
	case eristatus.ReasonReleaseUnsure:
		return Refusal{Reason: runtimev1alpha1.ReasonReleaseUnsure}, true
	}
	switch computelet.Classify(err) {
	case computelet.Invalid:
		return Refusal{Reason: runtimev1alpha1.ReasonInvalid}, true
	case computelet.Conflict:
		return Refusal{Reason: runtimev1alpha1.ReasonConflict}, true
	}
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.NotFound:
		return Refusal{Reason: runtimev1alpha1.ReasonProviderNotReady}, true
	}
	return Refusal{}, false
}

// TakesOverFrom is the assignment that the backend prepares the range d beside, "" if d
// is valid at once.
func TakesOverFrom(d *runtimev1alpha1.EpochDelegation) string {
	if d.From == nil {
		return ""
	}
	return string(d.From.AssignmentUID)
}

// Delegated is a base grant's Delegated condition with status, reason and
// message, at generation. prev is the one it has, or nil.
func Delegated(prev *metav1.Condition, generation int64, status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	c := &metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: status, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now()}
	if prev != nil && prev.Status == status {
		c.LastTransitionTime = prev.LastTransitionTime
	}
	return c
}

// FenceRefusal is the message f's entry is Failed with after err, the refusal
// of a call for a delegated subject, or "" if err is none (M5 contracts,
// section 8). It may end: f is tried again after the resync interval. Of an
// undelegated Machine's Fence only DELEGATED_RANGE_NOT_COVERED is one.
func FenceRefusal(f *runtimev1alpha1.Fence, what string, err error) string {
	if end, ok := eristatus.DelegatedUpToEpoch(err); ok && eristatus.Reason(err) == eristatus.ReasonDelegatedRangeNotCovered {
		return fmt.Sprintf("%s: %s: the active delegation reaches epoch %d: %v", runtimev1alpha1.ReasonDelegatedRangeNotCovered, what, end, err)
	}
	if r, ok := RefusalOf(err); ok && f.Spec.AssignmentRef != nil {
		return fmt.Sprintf("%s: %s: %v", r.Reason, what, err)
	}
	return ""
}

// ExclusionOpen reports whether f waits for the exclusion of its lost host: f
// requires it, and no operator confirmed it yet, on f or for the whole cell
// (cellLost). Without evidence as its value the annotation confirms nothing (M5
// contracts, 12.3 and 12.4).
func ExclusionOpen(f *runtimev1alpha1.Fence) bool {
	return f.Spec.HostExclusionRequired && !f.Spec.CellLost && strings.TrimSpace(f.Annotations[runtimev1alpha1.AnnotationHostExclusionConfirmed]) == ""
}

// LostHosts are the hosts that f calls lost, for a provider that ends host
// generations.
func LostHosts(f *runtimev1alpha1.Fence) []*corev1alpha1.HostIncarnation {
	var hosts []*corev1alpha1.HostIncarnation
	for _, h := range f.Spec.LostHosts {
		hosts = append(hosts, &corev1alpha1.HostIncarnation{Name: h.Name, Uid: string(h.UID), Generation: h.Generation})
	}
	return hosts
}

// ConfirmExclusion is the way out for the operator while ExclusionOpen.
const ConfirmExclusion = "The VM may still run there. Make sure that the host is off, was rebooted or is disconnected, then annotate this Fence " +
	runtimev1alpha1.AnnotationHostExclusionConfirmed + "=<your evidence>"

// OursToFence reports whether f is for the side of a library that serves a
// cell (inCell), or central. In a cell those are the Fences of its executions.
// Central's name no assignment, or fence the whole of one. Any other gets no
// call and no status, but one in a cell that claims a whole assignment
// (WholeInCell).
func OursToFence(f *runtimev1alpha1.Fence, inCell bool) bool {
	if inCell {
		return f.Spec.AssignmentRef != nil
	}
	return f.Spec.AssignmentRef == nil || f.Spec.DelegatedUpToEpoch != 0
}

// WholeInCell is the message a cell's Fence is Failed with, without a call,
// if it names the end of a delegation; "" for any other.
func WholeInCell(f *runtimev1alpha1.Fence) string {
	if f.Spec.DelegatedUpToEpoch == 0 {
		return ""
	}
	return "only central fences the whole range of a delegation (spec.delegatedUpToEpoch)"
}
