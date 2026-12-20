// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
)

// CompletionConditions are the conditions under which a migration target's
// Promote (network, volume or runtime) is an idempotent completion of a
// committed migration (cell allocation and fencing design §4.22.3, M1):
// left open, it is CompletionPending, which does not quarantine the host by
// itself, instead of Uncertain, which does. Each is checked when the
// intent is recorded, and the outcome is the record's.
type CompletionConditions struct {
	// Committed: central advanced ownership to this migration's target:
	// the copy's role is Active at its epoch, and it is not promoted yet.
	Committed bool
	// Attempt: the attempt, the Machine UID and the target epoch match:
	// the target copy names the migration's attempt, and its machine
	// reports having received that attempt.
	Attempt bool
	// Entry: the target has a valid entry on the host's current
	// incarnation (see allocation.entryOf).
	Entry bool
	// Grants: every grant being promoted is the copy's own (owned by it,
	// by UID) and, for an interface, at its epoch.
	Grants bool
	// Idempotent: the operation is idempotent. Every Promote is, by the
	// ERI contract.
	Idempotent bool
	// Accounted: the machine is an accounted, paused received target
	// (M2): it reports a paused receive of the attempt, so the guest does
	// not run before the runtime Promote.
	Accounted bool
}

// Holds says whether every condition holds.
func (c CompletionConditions) Holds() bool {
	return c.Committed && c.Attempt && c.Entry && c.Grants && c.Idempotent && c.Accounted
}

// Missing names the conditions that do not hold, "" when all do.
func (c CompletionConditions) Missing() string {
	var out []string
	for _, f := range []struct {
		ok   bool
		what string
	}{
		{c.Committed, "central has not committed the migration to this target"},
		{c.Attempt, "no received attempt matches the target's"},
		{c.Entry, "no valid entry on the current incarnation"},
		{c.Grants, "a grant is not the target's own at its epoch"},
		{c.Idempotent, "not idempotent"},
		{c.Accounted, "not an accounted, paused received target"},
	} {
		if !f.ok {
			out = append(out, f.what)
		}
	}
	return strings.Join(out, "; ")
}

// completionConditions checks the conditions for the target inst, whose
// grant copies are nets and vols, against the allocation a read past the
// cache, and the attempt its machine reports received, paused
// (receivedPaused, "" when it reports none). The ERI reports no receive
// state yet: paused receive (design §4.22.2) brings it, so until then no
// Promote is a completion, and an open one is Uncertain.
func completionConditions(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment,
	vols map[string]*runtimev1alpha1.VolumeAttachment, a allocation, receivedPaused string) CompletionConditions {
	attempt := ""
	if inst.Spec.Migration != nil {
		attempt = inst.Spec.Migration.AttemptID
	}
	_, why := a.entryOf(inst)
	return CompletionConditions{
		Committed:  NeedsPromote(inst),
		Attempt:    attempt != "" && receivedPaused == attempt,
		Entry:      why == "",
		Grants:     ownGrants(inst, nets, vols),
		Idempotent: true,
		Accounted:  why == "" && receivedPaused != "",
	}
}

// ownGrants says whether every grant copy inst names is owned by it (by
// UID) and, for an interface, at its epoch.
func ownGrants(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) bool {
	owns := func(o metav1.Object) bool {
		ref := metav1.GetControllerOf(o)
		return ref != nil && ref.UID == inst.UID
	}
	for _, iface := range inst.Spec.Interfaces {
		na := nets[iface.AttachmentName]
		if na == nil || !owns(na) || na.Spec.Epoch != inst.Spec.Epoch {
			return false
		}
	}
	for _, v := range inst.Spec.Volumes {
		if v.AttachmentName == "" {
			continue
		}
		if va := vols[v.AttachmentName]; va == nil || !owns(va) {
			return false
		}
	}
	return true
}

// promoteOutcome is the journal's outcome of a Promote answered err, whose
// machine (for the runtime Promote) the answer showed lost (lost): Completed
// when answered and not lost; Failed for good (ReasonExecutionStateLost)
// when the execution state is lost; otherwise left open, and repeated (see
// journalOpen).
func promoteOutcome(err error, lost bool) (JournalState, string) {
	switch {
	case lost || eristatus.Reason(err) == eristatus.ReasonExecutionStateLost:
		return JournalFailed, ReasonExecutionStateLost
	case err == nil:
		return JournalCompleted, ""
	}
	return journalOpen, ""
}
