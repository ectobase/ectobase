// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// TestHandover walks through what a cell may write of its part in a live migration
// between cells. Each case starts from a record and changes it.
func TestHandover(t *testing.T) {
	is := func(state HandoverState, more ...func(*ExecutionHandover)) func(*MachineInstance) {
		return func(i *MachineInstance) {
			i.Status.Execution.Handover = &ExecutionHandover{AttemptID: "a1", State: state, Endpoint: "tcp:x"}
			for _, do := range more {
				do(i.Status.Execution.Handover)
			}
		}
	}
	to := func(endpoint string) func(*ExecutionHandover) {
		return func(h *ExecutionHandover) { h.Endpoint = endpoint }
	}
	as := func(attempt string) func(*ExecutionHandover) {
		return func(h *ExecutionHandover) { h.AttemptID = attempt }
	}
	all := func(do ...func(*MachineInstance)) func(*MachineInstance) {
		return func(i *MachineInstance) {
			for _, d := range do {
				d(i)
			}
		}
	}
	ordered := func(i *MachineInstance) {
		i.Spec.Migration = &InstanceMigration{TargetEndpoint: "tcp:x", AttemptID: "a1"}
	}
	withdrawn := func(i *MachineInstance) { ordered(i); i.Spec.Migration.Withdrawn = true }
	released := func(i *MachineInstance) { i.Status.Execution.Release = releasedFor(ExecutionMigration) }
	frozen := func(i *MachineInstance) {
		i.Status.Execution.FenceReason, i.Status.Execution.HostRef = FenceReasonHostLost, hostOne.DeepCopy()
	}
	deleted := func(i *MachineInstance) { now := metav1.Now(); i.DeletionTimestamp = &now }
	revoking := func(i *MachineInstance) { i.Status.Delegation.Phase = DelegationPhaseRevoking }
	preparing := func(i *MachineInstance) { i.Status.Delegation.Phase = DelegationPhasePreparing }
	empty := func(i *MachineInstance) { i.Status.Execution.Subjects = nil }
	next := func(i *MachineInstance) {
		i.Status.Execution.Epoch++
		i.Status.Execution.Subjects = i.Status.Execution.Subjects.shifted(1)
		i.Status.Execution.Release, i.Status.Execution.HostRef = nil, nil
	}
	nothing := func(*MachineInstance) {}

	for _, tt := range []struct {
		name     string
		old, now func(*MachineInstance)
		want     string // "" for allowed
	}{
		{"the source gives up", ordered, is(HandoverSending), ""},
		{"without an order", nothing, is(HandoverSending), "handover: Invalid"},
		{"for another attempt than ordered", ordered, is(HandoverSending, as("a2")), "handover: Invalid"},
		{"to another endpoint than ordered", ordered, is(HandoverSending, to("tcp:y")), "handover: Invalid"},
		{"for an order that was taken back", withdrawn, is(HandoverSending), "handover.state: Forbidden"},
		{"while the assignment ends", all(ordered, deleted), is(HandoverSending), "handover.state: Forbidden"},
		{"an order that is not followed", withdrawn, is(HandoverStayed), ""},
		{"an order that is not followed as the assignment ends", all(ordered, revoking), is(HandoverStayed), ""},
		{"gone without having given up", ordered, all(is(HandoverLeft), released), "handover.state: Forbidden"},
		{"a source that takes over", ordered, is(HandoverTookOver), "handover.state: Forbidden"},

		{"the guest stayed", all(ordered, is(HandoverSending)), is(HandoverStayed), ""},
		{"the guest left", all(ordered, is(HandoverSending)), all(is(HandoverLeft), released), ""},
		{"its host is lost", all(ordered, is(HandoverSending)), all(is(HandoverLost), frozen), ""},
		{"its host is lost, and the epoch goes on", all(ordered, is(HandoverSending)), is(HandoverLost), "handover.state: Required"},
		{"it left, and the epoch goes on", all(ordered, is(HandoverSending)), is(HandoverLeft), "handover.state: Required"},
		{"it left, as the assignment ends", all(ordered, is(HandoverSending), deleted), is(HandoverLost), ""},
		{"the epoch ends while the guest is sent", all(ordered, is(HandoverSending)), released, "handover.state: Forbidden"},
		{"no subject goes while the guest is sent", all(ordered, is(HandoverSending)), empty, "handover: Forbidden"},
		{"the word of another attempt", all(ordered, is(HandoverSending)), is(HandoverStayed, as("a2")), "handover.attemptID: Forbidden"},
		{"nothing is known any more", all(ordered, is(HandoverSending)), func(i *MachineInstance) { i.Status.Execution.Handover = nil }, "handover: Forbidden"},
		{"no going back on it", all(ordered, is(HandoverLeft), released), all(is(HandoverStayed)), "handover.state: Forbidden"},
		{"it left, and is lost after all", all(ordered, is(HandoverLeft), released), all(is(HandoverLost), released), "handover.state: Forbidden"},
		{"it was lost, and left after all", all(ordered, is(HandoverLost), released), all(is(HandoverLeft), released), "handover.state: Forbidden"},
		{"the subjects go once it left", all(ordered, is(HandoverLeft), released), empty, ""},
		{"no epoch after it", all(ordered, is(HandoverLeft), released), next, "handover: Forbidden"},
		{"no epoch after it was lost", all(ordered, is(HandoverLost), frozen), next, "handover: Forbidden"},
		{"an epoch after it stayed", all(ordered, is(HandoverStayed), released), next, ""},
		{"the same attempt again", all(ordered, is(HandoverStayed)), is(HandoverSending), "handover.attemptID: Forbidden"},
		{"the next attempt", all(ordered, is(HandoverStayed, as("a0"))), is(HandoverSending), ""},
	} {
		t.Run(tt.name, func(t *testing.T) { handover(t, validCopy(), tt.old, tt.now, tt.want) })
	}

	receiving := func() *MachineInstance {
		i := validCopy()
		prepared(i)
		is(HandoverReceiving, to(""))(i)
		return i
	}
	for _, tt := range []struct {
		name     string
		old, now func(*MachineInstance)
		want     string
	}{
		{"the target is prepared", nothing, is(HandoverReceiving), ""},
		{"at another endpoint", is(HandoverReceiving), is(HandoverReceiving, to("tcp:y")), "handover.endpoint: Forbidden"},
		{"it takes over", is(HandoverReceiving), is(HandoverTookOver), ""},
		{"it has no guest", is(HandoverReceiving), is(HandoverNoGuest), ""},
		{"it takes over all the same", is(HandoverNoGuest), is(HandoverTookOver), ""},
		{"it finds a guest again", is(HandoverNoGuest), is(HandoverReceiving), "handover.state: Forbidden"},
		{"it ends the epoch", nothing, released, "handover.state: Forbidden"},
		{"no subject goes", nothing, empty, "handover: Forbidden"},
		{"no subject goes without a guest", is(HandoverNoGuest), empty, "handover: Forbidden"},
		{"they go with the assignment", all(is(HandoverNoGuest), deleted), empty, ""},
		{"its lost host is not cut off while it may take over", is(HandoverNoGuest), frozen, "handover.state: Forbidden"},
		{"nor by a phase before Active, which never comes back", is(HandoverNoGuest), all(preparing, frozen), "status.delegation.phase: Forbidden"},
		{"its lost host is cut off as the assignment is deleted", all(is(HandoverNoGuest), deleted), frozen, ""},
		{"its lost host is cut off as the delegation is revoked", all(is(HandoverNoGuest), revoking), frozen, ""},
		{"not while it still expects the guest", revoking, frozen, "handover.state: Forbidden"},
		{"it is never released without a guest", all(is(HandoverNoGuest), revoking), released, "handover.state: Forbidden"},
		{"no epoch follows its end", all(is(HandoverNoGuest), revoking, frozen), next, "handover: Forbidden"},
		{"no epoch follows", is(HandoverNoGuest), next, "handover: Forbidden"},
		{"an epoch follows once it took over", all(is(HandoverTookOver), released), next, ""},
		{"which forgets it", all(is(HandoverTookOver), released), all(next, func(i *MachineInstance) { i.Status.Execution.Handover = nil }), "handover: Forbidden"},
		{"it never gives it back", is(HandoverTookOver), is(HandoverNoGuest), "handover.state: Forbidden"},
		{"it sends it on", all(is(HandoverTookOver, as("a0")), func(i *MachineInstance) {
			i.Spec.Migration.TargetEndpoint, i.Spec.Migration.AttemptID = "tcp:x", "a1"
		}), is(HandoverSending), ""},
	} {
		t.Run("target: "+tt.name, func(t *testing.T) { handover(t, receiving(), tt.old, tt.now, tt.want) })
	}

	first := receiving()
	first.Status.Execution.Epoch, first.Status.Execution.Subjects = 8, subjects(4)
	old := first.DeepCopy()
	old.Status.Execution = nil
	wantErrs(t, first.ValidateUpdate(context.Background(), old))
	early := first.DeepCopy()
	preparing(early)
	before := old.DeepCopy()
	preparing(before)
	wantErrs(t, early.ValidateUpdate(context.Background(), before), "status.execution.epoch: Forbidden")
	first.Status.Execution.Handover = nil
	wantErrs(t, first.ValidateUpdate(context.Background(), old), "handover: Invalid")

	reported := validAssignment()
	is(HandoverLeft)(reported)
	wantErrs(t, reported.Validate(context.Background()))
	is("Gone")(reported)
	wantErrs(t, reported.Validate(context.Background()), "handover.state: Unsupported")
	is(HandoverReceiving)(reported)
	wantErrs(t, reported.Validate(context.Background()), "handover.state: Forbidden")
}

func handover(t *testing.T, i *MachineInstance, before, change func(*MachineInstance), want string) {
	t.Helper()
	before(i)
	now := i.DeepCopy()
	change(now)
	errs := now.ValidateUpdate(context.Background(), i)
	if want == "" {
		wantErrs(t, errs)
	} else if !slices.ContainsFunc(errs, func(e *field.Error) bool { return strings.Contains(e.Error(), want) }) {
		t.Errorf("want an error containing %q, got %v", want, errs)
	}
}
