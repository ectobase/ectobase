// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

// drainPoll is when a drain is looked at again that waits for another Machine
// to leave the host, or for a host to go to.
const drainPoll = 5 * time.Second

// move is where the drain of an execution's host stands.
type move struct {
	off   bool              // the VM is to be off
	leave bool              // it is: the epoch can be left
	why   *metav1.Condition // what it waits for, if that has a name
	after time.Duration     // look again
}

// drains: the host of x is drained, and x is to leave it.
func drains(s *state, x *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonDrain && x.Spec.HostRef != nil &&
		x.DeletionTimestamp.IsZero() && !s.lastEpoch() && s.phase() == runtimev1alpha1.DelegationPhaseActive
}

// drain says what the drain of x's host asks for now. The VM stops first, so
// that its guest can end in order. No time ends that wait: a host whose guests
// do not stop is an operator's to look at. Before the stop everything the next
// epoch needs has to be there; until the release the drain can be taken back, and
// the VM is powered on again.
func (r *Reconciler) drain(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (move, error) {
	if !drains(s, x) {
		return move{}, nil
	}
	if _, missing := s.next(); missing != "" {
		return move{why: waiting(runtimev1alpha1.ReasonWaitingForGrants, "epoch %d is to move off host %s, and the next one waits for the grant %s",
			x.Spec.Epoch, x.Spec.HostRef.Name, missing)}, nil
	}
	if x.Spec.Power != runtimev1alpha1.PowerOff {
		wait, err := r.queue(ctx, x)
		if err != nil || wait != "" {
			ctrl.LoggerFrom(ctx).V(1).Info("a drain waits", "for", wait)
			return move{after: drainPoll}, err
		}
		return move{off: true}, nil
	}
	if instance.GuestStopped(x) {
		return move{off: true, leave: true}, nil
	}
	return move{off: true, why: waiting(runtimev1alpha1.ReasonStopping, "epoch %d is to move off host %s once its guest has stopped%s",
		x.Spec.Epoch, x.Spec.HostRef.Name, s.wayOut())}, nil
}

// queue says what the stop of x waits for, "" if nothing: a host to go to, or
// another Machine that is on its way. They move one by one, and each has to
// have started where it went before the next one stops, so that a cell without
// room keeps the others running. This only sets the pace: two that stop at
// once do no harm. The cache is asked first, as many may wait for long.
func (r *Reconciler) queue(ctx context.Context, x *runtimev1alpha1.MachineInstance) (string, error) {
	for _, c := range []client.Reader{r.Client, r.APIReader} {
		hosts := &runtimev1alpha1.HostList{}
		if err := c.List(ctx, hosts); err != nil {
			return "", fmt.Errorf("listing the hosts: %w", err)
		}
		other, lost := false, 0
		for i := range hosts.Items {
			h := &hosts.Items[i]
			if hosteligibility.Lost(h) {
				lost++
			} else {
				other = other || h.Name != x.Spec.HostRef.Name && !h.Spec.Drain
			}
		}
		if !other || massLoss(lost, len(hosts.Items)) {
			return "a host to go to", nil
		}
		all := &runtimev1alpha1.MachineInstanceList{}
		if err := c.List(ctx, all); err != nil {
			return "", fmt.Errorf("listing the instances: %w", err)
		}
		executions := map[client.ObjectKey]*runtimev1alpha1.MachineInstance{}
		for i := range all.Items {
			if o := &all.Items[i]; o.Spec.Role == runtimev1alpha1.RoleExecution {
				executions[client.ObjectKeyFromObject(o)] = o
			}
		}
		for i := range all.Items {
			a := &all.Items[i]
			if a.Spec.Role != runtimev1alpha1.RoleAssignment || a.Status.Execution == nil || a.Namespace == x.Namespace && a.Name == x.Spec.AssignmentRef.Name {
				continue
			}
			if moves(a, executions[client.ObjectKey{Namespace: a.Namespace, Name: fmt.Sprintf("%s.e%d", a.Spec.MachineRef.Name, a.Status.Execution.Epoch)}], x.Spec.HostRef) {
				return "the move of " + a.Namespace + "/" + a.Spec.MachineRef.Name, nil
			}
		}
	}
	return "", nil
}

// moves: the Machine of assignment a is on its way off a drained host. o is its
// current execution, nil if there is none. It is stopping on from, or its epoch
// there is released, or its next one has not started yet, wherever it came from. A
// host that does not let go holds up nothing but its own drain.
func moves(a, o *runtimev1alpha1.MachineInstance, from *runtimev1alpha1.HostReference) bool {
	e := a.Status.Execution
	switch {
	case !a.DeletionTimestamp.IsZero():
		return false
	case e.Release != nil:
		return e.Release.Reason == runtimev1alpha1.ExecutionMigration && (o == nil || o.Spec.HostRef == nil || o.Spec.HostRef.SameHost(*from))
	case e.Previous != nil && e.Previous.Reason == runtimev1alpha1.ExecutionMigration && (o == nil || !started(o)):
		return true
	}
	return o != nil && o.Spec.HostRef != nil && o.Spec.HostRef.SameHost(*from) &&
		o.Spec.Power == runtimev1alpha1.PowerOff && a.Spec.Power != runtimev1alpha1.PowerOff
}

// started: x's host has it, and runs its VM if that is to run.
func started(x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.HostRef != nil && (x.Spec.Power == runtimev1alpha1.PowerOff || x.Status.State != "" && x.Status.State != runtimev1alpha1.InstanceStatePending)
}
