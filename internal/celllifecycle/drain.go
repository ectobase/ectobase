// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
)

const (
	// drainManager is the field manager that powers an execution off for a
	// drain. The time of its write is when the stop began, which has to be
	// known after a restart too.
	drainManager = "ectobase-cell-lifecycle-drain"
	// drainPoll is when a drain is looked at again that waits for another
	// Machine to leave the host, or for a host to go to.
	drainPoll = 5 * time.Second
)

// move is where the drain of an execution's host stands.
type move struct {
	off   bool              // the VM is to be off
	leave bool              // it is: the epoch can be left
	why   *metav1.Condition // what it waits for, if that has a name
	after time.Duration     // look again
}

// drain says what the drain of x's host asks for now. The VM stops first, so
// that its guest can end in order, and is given a time for it. The Fence that
// follows, not the stop, is what excludes it from its volumes. Before the stop
// everything the next epoch needs has to be there; until the freeze the drain
// can be taken back, and the VM is powered on again.
func (r *Reconciler) drain(ctx context.Context, s *state, x *runtimev1alpha1.MachineInstance) (move, error) {
	c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonDrain || x.Spec.HostRef == nil ||
		!x.DeletionTimestamp.IsZero() || s.lastEpoch() || s.phase() != runtimev1alpha1.DelegationPhaseActive {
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
	left := time.Until(stopBegan(x, c.LastTransitionTime.Time).Add(r.stopTimeout()))
	if x.Status.State == runtimev1alpha1.InstanceStateStopped || left <= 0 {
		return move{off: true, leave: true}, nil
	}
	return move{off: true, after: left}, nil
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
			return "", fmt.Errorf("listing the executions: %w", err)
		}
		for i := range all.Items {
			o := &all.Items[i]
			if o.UID == x.UID || o.Spec.Role != runtimev1alpha1.RoleExecution || !o.DeletionTimestamp.IsZero() {
				continue
			}
			moves := stops(o) != nil && o.Spec.HostRef != nil && o.Spec.HostRef.Name == x.Spec.HostRef.Name
			if !moves && !started(o) {
				f := &runtimev1alpha1.Fence{}
				err := c.Get(ctx, client.ObjectKey{Namespace: o.Namespace, Name: fmt.Sprintf("%s.e%d", o.Spec.MachineRef.Name, o.Spec.Epoch-1)}, f)
				if client.IgnoreNotFound(err) != nil {
					return "", fmt.Errorf("reading the fence before %s/%s: %w", o.Namespace, o.Name, err)
				}
				moves = err == nil && f.Spec.Reason == runtimev1alpha1.FenceReasonMigration
			}
			if moves {
				return "the move of " + o.Namespace + "/" + o.Name, nil
			}
		}
	}
	return "", nil
}

// started: x's host has it, and runs its VM if that is to run.
func started(x *runtimev1alpha1.MachineInstance) bool {
	return x.Spec.HostRef != nil && (x.Spec.Power == runtimev1alpha1.PowerOff || x.Status.State != "" && x.Status.State != runtimev1alpha1.InstanceStatePending)
}

// stops is the entry of the write that powered x off for a drain, nil if it
// was not.
func stops(x *runtimev1alpha1.MachineInstance) *metav1.ManagedFieldsEntry {
	if x.Spec.Power != runtimev1alpha1.PowerOff {
		return nil
	}
	for i := range x.ManagedFields {
		if m := &x.ManagedFields[i]; m.Manager == drainManager && m.FieldsV1 != nil && strings.Contains(m.FieldsV1.GetRawString(), `"f:power"`) {
			return m
		}
	}
	return nil
}

// stopBegan is when x was powered off for the drain asked for at asked. A
// Machine that was off before needed no stop.
func stopBegan(x *runtimev1alpha1.MachineInstance, asked time.Time) time.Time {
	if m := stops(x); m != nil && m.Time != nil {
		return m.Time.Time
	}
	return asked
}

// defaultStopTimeout is how long a drain waits for a VM to stop, unless
// configured otherwise.
const defaultStopTimeout = 2 * time.Minute

func (r *Reconciler) stopTimeout() time.Duration {
	if r.StopTimeout > 0 {
		return r.StopTimeout
	}
	return defaultStopTimeout
}
