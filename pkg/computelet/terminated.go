// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// RecoveryFieldManager is the field manager under which the computelet asks
// central to recover an instance whose machine terminated: its
// RecoveryRequested condition. A manager of its own keeps the computelet's
// status applies (FieldManager), which leave the condition out, from
// removing it; the hostwatch's request for a lost host takes it over.
const RecoveryFieldManager = "ectobase-computelet-recovery"

// Terminated reports whether machine, inst's machine as observed, is a VM
// that died while it should run, so that the pool asks central to recover
// it (terminated-recovery spec §1): the machine is TERMINATED, while inst is
// Active or an execution, powered on and not awaiting its promotion; the
// machine is held ACTIVE at inst's epoch; and its guest did not leave in a live
// migration, nor may it have (MigrationHolds).
func Terminated(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	return machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED && inst.Spec.Power != runtimev1alpha1.PowerOff &&
		runsAt(inst, machine) && !MigrationHolds(inst, machine)
}

// Unanswered reports whether machine ended, but its host cannot say, or not yet, whether
// the guest had left in the live migration that inst was in. If it stays so, nobody ever
// will, and the live migration has failed. That is asked for also if inst is to be off: the
// target keeps its place, and the drain waits, until the migration is over. Whether the
// Machine starts anew then is not for this host to say (see its RecoveryRequested). A
// machine that is known to have migrated away is not meant: its guest is on the target.
func Unanswered(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	switch machine.GetState() {
	case machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED, machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:
		return runsAt(inst, machine) && MigrationHolds(inst, machine) && !MigratedAway(inst, machine)
	}
	return false
}

// runsAt: machine is the one by which inst runs its Machine, held ACTIVE at its epoch.
func runsAt(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	return holdsActive(inst) && !NeedsPromote(inst) &&
		machine.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && machine.GetRef().GetEpoch() == inst.Spec.Epoch
}

// unansweredMessage is what a recovery request says of a source that is Unanswered.
const unansweredMessage = "; nobody can say whether its guest left in the live migration that was under way"

// terminations times, by the local clock, since when each instance's
// machine has been seen Terminated. Its zero value is ready to use.
type terminations struct {
	mu    sync.Mutex
	since map[types.UID]time.Time
}

// observe records whether uid's machine is seen terminated at now, and
// returns since when it has been; the zero time when it is not, which
// forgets it: a machine that leaves TERMINATED starts over.
func (t *terminations) observe(uid types.UID, terminated bool, now time.Time) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !terminated {
		delete(t.since, uid)
		return time.Time{}
	}
	if since, ok := t.since[uid]; ok {
		return since
	}
	if t.since == nil {
		t.since = map[types.UID]time.Time{}
	}
	t.since[uid] = now
	return now
}

// forget drops uid, an instance released.
func (t *terminations) forget(uid types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.since, uid)
}

// RecoveryRequest returns the apply, under RecoveryFieldManager, that asks
// central to recover inst, whose machine on host stayed terminated longer
// than grace: RecoveryRequested=True/Terminated, stamped with inst's
// generation so the broker reflects it, and guarded by inst's UID. It
// returns nil when inst shows RecoveryRequested=True for another reason, at
// whatever generation (a lost host's request stands: that host is cut
// off, while the epoch of a terminated machine is released), or with reason
// Terminated at its generation already.
func RecoveryRequest(inst *runtimev1alpha1.MachineInstance, host string, grace time.Duration, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil &&
		c.Status == metav1.ConditionTrue && (c.Reason != runtimev1alpha1.ReasonTerminated || c.ObservedGeneration == inst.Generation) {
		return nil
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).
			WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonTerminated).
			WithMessage(fmt.Sprintf("the machine terminated on host %s and stayed TERMINATED for longer than %s", host, grace)).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(now)))
}

// BindingChangedRequest returns the apply, under RecoveryFieldManager, that
// asks central to recover inst, whose host answered another binding for an
// interface than the one it wrote at the epoch (see Rebound; message says
// which): RecoveryRequested=True/BindingChanged, stamped with inst's
// generation, guarded by inst's UID. Central fences and advances it as a
// Terminated machine: its host is alive. It returns nil when inst shows
// RecoveryRequested=True for another reason, at whatever generation (that
// request stands), or with reason BindingChanged at its generation already.
func BindingChangedRequest(inst *runtimev1alpha1.MachineInstance, message string, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil &&
		c.Status == metav1.ConditionTrue && (c.Reason != runtimev1alpha1.ReasonBindingChanged || c.ObservedGeneration == inst.Generation) {
		return nil
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).
			WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonBindingChanged).
			WithMessage(message).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(now)))
}

// ExecutionStateLostMessage begins the message of the recovery request of a
// target whose execution state was lost before its promotion (see
// ExecutionLostRequest). Its reason stays Terminated, which central
// recovers as a machine that terminated.
const ExecutionStateLostMessage = "ExecutionStateLost"

// ExecutionLostRequest returns the apply, under RecoveryFieldManager, that asks
// central to replace inst, a target that is never promoted:
// RecoveryRequested=True with reason, Terminated (message then begins with
// ExecutionStateLostMessage) or MemoryDropped, at once (it is definite: no
// grace), stamped with inst's generation and guarded by its UID. It returns nil
// as RecoveryRequest does.
func ExecutionLostRequest(inst *runtimev1alpha1.MachineInstance, reason, message string, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested); c != nil &&
		c.Status == metav1.ConditionTrue && (c.Reason != reason || c.ObservedGeneration == inst.Generation) {
		return nil
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).
			WithStatus(metav1.ConditionTrue).
			WithReason(reason).
			WithMessage(message).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(now)))
}
