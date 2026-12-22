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
// Active, powered on and not awaiting its promotion; the machine is held
// ACTIVE at inst's epoch; and no migration is in progress on it: inst has no
// target endpoint, handed or withdrawn, and no migration holds the machine
// (MigrationHolds), as one always holds a source that migrated away.
func Terminated(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	return machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED &&
		inst.Spec.Role == runtimev1alpha1.RoleActive && inst.Spec.Power != runtimev1alpha1.PowerOff && !NeedsPromote(inst) &&
		machine.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE && machine.GetRef().GetEpoch() == inst.Spec.Epoch &&
		TargetEndpoint(inst) == "" && !MigrationHolds(inst, machine)
}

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
// whatever generation (a lost host's request stands: its Fence fences the
// host's addresses, a Terminated one does not), or with reason Terminated
// at its generation already.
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

// BindingChangedRequest returns the apply, under RecoveryFieldManager, that asks
// central to recover inst, whose host reported another node or mac for an
// interface than the binding it wrote at the epoch (see Rebound; message
// says which): RecoveryRequested=True/BindingChanged, stamped with inst's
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

// ExecutionLostRequest returns the apply, under RecoveryFieldManager, that
// asks central to recover inst, a promoted target whose execution state its
// host on host reports lost (detail says how): RecoveryRequested=True/
// Terminated with a message that begins with ExecutionStateLostMessage, at
// once (the loss is definite: no grace), stamped with inst's generation and
// guarded by its UID. It returns nil as RecoveryRequest does.
func ExecutionLostRequest(inst *runtimev1alpha1.MachineInstance, host, detail string, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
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
			WithMessage(fmt.Sprintf("%s: the machine's execution state is lost on host %s before its promotion: %s", ExecutionStateLostMessage, host, detail)).
			WithObservedGeneration(inst.Generation).
			WithLastTransitionTime(now)))
}
