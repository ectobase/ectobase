// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// ReadyFor is an instance's Ready condition for a machine observed in state:
// True once the state matches the desired power (Running for On, Stopped for Off).
func ReadyFor(power runtimev1alpha1.Power, state runtimev1alpha1.InstanceState) metav1.Condition {
	want := runtimev1alpha1.InstanceStateRunning
	if power == runtimev1alpha1.PowerOff {
		want = runtimev1alpha1.InstanceStateStopped
	}
	if state == want {
		return metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
			Reason: runtimev1alpha1.ReasonReady, Message: fmt.Sprintf("machine is %s", state)}
	}
	return metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: runtimev1alpha1.ReasonPending, Message: fmt.Sprintf("machine is %s, want %s", state, want)}
}

// StandsStill reports whether m is a machine of its own host whose guest exists
// and does not run: the source of a migration that failed (ERI
// MACHINE_STATE_PAUSED). It is no received target, which is PAUSED too: nothing
// promotes it, and its host gets it to run again.
func StandsStill(m *machinev1alpha1.Machine) bool {
	switch m.GetReceive().GetState() {
	case machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_RECEIVED_PAUSED,
		machinev1alpha1.MigrationReceiveState_MIGRATION_RECEIVE_STATE_PROMOTING:
		return false
	}
	return m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_PAUSED && m.GetMode() == corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
}

// pausedReady is the Ready condition of an instance whose machine StandsStill,
// with what the runtime says of the migration that left it so.
func pausedReady(m *machinev1alpha1.Machine) metav1.Condition {
	msg := "the machine's guest stands still since a live migration failed; its host gets it to run again when it can"
	if why := m.GetMigration().GetMessage(); why != "" {
		msg += ": " + why
	}
	return metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPaused, Message: msg}
}

// HostReady is a Host's Ready condition after an endpoint check that returned err.
func HostReady(err error) metav1.Condition {
	if err != nil {
		return metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonEndpointsUnavailable, Message: err.Error()}
	}
	return metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonReady, Message: "every ERI endpoint passed its probe and contract check"}
}

// InstanceStatus returns the status the computelet owns on inst: its host, its
// state, its volumes, and its Ready condition, all in one apply. Every owned field is set
// explicitly, empty ones included, so each apply states the whole status the
// computelet owns.
//
// Ready is stamped with inst's generation. It keeps its lastTransitionTime
// unless its status flips, in which case it becomes now. InstanceStatus
// returns nil when inst already shows exactly that.
func InstanceStatus(inst *runtimev1alpha1.MachineInstance, host string, state runtimev1alpha1.InstanceState, volumes []runtimev1alpha1.InstanceVolumeStatus, ready metav1.Condition, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	ready.Type = runtimev1alpha1.ConditionReady
	ready.ObservedGeneration = inst.Generation
	ready.LastTransitionTime = now
	if prev := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady); prev != nil && prev.Status == ready.Status {
		ready.LastTransitionTime = prev.LastTransitionTime
		if prev.Reason == ready.Reason && prev.Message == ready.Message && prev.ObservedGeneration == ready.ObservedGeneration &&
			inst.Status.Host == host && inst.Status.State == state && slices.Equal(inst.Status.Volumes, volumes) {
			return nil
		}
	}
	status := runtimeac.MachineInstanceStatus().
		WithHost(host).
		WithState(state).
		WithConditions(metav1ac.Condition().
			WithType(ready.Type).
			WithStatus(ready.Status).
			WithReason(ready.Reason).
			WithMessage(ready.Message).
			WithObservedGeneration(ready.ObservedGeneration).
			WithLastTransitionTime(ready.LastTransitionTime))
	for _, v := range volumes {
		status.WithVolumes(runtimeac.InstanceVolumeStatus().WithName(v.Name).WithVolumeUID(v.VolumeUID).WithEpoch(v.Epoch).
			WithAttached(v.Attached).WithMessage(v.Message))
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(status)
}

// Held reports whether an earlier outcome stops the computelet from calling ERI
// for inst: it was superseded, or found invalid at its current generation.
func Held(inst *runtimev1alpha1.MachineInstance) bool {
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
	if c == nil || c.Status != metav1.ConditionFalse {
		return false
	}
	switch c.Reason {
	case runtimev1alpha1.ReasonSuperseded:
		return true
	case runtimev1alpha1.ReasonInvalid:
		return c.ObservedGeneration == inst.Generation
	default:
		return false
	}
}

// Rejected reports whether inst's computelet rejected it, its host unable to
// fit its machine: Ready=False/NoFit as reported by the host it is bound to
// (status.host is spec.hostRef's). The computelet then only finishes releasing
// what it acquired for it, and its host scheduler binds it to another host.
// It holds at whatever generation: the copy's spec may change (a power
// toggle, the cell agent's re-apply) before the binding is taken back, and the
// rejecting host tombstoned the holders it released, so it must never acquire
// there again. Bound anew, the copy's status.host names the host that
// rejected it until its new host reports, so it is not Rejected there.
func Rejected(inst *runtimev1alpha1.MachineInstance) bool {
	if inst.Spec.HostRef == nil || inst.Status.Host == "" || inst.Status.Host != inst.Spec.HostRef.Name {
		return false
	}
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonNoFit
}

// PluginsFieldManager is the field manager under which the computelet writes
// an instance's NetworkPluginsReady condition. A manager of its own keeps
// InstanceStatus's apply, which leaves it out, from removing it, and lets
// the condition go by an apply of nothing.
const PluginsFieldManager = "ectobase-computelet-plugins"

// InterfacesFieldManager is the field manager under which the computelet writes an
// instance's InterfacesPlugged condition, by itself for the reasons of PluginsFieldManager.
const InterfacesFieldManager = "ectobase-computelet-interfaces"

// whileFalse is the status that the field manager of the condition t of inst owns, whole, for
// a condition that is there only while it is False: that condition with reason and message, or
// none if reason is "". It keeps its lastTransitionTime while inst shows it False. nil: inst
// shows exactly that already.
func whileFalse(inst *runtimev1alpha1.MachineInstance, t, reason, message string, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	prev := meta.FindStatusCondition(inst.Status.Conditions, t)
	status := runtimeac.MachineInstanceStatus()
	if reason == "" {
		if prev == nil {
			return nil
		}
	} else {
		c := metav1.Condition{Type: t, Status: metav1.ConditionFalse, Reason: reason, Message: message,
			ObservedGeneration: inst.Generation, LastTransitionTime: now}
		if prev != nil && prev.Status == c.Status {
			c.LastTransitionTime = prev.LastTransitionTime
			if prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == c.ObservedGeneration {
				return nil
			}
		}
		status.WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime))
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithStatus(status)
}

// pluginsMessage is NetworkPluginsReady's message for problems: each once,
// sorted, joined by "; ".
func pluginsMessage(problems []string) string {
	return strings.Join(slices.Compact(slices.Sorted(slices.Values(problems))), "; ")
}
