// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// reflectedConditions are the pool copy's conditions the broker reflects to
// central: its host scheduler's and poollet's, and the hostwatch's request
// to recover the instance from a lost host.
var reflectedConditions = []string{
	runtimev1alpha1.ConditionHostScheduled,
	runtimev1alpha1.ConditionReady,
	runtimev1alpha1.ConditionRecoveryRequested,
}

// CentralStatus returns the status the broker owns on a central instance, all
// in one apply, so Delivered and the reflection are written together and
// central never shows one updated without the other. Every field the broker
// owns is in every apply, the last value kept where nothing newer is known.
// That status is:
//   - Delivered
//   - what the instance's pool copy reports: its host, its state, and its
//     HostScheduled, Ready and RecoveryRequested conditions
//
// copied is the pool copy as of its latest generation, or nil while it is not
// known; the last reflection is then kept. A copy's condition is reflected
// only while it is current for the copy (its observedGeneration is the copy's
// generation), and it then carries central's generation. A stale condition
// keeps central's last reflection, observedGeneration and all, so a spec
// change central just made is never reported as observed.
//
// The broker owns these fields, so a condition the apply leaves out is
// removed from central. The apply is therefore guarded by central's
// resourceVersion: what it carries over from central must be what central
// shows (see Reconciler.setStatus).
//
// It returns nil when central already shows exactly that. now is the
// transition time of a Delivered condition central does not show as True yet.
func CentralStatus(central, copied *runtimev1alpha1.MachineInstance, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	delivered := metav1.Condition{
		Type:               runtimev1alpha1.ConditionDelivered,
		Status:             metav1.ConditionTrue,
		Reason:             runtimev1alpha1.ReasonDelivered,
		Message:            "delivered to its pool cluster",
		ObservedGeneration: central.Generation,
		LastTransitionTime: now,
	}
	if c := meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionDelivered); c != nil && c.Status == metav1.ConditionTrue {
		delivered.LastTransitionTime = c.LastTransitionTime
	}
	conditions := []metav1.Condition{delivered}

	host, state := central.Status.Host, central.Status.State
	if copied != nil {
		host, state = copied.Status.Host, copied.Status.State
	}
	for _, t := range reflectedConditions {
		c := meta.FindStatusCondition(central.Status.Conditions, t)
		if copied != nil {
			if pc := meta.FindStatusCondition(copied.Status.Conditions, t); pc != nil && pc.ObservedGeneration == copied.Generation {
				reflected := *pc
				reflected.ObservedGeneration = central.Generation
				c = &reflected
			}
		}
		if c != nil {
			conditions = append(conditions, *c)
		}
	}

	if host == central.Status.Host && state == central.Status.State && shows(central.Status.Conditions, conditions) {
		return nil
	}
	// Host and state are written even when empty, so a cleared host is
	// written as cleared.
	status := runtimeac.MachineInstanceStatus().WithHost(host).WithState(state)
	for _, c := range conditions {
		status.WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime))
	}
	obj := runtimeac.MachineInstance(central.Name, central.Namespace).
		WithUID(central.UID).
		WithStatus(status)
	if central.ResourceVersion != "" {
		// The conditions central shows are carried over, so the apply only
		// holds while central still shows them.
		obj.WithResourceVersion(central.ResourceVersion)
	}
	return obj
}

// shows reports whether have holds every condition in want, field for field.
func shows(have, want []metav1.Condition) bool {
	for _, w := range want {
		h := meta.FindStatusCondition(have, w.Type)
		if h == nil || h.Status != w.Status || h.Reason != w.Reason || h.Message != w.Message ||
			h.ObservedGeneration != w.ObservedGeneration || !h.LastTransitionTime.Equal(&w.LastTransitionTime) {
			return false
		}
	}
	return true
}

// reflectedCopy returns the pool copy whose status CentralStatus may reflect,
// given copied, the copy as read before sync, and applied, sync's apply of
// it as the apiserver returned it. The copy is judged at the generation the
// apply left it at, so a condition computed before a spec change is stale.
//
// It returns nil, which keeps central's last reflection, when there is
// nothing to reflect: on a first delivery, or when the copy was deleted and
// re-created between the read and the apply. The apply's UID is then not the
// one read, and the new copy reports nothing yet.
func reflectedCopy(copied *runtimev1alpha1.MachineInstance, applied *runtimeac.MachineInstanceApplyConfiguration) *runtimev1alpha1.MachineInstance {
	if copied == nil || applied.UID == nil || *applied.UID != copied.UID {
		return nil
	}
	copied = copied.DeepCopy()
	if applied.Generation != nil {
		copied.Generation = *applied.Generation
	}
	return copied
}
