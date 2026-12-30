// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package guestactivation carries a host's observations of guest drivers.
package guestactivation

import (
	"context"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// Publish writes only the observation, after the fields the controller
// needs. An older API server can refuse the new field. A concurrent change
// can make it stale. Neither should hold up the VM.
func Publish(ctx context.Context, w client.SubResourceWriter, inst *runtimev1alpha1.MachineInstance, rv string, report *runtimev1alpha1.InstanceGuestActivation) {
	if rv == "" || inst.Status.GuestActivationPending == report || apiequality.Semantic.DeepEqual(inst.Status.GuestActivationPending, report) {
		return
	}
	status := runtimeac.MachineInstanceStatus()
	if report != nil {
		pending := runtimeac.InstanceGuestActivation().WithObservedGeneration(report.ObservedGeneration).
			WithExecutionEpoch(report.ExecutionEpoch).WithObservedAt(report.ObservedAt)
		for _, v := range report.Volumes {
			pending.WithVolumes(runtimeac.GuestDevice().WithName(v.Name).WithGrantUID(v.GrantUID).WithEpoch(v.Epoch))
		}
		for _, i := range report.Interfaces {
			pending.WithInterfaces(runtimeac.GuestDevice().WithName(i.Name).WithGrantUID(i.GrantUID).WithEpoch(i.Epoch))
		}
		status.WithGuestActivationPending(pending)
	}
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithResourceVersion(rv).WithStatus(status)
	Apply(ctx, w, inst, obj)
}

// Apply keeps a rejected observation independent of a status update
// the VM needs. A later pass may have a better view of the guest.
func Apply(ctx context.Context, w client.SubResourceWriter, owner client.Object, obj runtime.ApplyConfiguration) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := w.Apply(ctx, obj, client.FieldOwner("ectobase-guest-activation")); err != nil {
		log.FromContext(ctx).V(1).Info("could not update guest driver observations", "object", client.ObjectKeyFromObject(owner))
	}
}

// Fresh limits how long a report can be shown if a writer disappears or
// can no longer clear it. A reader never renews the host's timestamp.
func Fresh(observed, now time.Time) bool {
	age := now.Sub(observed)
	return !observed.IsZero() && age >= 0 && age < 5*time.Minute
}

// CanReport rules out a stop or a transfer of the guest.
func CanReport(inst *runtimev1alpha1.MachineInstance) bool {
	if inst == nil || !inst.DeletionTimestamp.IsZero() || inst.Spec.Power == runtimev1alpha1.PowerOff ||
		inst.Spec.Migration != nil && inst.Spec.Migration.TargetEndpoint != "" {
		return false
	}
	if x := inst.Status.Execution; x != nil {
		if x.Release != nil || x.Migration != nil || x.FenceReason != "" {
			return false
		}
		if h := x.Handover; h != nil && h.State != runtimev1alpha1.HandoverStayed && h.State != runtimev1alpha1.HandoverTookOver {
			return false
		}
	}
	return true
}

// Confirmed reports whether the condition holds for this spec.
func Confirmed(inst *runtimev1alpha1.MachineInstance, kind string) bool {
	c := meta.FindStatusCondition(inst.Status.Conditions, kind)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == inst.Generation
}

// OwnsExecution checks that the Machine still has the run the host saw.
// A move can replace the execution without changing the generation.
// The old execution can still be shown as the next range starts.
func OwnsExecution(m *computev1alpha1.Machine, epoch int64) bool {
	who := m.Status.Responsible
	if who == nil || who.Name == "" || who.Name == "central" || who.MovingTo != "" ||
		who.SinceEpoch <= m.Status.Epoch || who.SinceEpoch > epoch {
		return false
	}
	return m.Generation > 0 && m.DeletionTimestamp.IsZero() && m.Spec.Power != computev1alpha1.PowerOff &&
		!computev1alpha1.MigrationActive(m.Status.Migration) &&
		m.Status.Epoch > 0 && m.Status.ExecutionEpoch == epoch && epoch > m.Status.Epoch && epoch <= m.Status.DelegatedUpToEpoch
}
