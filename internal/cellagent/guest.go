// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

import (
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/guestactivation"
)

// guestReport only reflects what this execution says now. Never carry
// an old report over to the next execution or give it a new timestamp.
func guestReport(central, copied, runs *runtimev1alpha1.MachineInstance) *runtimev1alpha1.InstanceGuestActivation {
	if runs == nil || runs.Status.GuestActivationPending == nil {
		return nil
	}
	p := runs.Status.GuestActivationPending
	if !guestactivation.Fresh(p.ObservedAt.Time, time.Now()) || !guestactivation.CanReport(central) || !guestactivation.CanReport(copied) ||
		!guestactivation.CanReport(runs) || !currentGuest(central, copied, runs) {
		return nil
	}
	if p.ObservedGeneration != runs.Generation || p.ExecutionEpoch != runs.Spec.Epoch ||
		!recordedDevices(copied.Status.Execution.Subjects, runs, p) {
		return nil
	}
	out := p.DeepCopy()
	out.ObservedGeneration = central.Generation
	return out
}

func currentGuest(central, copied, runs *runtimev1alpha1.MachineInstance) bool {
	ref := runs.Spec.AssignmentRef
	if ref == nil || ref.Name != central.Name || ref.UID != central.UID || !metav1.IsControlledBy(runs, copied) {
		return false
	}
	if phaseOf(central) != runtimev1alpha1.DelegationPhaseActive || phaseOf(copied) != runtimev1alpha1.DelegationPhaseActive ||
		runs.Spec.Role != runtimev1alpha1.RoleExecution || runs.Status.State != runtimev1alpha1.InstanceStateRunning ||
		runs.Spec.MachineRef != central.Spec.MachineRef || copied.Spec.MachineRef != central.Spec.MachineRef {
		return false
	}
	// A copy may have just been updated. Its prior spec is all we saw.
	if !slices.Equal(central.Spec.Volumes, copied.Spec.Volumes) || !slices.Equal(central.Spec.Interfaces, copied.Spec.Interfaces) {
		return false
	}
	e := copied.Status.Execution
	if e == nil || e.Epoch != runs.Spec.Epoch || e.HostRef == nil || runs.Spec.HostRef == nil || *e.HostRef != *runs.Spec.HostRef || runs.Status.Host != e.HostRef.Name {
		return false
	}
	if old := central.Status.Execution; old != nil && (old.Epoch > e.Epoch ||
		old.Epoch == e.Epoch && old.HostRef != nil && *old.HostRef != *e.HostRef) {
		return false
	}
	return guestactivation.Confirmed(runs, runtimev1alpha1.ConditionReady)
}

// The cell's record names disks by volume UID and interfaces by name.
// Each has its own epoch, which need not equal the execution's.
func recordedDevices(subjects *runtimev1alpha1.DelegatedSubjects, runs *runtimev1alpha1.MachineInstance, p *runtimev1alpha1.InstanceGuestActivation) bool {
	if subjects == nil {
		return false
	}
	for _, d := range p.Volumes {
		i := slices.IndexFunc(runs.Status.Volumes, func(v runtimev1alpha1.InstanceVolumeStatus) bool {
			return v.Name == d.Name && v.Epoch == d.Epoch && v.Attached
		})
		if i < 0 || !slices.ContainsFunc(runs.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.Name == d.Name }) ||
			!slices.ContainsFunc(subjects.Volumes, func(v runtimev1alpha1.FenceVolume) bool {
				return v.VolumeUID == runs.Status.Volumes[i].VolumeUID && v.UpToEpoch == d.Epoch
			}) {
			return false
		}
	}
	for _, d := range p.Interfaces {
		if !slices.ContainsFunc(runs.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return i.Name == d.Name }) ||
			!slices.ContainsFunc(subjects.Plugins, func(n runtimev1alpha1.FenceNetworkPlugin) bool {
				return slices.Contains(n.Interfaces, runtimev1alpha1.FenceInterface{Name: d.Name, UpToEpoch: d.Epoch})
			}) {
			return false
		}
	}
	return true
}
