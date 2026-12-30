// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"slices"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/guestactivation"
)

// A name can be reused before the observation is cleared. Join the report
// to the same grants that project the Machine's status, never by name alone.
func guestActivation(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, grants []client.Object, now time.Time) *computev1alpha1.MachineGuestActivation {
	if a == nil || a.Status.GuestActivationPending == nil {
		return nil
	}
	p := a.Status.GuestActivationPending
	if !guestactivation.Fresh(p.ObservedAt.Time, now) || !reportsGuest(m, a, p) {
		return nil
	}
	record := RecordOf(a)
	offset := p.ExecutionEpoch - a.Spec.Epoch
	current := func(d runtimev1alpha1.GuestDevice) client.Object {
		for _, o := range grants {
			if o.GetUID() != d.GrantUID || o.GetName() != GrantName(m, a.Spec.Epoch, d.Name) || !accepted(o) {
				continue
			}
			if del := delegationOf(o); del != nil && !del.Withdrawn && d.Epoch <= del.UpToEpoch &&
				slices.ContainsFunc(record, func(s Subject) bool { return s.Of(o) }) {
				return o
			}
		}
		return nil
	}
	out := &computev1alpha1.MachineGuestActivation{ExecutionEpoch: p.ExecutionEpoch, ObservedGeneration: m.Generation, ObservedAt: p.ObservedAt}
	for _, d := range p.Volumes {
		g, ok := current(d).(*runtimev1alpha1.VolumeAttachment)
		if !ok || g.Spec.InstanceName != a.Name || g.Spec.InstanceUID != a.UID || g.Spec.Epoch+offset != d.Epoch ||
			!slices.Contains(a.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: d.Name, AttachmentName: g.Name}) || !guestDisk(m, a, g, d) {
			return nil
		}
		out.Volumes = append(out.Volumes, d.Name)
	}
	for _, d := range p.Interfaces {
		g, ok := current(d).(*runtimev1alpha1.NetworkAttachment)
		if !ok || g.Spec.InstanceName != a.Name || g.Spec.InstanceUID != a.UID || g.Spec.Epoch+offset != d.Epoch || g.Spec.Interface != d.Name ||
			!slices.Contains(a.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: d.Name, AttachmentName: g.Name}) ||
			!slices.ContainsFunc(m.Spec.Interfaces, func(i computev1alpha1.MachineInterface) bool {
				return i.Name == d.Name && i.Attachment.ClassName == g.Spec.ClassName && apiequality.Semantic.DeepEqual(backendRef(i.Attachment.Ref), g.Spec.BackendRef)
			}) {
			return nil
		}
		out.Interfaces = append(out.Interfaces, d.Name)
	}
	return out
}

func reportsGuest(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, p *runtimev1alpha1.InstanceGuestActivation) bool {
	if !guestactivation.OwnsExecution(m, p.ExecutionEpoch) || a.Spec.CellRef == nil || a.Spec.CellRef.Name != m.Status.Responsible.Name ||
		a.Spec.MachineRef.UID != m.UID || a.Spec.MachineRef.Name != m.Name ||
		a.Spec.Epoch != m.Status.Epoch || a.Spec.Role != runtimev1alpha1.RoleAssignment ||
		!guestactivation.CanReport(a) || DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseActive ||
		!guestactivation.Confirmed(a, runtimev1alpha1.ConditionDelivered) || !guestactivation.Confirmed(a, runtimev1alpha1.ConditionReady) {
		return false
	}
	x := a.Status.Execution
	if x == nil || x.HostRef == nil || x.HostRef.Name != a.Status.Host || a.Status.HostRef == nil || *x.HostRef != *a.Status.HostRef ||
		a.Status.State != runtimev1alpha1.InstanceStateRunning {
		return false
	}
	return p.ObservedGeneration == a.Generation && x.Epoch == p.ExecutionEpoch && len(p.Volumes)+len(p.Interfaces) > 0
}

func guestDisk(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, g *runtimev1alpha1.VolumeAttachment, d runtimev1alpha1.GuestDevice) bool {
	uid := volumeOf(g)
	return uid != "" && g.Spec.Volume == d.Name && slices.ContainsFunc(m.Spec.Volumes, func(v computev1alpha1.MachineVolume) bool {
		return v.Name == d.Name && v.VolumeRef.Name == g.Spec.VolumeRef.Name && (v.VolumeUID == "" || v.VolumeUID == uid)
	}) && slices.ContainsFunc(a.Status.Volumes, func(v runtimev1alpha1.InstanceVolumeStatus) bool {
		return v.Name == d.Name && v.Epoch == d.Epoch && v.VolumeUID == uid && v.Attached
	})
}

// showGuestActivation keeps an observation separate from the status a
// Machine needs to make progress. An old API server can refuse the field.
func (r *Reconciler) showGuestActivation(ctx context.Context, m *computev1alpha1.Machine, rv string, p *computev1alpha1.MachineGuestActivation) {
	if rv == "" || m.Status.GuestActivationPending == p || apiequality.Semantic.DeepEqual(m.Status.GuestActivationPending, p) {
		return
	}
	status := computeac.MachineStatus()
	if p != nil {
		status.WithGuestActivationPending(computeac.MachineGuestActivation().WithObservedGeneration(p.ObservedGeneration).
			WithExecutionEpoch(p.ExecutionEpoch).WithObservedAt(p.ObservedAt).WithVolumes(p.Volumes...).WithInterfaces(p.Interfaces...))
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(rv).WithStatus(status)
	guestactivation.Apply(ctx, r.Status(), m, obj)
}
