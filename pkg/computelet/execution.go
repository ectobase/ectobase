// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// An execution is the cell's own instance of a Machine that central delegated
// to it (M5 contracts, section 5). The host runs it as it runs an Active one,
// but on other evidence: not on the cell's execution authority, but on its
// grants, each read past the cache right before the call it permits. The host
// never sees the assignment and learns of no revocation: what stops a machine
// that runs is its epoch's Fence, at the backends.

// isExecution reports whether inst is one, or the target of a live migration inside
// the cell, which becomes one.
func isExecution(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.AssignmentRef != nil
}

// holdsActive reports whether inst is its Machine's one holder on a host: an
// Active instance or an execution, not a migration's target.
func holdsActive(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.Role == runtimev1alpha1.RoleActive || inst.Spec.Role == runtimev1alpha1.RoleExecution
}

// authorizedNow is authorizedOn for a grant copy of an execution: the
// authorization must also be of the revision the cell binds the grant at now
// (status.hostBinding), which must be inst's binding to host. The cell counts
// the revisions itself here, so an authorization can be of an earlier one.
func authorizedNow(va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance, host *corev1alpha1.HostIncarnation) bool {
	if !authorizedOn(va, host) {
		return false
	}
	b := va.Status.HostBinding
	return b != nil && b.Revision == va.Status.Authorization.BindingRevision && b.HostRef == va.Status.Authorization.HostRef &&
		b.InstanceUID == inst.UID && b.MachineEpoch == inst.Spec.Epoch
}

// authorizeAttach is the evidence for an Attach of execution inst's interface
// through its grant copy na: the copy, read past the cache, is still the one
// the pass read, Ready at the epoch, inst's, and labelled for this host.
func (r *instanceReconciler) authorizeAttach(ctx context.Context, inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) error {
	live := &runtimev1alpha1.NetworkAttachment{}
	err := r.reader.Get(ctx, client.ObjectKeyFromObject(na), live)
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("reading the grant copy of interface %s: %w", na.Spec.Interface, err)
	}
	if err != nil || live.UID != na.UID || !readyAt(live, live.Status.Phase, live.Spec.Epoch, inst.Spec.Epoch) || !grantOf(live, inst) ||
		live.Labels[runtimev1alpha1.LabelHost] != r.host {
		return &gateRefusal{Reason: runtimev1alpha1.ReasonWaitingForGrants, Waits: true,
			Message: fmt.Sprintf("Attach of interface %s is not made: its grant copy is no longer Ready at epoch %d on host %s", na.Spec.Interface, inst.Spec.Epoch, r.host)}
	}
	return nil
}

// authorizeStart is the evidence for op, which starts execution inst's
// machine: this pass staged every persistent volume of it, there is at least
// one, and each one's grant copy, read past the cache, still carries the
// authorization of this binding. The volumes are what keeps two machines of
// one Machine apart, so without one nothing is started. staged are the
// volumes the pass staged, by name; current is the host's UID as the
// allocation gate read it.
func (r *instanceReconciler) authorizeStart(ctx context.Context, op gatedOp, inst *runtimev1alpha1.MachineInstance, staged map[string]*corev1alpha1.VolumeDevice, current types.UID) error {
	wait := func(format string, args ...any) error {
		return &gateRefusal{Reason: runtimev1alpha1.ReasonWaitingForAuthorization, Waits: true,
			Message: fmt.Sprintf("%s is not made: ", op) + fmt.Sprintf(format, args...)}
	}
	host := &corev1alpha1.HostIncarnation{Name: r.host, Uid: string(current), Generation: inst.Spec.HostRef.Generation}
	persistent := 0
	for _, v := range inst.Spec.Volumes {
		if v.AttachmentName == "" {
			continue
		}
		persistent++
		if staged[v.Name] == nil {
			return wait("volume %s is not staged under the authorization of this binding", v.Name)
		}
		live := &runtimev1alpha1.VolumeAttachment{}
		switch err := r.reader.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: v.AttachmentName}, live); {
		case apierrors.IsNotFound(err):
			return wait("the grant copy of volume %s is gone", v.Name)
		case err != nil:
			return fmt.Errorf("reading the grant copy of volume %s: %w", v.Name, err)
		case !volumeReadyFor(live, inst) || readyIsNotTrue(live.Status.Conditions) || !authorizedNow(live, inst, host):
			return wait("the grant of volume %s carries no authorization for this binding to host %s (%s)%s", v.Name, r.host, current, refusedFor(live))
		}
	}
	if persistent == 0 {
		return wait("the execution has no persistent volume")
	}
	return nil
}
