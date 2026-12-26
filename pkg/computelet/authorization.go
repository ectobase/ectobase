// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"bytes"
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// A volume grant's connection carries no credential. The credential is the
// volume grant's status.authorization: its provider's permission for one
// binding of the grant to one host incarnation. The cell counts the bindings.

// authorized reports whether va permits its Stage for inst on host now: its
// provider's permission is for host, this computelet's own incarnation by name, UID and
// generation, and of the revision that the cell binds the grant at now
// (status.hostBinding), which is inst's binding to host. An authorization can be of an
// earlier one.
func authorized(va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance, host *corev1alpha1.HostIncarnation) bool {
	a, b := va.Status.Authorization, va.Status.HostBinding
	here := runtimev1alpha1.HostReference{Name: host.GetName(), UID: types.UID(host.GetUid()), Generation: host.GetGeneration()}
	return a != nil && b != nil && here.UID != "" && a.HostRef == here && b.HostRef == here && b.Revision == a.BindingRevision &&
		b.InstanceUID == inst.UID && b.MachineEpoch == inst.Spec.Epoch
}

// waitForAuthorization is a Stage not made, as nothing permits it yet: the
// grant copy changing enqueues the instance again.
func waitForAuthorization(volume, format string, args ...any) *gateRefusal {
	return &gateRefusal{Reason: runtimev1alpha1.ReasonWaitingForAuthorization, Waits: true,
		Message: fmt.Sprintf("Stage of volume %s is not made: ", volume) + fmt.Sprintf(format, args...)}
}

// authorizeStage gives s, a Stage of a volume no machine of inst has yet,
// the credential of its grant copy, read past the cache right before the
// call: the copy must still be the one the pass read, Ready for inst, and
// authorized on the host incarnation s names, which must be current, the
// host's UID as the allocation gate read it. Otherwise it is a gateRefusal.
func (r *instanceReconciler) authorizeStage(ctx context.Context, inst *runtimev1alpha1.MachineInstance, s volumeStage, current types.UID) error {
	live := &runtimev1alpha1.VolumeAttachment{}
	switch err := r.reader.Get(ctx, client.ObjectKeyFromObject(s.grant), live); {
	case apierrors.IsNotFound(err):
		return waitForAuthorization(s.name, "its grant copy is gone")
	case err != nil:
		return fmt.Errorf("reading the grant copy of volume %s: %w", s.name, err)
	case live.UID != s.grant.UID:
		return waitForAuthorization(s.name, "its grant copy was replaced")
	case !volumeReadyFor(live, inst) || readyIsNotTrue(live.Status.Conditions) || !bytes.Equal(live.Status.Context, s.grant.Status.Context):
		return waitForAuthorization(s.name, "its grant is no longer Ready as it was read")
	case s.req.GetHost().GetUid() != string(current) || !authorized(live, inst, s.req.GetHost()):
		return waitForAuthorization(s.name, "its grant carries no authorization for host %s (%s)%s", r.host, current, refusedFor(live))
	}
	s.req.Connection.Credential = live.Status.Authorization.Credential
	return nil
}

// refusedFor is why va's provider refuses its host, to end a message with, or "" if
// it does not say. A Machine in central shows it only by that message.
func refusedFor(va *runtimev1alpha1.VolumeAttachment) string {
	c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
	if c == nil || c.Status != metav1.ConditionFalse {
		return ""
	}
	return fmt.Sprintf(": %s: %s", c.Reason, c.Message)
}

// readyIsNotTrue reports whether conds hold a Ready condition that is not
// True.
func readyIsNotTrue(conds []metav1.Condition) bool {
	c := meta.FindStatusCondition(conds, runtimev1alpha1.ConditionReady)
	return c != nil && c.Status != metav1.ConditionTrue
}
