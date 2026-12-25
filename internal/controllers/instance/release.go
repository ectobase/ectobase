// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// EpochReleased reports whether m's current epoch has ended for good
// (status.release): nothing of it is created any more, and what there is goes.
func EpochReleased(m *computev1alpha1.Machine) bool {
	return m.Status.Release != nil && m.Status.Release.Epoch == m.Status.Epoch
}

// hold puts FinalizerRelease on m, unless it is there, before anything can run
// for it: a deleted Machine stays until its hosts let go of what it had, or a
// Fence cut them off. held is false if m changed since it was read.
func (r *Reconciler) hold(ctx context.Context, m *computev1alpha1.Machine) (held bool, err error) {
	if controllerutil.ContainsFinalizer(m, FinalizerRelease) {
		return true, nil
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(m.ResourceVersion).WithFinalizers(FinalizerRelease)
	if err := r.Apply(ctx, obj, client.FieldOwner(EpochFieldManager), client.ForceOwnership); err != nil {
		return false, ignoreStale(err)
	}
	controllerutil.AddFinalizer(m, FinalizerRelease)
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	return true, nil
}

// expandable reports whether m may be expanded at the epoch it shows, as the
// apiserver has it: a cache that lags would otherwise bring back what a release
// deleted. So may the range that its live migration prepares.
func (r *Reconciler) expandable(ctx context.Context, m *computev1alpha1.Machine) (bool, error) {
	live, err := r.live(ctx, client.ObjectKeyFromObject(m), m.UID)
	return live != nil && (live.Status.Epoch == m.Status.Epoch || PreparedEpoch(live) == m.Status.Epoch) && !EpochReleased(live) && live.DeletionTimestamp.IsZero(), err
}

// live reads the Machine named key past the cache, nil if it is gone or not
// the one with uid.
func (r *Reconciler) live(ctx context.Context, key client.ObjectKey, uid types.UID) (*computev1alpha1.Machine, error) {
	m := &computev1alpha1.Machine{}
	if err := r.APIReader.Get(ctx, key, m); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading the machine %s past the cache: %w", key.Name, err)
	}
	if m.UID != uid {
		return nil, nil
	}
	return m, nil
}

// GuestStopped reports whether inst's cell says that its guest has stopped and
// does not start again: its VM died, or it is off as inst asks for. The word
// counts only at inst's generation; at an earlier one it may be about the time
// before a power-on.
func GuestStopped(inst *runtimev1alpha1.MachineInstance) bool {
	switch inst.Status.State {
	case runtimev1alpha1.InstanceStateTerminated:
		return true
	case runtimev1alpha1.InstanceStateStopped:
		c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
		return inst.Spec.Power == runtimev1alpha1.PowerOff && c != nil && c.ObservedGeneration == inst.Generation
	}
	return false
}

// StaysOff reports whether inst, which is off, is not powered on again for now.
// While its guest still runs, a power-on takes the stop back. But a guest whose
// machine was killed (Terminated), as neither it nor its storage answered, does
// not start again: the Machine goes on at its next epoch (see StartsAnew). And
// one that is neither (Pending) may be on its way there: until its host says
// which, it stays off.
func StaysOff(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.Power == runtimev1alpha1.PowerOff &&
		(inst.Status.State == runtimev1alpha1.InstanceStatePending || inst.Status.State == runtimev1alpha1.InstanceStateTerminated)
}

// StartsAnew reports whether m is to be on while its machine, inst's, was
// powered off and terminated. The user asked for that end, and now for a start:
// whatever the class's recovery policy is, it is no failure to look at.
func StartsAnew(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	return m.Spec.Power != computev1alpha1.PowerOff && inst != nil && inst.Spec.Power == runtimev1alpha1.PowerOff &&
		inst.Status.State == runtimev1alpha1.InstanceStateTerminated
}

// Stops reports whether the guest of m, which is being deleted, is to stop
// before its epoch ends. inst is the epoch's instance, nil if there is none.
// Nothing stops, and nothing is waited for:
//   - without a machine: none was ever reported, or somebody deleted the
//     instance itself, whose host then ends the machine at once;
//   - once the guest has stopped;
//   - when inst's host calls the machine no more: it rejected the instance, or
//     had its epoch refused;
//   - while a live migration is in progress, which has the say about the
//     machine's power on its hosts.
func Stops(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	if st := m.Status.Migration; computev1alpha1.MigrationActive(st) && st.Mode != computev1alpha1.MigrationModeOffline {
		return false
	}
	return inst != nil && GuestStops(inst)
}

// GuestStops is Stops for an instance that no live migration moves, also a
// delegated Machine's execution.
func GuestStops(inst *runtimev1alpha1.MachineInstance) bool {
	if !inst.DeletionTimestamp.IsZero() || inst.Status.State == "" || GuestStopped(inst) {
		return false
	}
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
	return c == nil || c.Reason != runtimev1alpha1.ReasonSuperseded && c.Reason != runtimev1alpha1.ReasonNoFit
}

// stop powers off the instance of m, which is being deleted, if its guest is to
// stop first. Nothing else of the instance changes any more.
func (r *Reconciler) stop(ctx context.Context, m *computev1alpha1.Machine) error {
	if m.Status.Epoch == 0 || Delegated(m) {
		return nil
	}
	inst := &runtimev1alpha1.MachineInstance{}
	found, err := r.lookup(ctx, inst, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, m.Status.Epoch)})
	if err != nil || !found || !ownedBy(inst, m.UID) || !Stops(m, inst) || inst.Spec.Power == runtimev1alpha1.PowerOff {
		return err
	}
	patch := fmt.Appendf(nil, `{"metadata":{"uid":%q},"spec":{"power":%q}}`, inst.UID, runtimev1alpha1.PowerOff)
	if err := r.Patch(ctx, inst, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); err != nil &&
		!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("powering off instance %s of a deleted Machine: %w", inst.Name, err)
	}
	return nil
}

// release deletes every instance and grant of m, whose epoch has ended for
// good: the epoch's, those of the epochs below that are still on their way out,
// and a migration target's above it, unless it is where the Machine goes next (see
// TargetOfRelease). Each is guarded by its UID, and all were
// listed before the apiserver showed the epoch released still, so the next
// epoch's are never among them. In whatever order a cell sees them go, a guest
// loses its machine, not one volume after the other: its host takes no disk
// from a guest whose instance names it.
func (r *Reconciler) release(ctx context.Context, m *computev1alpha1.Machine) error {
	objs, err := r.realization(ctx, m)
	if err != nil {
		return err
	}
	live, err := r.live(ctx, client.ObjectKeyFromObject(m), m.UID)
	if err != nil || live == nil || live.Status.Epoch != m.Status.Epoch || !EpochReleased(live) {
		return err
	}
	stays := TargetOfRelease(live)
	for _, obj := range objs {
		if e, ok := epochLabel(obj); ok && e == stays {
			continue
		}
		if err := r.deleteOnce(ctx, obj); err != nil {
			return err
		}
	}
	return nil
}

// deleteOnce deletes obj, guarded by its UID, unless it is being deleted.
func (r *Reconciler) deleteOnce(ctx context.Context, obj client.Object) error {
	if !obj.GetDeletionTimestamp().IsZero() {
		return nil
	}
	uid := obj.GetUID()
	if err := r.Delete(ctx, obj, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("deleting %s: %w", obj.GetName(), err)
	}
	return nil
}

// realization lists m's instances and then its grants, of every epoch, as the
// cache shows them.
func (r *Reconciler) realization(ctx context.Context, m *computev1alpha1.Machine) ([]client.Object, error) {
	ofMachine := client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(m.UID)}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, client.InNamespace(m.Namespace), ofMachine); err != nil {
		return nil, fmt.Errorf("listing instances: %w", err)
	}
	var objs []client.Object
	for i := range instances.Items {
		objs = append(objs, &instances.Items[i])
	}
	grants, err := listGrants(ctx, r.Client, m.Namespace, ofMachine)
	return append(objs, grants...), err
}

// listGrants lists the grants that match labels, as reader shows them.
func listGrants(ctx context.Context, reader client.Reader, namespace string, labels client.MatchingLabels) ([]client.Object, error) {
	var objs []client.Object
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := reader.List(ctx, nets, client.InNamespace(namespace), labels); err != nil {
		return nil, fmt.Errorf("listing network attachments: %w", err)
	}
	for i := range nets.Items {
		objs = append(objs, &nets.Items[i])
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, vols, client.InNamespace(namespace), labels); err != nil {
		return nil, fmt.Errorf("listing volume attachments: %w", err)
	}
	for i := range vols.Items {
		objs = append(objs, &vols.Items[i])
	}
	return objs, nil
}

// letInstancesGo lets every instance go that is being deleted under the Machine
// name machine and whose grants are gone (FinalizerGrants), whatever became of
// the Machine. Its grants are deleted with it, as the garbage collector would
// once it was gone.
//
// One that its Machine moved past, or is to, stays until the next epoch's exists:
// that one inherits its class, whatever became of the MachineClass (see
// resolveClass).
func (r *Reconciler) letInstancesGo(ctx context.Context, machine types.NamespacedName) error {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances, client.InNamespace(machine.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachine: machine.Name}); err != nil {
		return fmt.Errorf("listing instances: %w", err)
	}
	for i := range instances.Items {
		inst := &instances.Items[i]
		if inst.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(inst, runtimev1alpha1.FinalizerGrants) {
			continue
		}
		of := client.MatchingLabels{
			runtimev1alpha1.LabelMachineUID: inst.Labels[runtimev1alpha1.LabelMachineUID],
			runtimev1alpha1.LabelEpoch:      strconv.FormatInt(inst.Spec.Epoch, 10),
		}
		grants, err := listGrants(ctx, r.Client, inst.Namespace, of)
		if err == nil && len(grants) == 0 {
			// Only the apiserver can say that there is none.
			grants, err = listGrants(ctx, r.APIReader, inst.Namespace, of)
		}
		if err != nil {
			return err
		}
		for _, g := range grants {
			if err := r.deleteOnce(ctx, g); err != nil {
				return err
			}
		}
		if len(grants) > 0 {
			continue // their events bring the next pass
		}
		if inherited, err := r.toInherit(ctx, machine, inst); err != nil {
			return err
		} else if inherited {
			continue // so does the next epoch's instance
		}
		if err := applyutil.DropFinalizer(ctx, r.Client, r.APIReader, inst, runtimev1alpha1.FinalizerGrants); err != nil {
			return fmt.Errorf("letting instance %s go: %w", inst.Name, err)
		}
	}
	return nil
}

// toInherit reports whether the next epoch's instance is still to take over
// what inst was made with: its Machine is there to stay, at an epoch after
// inst's that has no instance yet, or at inst's, which is released.
func (r *Reconciler) toInherit(ctx context.Context, machine types.NamespacedName, inst *runtimev1alpha1.MachineInstance) (bool, error) {
	m, err := r.live(ctx, machine, inst.Spec.MachineRef.UID)
	switch {
	case err != nil || m == nil || !m.DeletionTimestamp.IsZero() || inst.Spec.Epoch > m.Status.Epoch:
		return false, err
	case inst.Spec.Epoch == m.Status.Epoch:
		return EpochReleased(m), nil
	}
	found, err := lookupIn(ctx, r.APIReader, &runtimev1alpha1.MachineInstance{}, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, m.Status.Epoch)})
	if err != nil {
		return false, fmt.Errorf("reading the instance of epoch %d: %w", m.Status.Epoch, err)
	}
	return !found, nil
}

// gone is the pass at an epoch that has ended: m's realization goes, and its
// status stays as it is but for an earlier epoch's (see ProjectFenced). current
// is the epoch's instance, nil if there is none.
func (r *Reconciler) gone(ctx context.Context, m *computev1alpha1.Machine, current *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	if err := r.release(ctx, m); err != nil {
		return ctrl.Result{}, err
	}
	return r.applyStatus(ctx, ProjectFenced(m, current))
}
