// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

import (
	"context"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// The cell agent's part of a delegated Machine (M5 contracts, 2.1 to 2.5 and 7).
// It delivers the assignment, its grants (base grants) and the phase of the
// delegation, and reports to central what the cell runs. The executions and
// their grants are the cell's own: they are copies of nothing, so nothing
// here creates, changes or deletes one.
//
// What the cell may still hold of a base grant is on two of its objects: the
// record on the assignment's copy (status.execution.subjects) and the grants
// of its executions. The copy of a base grant stays until neither has it (see
// cellLetGo), and with it central's grant and the claim at the backend.

// assignmentRetry is how soon an assignment is delivered again whose copy
// changed since it was read: the copy's event may have come before the write.
const assignmentRetry = time.Second

// isAssignment reports whether inst, which may be nil, is an assignment.
func isAssignment(inst *runtimev1alpha1.MachineInstance) bool {
	return inst != nil && inst.Spec.Role == runtimev1alpha1.RoleAssignment
}

// assignmentOf is the assignment that obj, an execution or a grant of one,
// is run under; nil for any other object: a copy of a central one.
func assignmentOf(obj client.Object) *runtimev1alpha1.AssignmentReference {
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		return o.Spec.AssignmentRef
	case *runtimev1alpha1.NetworkAttachment:
		if ref := o.Spec.AssignmentRef; ref != nil {
			return &runtimev1alpha1.AssignmentReference{Name: ref.Name, UID: ref.UID}
		}
	case *runtimev1alpha1.VolumeAttachment:
		if ref := o.Spec.AssignmentRef; ref != nil {
			return &runtimev1alpha1.AssignmentReference{Name: ref.Name, UID: ref.UID}
		}
	}
	return nil
}

// delegationPhases in the order a delegation goes through them.
var delegationPhases = []runtimev1alpha1.DelegationPhase{runtimev1alpha1.DelegationPhasePreparing, runtimev1alpha1.DelegationPhaseActive,
	runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.DelegationPhaseRevoked}

// phaseOf is the phase of the assignment inst; absent is Preparing.
func phaseOf(inst *runtimev1alpha1.MachineInstance) runtimev1alpha1.DelegationPhase {
	if d := inst.Status.Delegation; d != nil && d.Phase != "" {
		return d.Phase
	}
	return runtimev1alpha1.DelegationPhasePreparing
}

// behind reports whether the phase a comes before b.
func behind(a, b runtimev1alpha1.DelegationPhase) bool {
	return slices.Index(delegationPhases, a) < slices.Index(delegationPhases, b)
}

// deliverAssignment is deliver for an assignment: central is the original
// (nil if the cache has none), copied its copy (nil if there is none), one of
// the two an assignment.
//   - Its first delivery waits until central says Active: before it the cell
//     could do nothing with it (contract 2.2). One that ends, or is being
//     deleted, is not delivered any more.
//   - The copy of one that central deletes, that is gone, or was replaced is
//     deleted. It stays, with the grants the cell still holds, until the cell
//     has stopped and let go.
//   - While it is Active, spec, grants and then the phase are brought up to
//     date; once it ends, the phase alone.
func (r *Reconciler) deliverAssignment(ctx context.Context, key client.ObjectKey, central, copied *runtimev1alpha1.MachineInstance) (time.Duration, error) {
	ours := central != nil && copied != nil && copied.Labels[runtimev1alpha1.LabelCentralUID] == string(central.UID)
	if copied != nil && !ours {
		gone, err := r.originalGone(ctx, copied, &runtimev1alpha1.MachineInstance{})
		if err != nil {
			return 0, err
		}
		if !gone {
			log.FromContext(ctx).Info("keeping the copy: its central original is live but not on the served cell", "cell", r.CellName)
			return 0, nil
		}
		if err := r.missingWritesReported(ctx, copied); err != nil {
			return 0, err // nobody is left to tell
		}
		return 0, r.retireAssignment(ctx, key, copied)
	}
	if central == nil {
		return 0, r.pruneBaseGrants(ctx, key)
	}
	deleting, active := !central.DeletionTimestamp.IsZero(), phaseOf(central) == runtimev1alpha1.DelegationPhaseActive
	ending := behind(runtimev1alpha1.DelegationPhaseActive, phaseOf(central))
	if copied != nil && (deleting || ending) {
		// Deletion can reach us before Revoking. Only syncAssignment may
		// send Active, after it has checked every grant.
		if ending {
			if err := r.deliverPhase(ctx, central, copied); err != nil {
				return 0, err
			}
		}
		if err := r.setStatus(ctx, central, copied); err != nil {
			return 0, err
		}
		if deleting {
			if err := r.missingWritesReported(ctx, copied); err != nil {
				return 0, err
			}
			return 0, r.retireAssignment(ctx, key, copied)
		}
		return 0, r.pruneBaseGrants(ctx, key)
	}
	if deleting || !active {
		return 0, r.pruneBaseGrants(ctx, key)
	}
	grants, err := r.centralGrants(ctx, central)
	if err != nil {
		return 0, err
	}
	if copied == nil {
		if ok, waiting := firstDelivery(central, grants, r.CellName); !ok {
			if err := r.pruneBaseGrants(ctx, key); err != nil || waiting == "" {
				return 0, err
			}
			return 0, r.reportDelivery(ctx, central, nil, waiting)
		}
	}
	return r.syncAssignment(ctx, central, copied, grants)
}

// syncAssignment brings the copy of an Active assignment up to date: its
// spec first, so that a subject central took out of it is not recorded any
// more when its grant's copy goes; then the grants; the phase last, as it
// lets the cell start.
func (r *Reconciler) syncAssignment(ctx context.Context, inst, copied *runtimev1alpha1.MachineInstance, grants Grants) (time.Duration, error) {
	if copied != nil && !copied.DeletionTimestamp.IsZero() {
		// Deleted in the cell alone: delivered again once it is gone.
		if err := r.setStatus(ctx, inst, copied); err != nil {
			return 0, err
		}
		return 0, r.missingWritesReported(ctx, copied)
	}
	replica, err := InstanceReplica(inst)
	if err != nil {
		return 0, err
	}
	if copied != nil {
		// Spec and record are one object: on the version it read, a late write
		// of an earlier leader never names again what a later one took out.
		replica.WithUID(copied.UID).WithResourceVersion(copied.ResourceVersion)
	}
	if err := r.Pool.Apply(ctx, replica, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if copied != nil && (isStale(err) || ignoreGone(err) == nil) {
			return assignmentRetry, nil
		}
		return 0, fmt.Errorf("delivering assignment: %w", err)
	}
	delivery, err := r.deliverGrants(ctx, grants, *replica.UID)
	if err != nil {
		return 0, err
	}
	activate := copied == nil || behind(phaseOf(copied), phaseOf(inst))
	waiting, err := r.waitingForGrant(ctx, inst, grants, *replica.UID, activate || delivery.stale)
	if err != nil {
		return 0, err
	}
	// Central reads what the cell says of a volume before it gets the volume's grant back.
	if err := r.reportDelivery(ctx, inst, reflectedCopy(copied, replica), waiting); err != nil {
		return 0, err
	}
	if err := r.pruneGrants(ctx, inst.Namespace, inst.Name, sets.KeySet(grants.Network), sets.KeySet(grants.Volume), r.pruneUnwanted); err != nil {
		return 0, err
	}
	if !activate || waiting != "" {
		return delivery.retry, nil
	}
	return 0, r.deliverPhase(ctx, inst, &runtimev1alpha1.MachineInstance{})
}

// waitingForGrant checks the central grants even after activation, since a
// running Machine can gain a disk. Before starting or replacing a stale
// copy, check the cell live too: a copy can still lack its status.
func (r *Reconciler) waitingForGrant(ctx context.Context, inst *runtimev1alpha1.MachineInstance, grants Grants, owner types.UID, checkCopies bool) (string, error) {
	for _, i := range inst.Spec.Interfaces {
		na := grants.Network[i.AttachmentName]
		if na == nil {
			return "waiting for network grant " + i.AttachmentName + " in central", nil
		}
		if !checkCopies {
			continue
		}
		live := &runtimev1alpha1.NetworkAttachment{}
		if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(na), live); err != nil {
			return "waiting for network grant " + na.Name + " in the cell", client.IgnoreNotFound(err)
		}
		if wait := networkGrantChanges(na, live, owner).waitingFor(live); wait != "" {
			return wait, nil
		}
	}
	for _, v := range inst.Spec.Volumes {
		va := grants.Volume[v.AttachmentName]
		if va == nil {
			return "waiting for volume grant " + v.AttachmentName + " in central", nil
		}
		if !checkCopies {
			continue
		}
		live := &runtimev1alpha1.VolumeAttachment{}
		if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(va), live); err != nil {
			return "waiting for volume grant " + va.Name + " in the cell", client.IgnoreNotFound(err)
		}
		if wait := volumeGrantChanges(va, live, owner).waitingFor(live); wait != "" {
			return wait, nil
		}
	}
	return "", nil
}

func (changes grantChanges) waitingFor(grant client.Object) string {
	switch {
	case !grant.GetDeletionTimestamp().IsZero():
		return "waiting for the cell to replace the deleting grant " + grant.GetName()
	case changes.main:
		return "waiting for the cell to have the current copy of grant " + grant.GetName()
	case changes.status:
		return "waiting for the status of grant " + grant.GetName() + " in the cell"
	}
	return ""
}

// deliverPhase writes the phase of inst's delegation to its copy, and nothing
// else of its status: an update on the version read past the cache just
// before, repeated on a conflict. It never goes back: a phase the copy has
// passed is not written, so what an earlier leader sends late changes
// nothing. cached is the copy as the cache shows it: one that has the phase
// already is not read again.
func (r *Reconciler) deliverPhase(ctx context.Context, inst, cached *runtimev1alpha1.MachineInstance) error {
	want := phaseOf(inst)
	if !behind(phaseOf(cached), want) {
		return nil
	}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live := &runtimev1alpha1.MachineInstance{}
		if err := r.PoolReader.Get(ctx, client.ObjectKeyFromObject(inst), live); err != nil {
			return err
		}
		if !isAssignment(live) || live.Labels[runtimev1alpha1.LabelCentralUID] != string(inst.UID) || !behind(phaseOf(live), want) {
			return nil
		}
		live.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: want}
		return r.Pool.Status().Update(ctx, live, client.FieldOwner(FieldManager))
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delivering the phase %s of assignment %s: %w", want, inst.Name, err)
	}
	return nil
}

// missingWritesReported lets the copy of an assignment go that central has read, or that is
// gone in central: it is being deleted, nothing of it is on record any more, so that no volume
// is added to those that may lack their last writes, and it names some.
func (r *Reconciler) missingWritesReported(ctx context.Context, copied *runtimev1alpha1.MachineInstance) error {
	e := copied.Status.Execution
	if copied.DeletionTimestamp.IsZero() || e == nil || e.Subjects != nil || len(e.MissingWrites) == 0 ||
		copied.Annotations[runtimev1alpha1.AnnotationMissingWritesReported] != "" {
		return nil
	}
	said := copied.DeepCopy()
	metav1.SetMetaDataAnnotation(&said.ObjectMeta, runtimev1alpha1.AnnotationMissingWritesReported, "true")
	if err := r.Pool.Patch(ctx, said, client.MergeFromWithOptions(copied, client.MergeFromWithOptimisticLock{}), client.FieldOwner(FieldManager)); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("letting the copy of assignment %s go: %w", copied.Name, err)
	}
	return nil
}

// retireAssignment deletes the copy of an assignment, which tells the cell to
// stop, and the copies of its grants that the cell let go of. The cell's
// finalizer holds the copy, and so its record, until then.
func (r *Reconciler) retireAssignment(ctx context.Context, key client.ObjectKey, copied *runtimev1alpha1.MachineInstance) error {
	if copied.DeletionTimestamp.IsZero() {
		if err := deleteExact(ctx, r.Pool, copied); err != nil {
			return err
		}
	}
	return r.pruneBaseGrants(ctx, key)
}

// pruneBaseGrants deletes the copies of the base grants of the assignment
// named key whose originals central released, and that the cell let go of.
func (r *Reconciler) pruneBaseGrants(ctx context.Context, key client.ObjectKey) error {
	none := sets.New[string]()
	return r.pruneGrants(ctx, key.Namespace, key.Name, none, none, func(ctx context.Context, copied, original client.Object) error {
		released, err := r.originalReleased(ctx, copied, original)
		if err != nil || !released {
			return err
		}
		return r.deleteGrantCopy(ctx, copied)
	})
}

// deleteGrantCopy deletes the copy of a grant whose original central
// released, once the cell let go of it.
func (r *Reconciler) deleteGrantCopy(ctx context.Context, copied client.Object) error {
	if free, err := r.cellLetGo(ctx, copied); err != nil || !free {
		return err // the cell's own writes bring the next pass
	}
	return deleteExact(ctx, r.Pool, copied)
}

// cellLetGo reports whether the cell holds nothing any more of the base
// grant copied is the copy of, read past the cache, in this order:
//  1. No entry of it can be added to the cell's record. The assignment's copy
//     does not name it, or its delegation is not Active, or it is being
//     deleted or gone; none of that is taken back by a late write, as spec,
//     phase and record are one object (contracts, section 11). A copy that is
//     being deleted already cannot be recorded either.
//  2. The record has no entry of it. An entry goes only once the provider
//     released the execution's grant, or a Complete Fence names it.
//  3. No grant of an execution names it, but one that its provider released: the
//     backend holds nothing of that any more, and takes nothing for it again. What is
//     left of it may be the hold of a lost host, which stays until that is back. A grant
//     whose create was admitted before its entry went may still land after this read; it
//     has no entry, and the cell deletes it without its base grant (contract 2.5, rule 9).
func (r *Reconciler) cellLetGo(ctx context.Context, copied client.Object) (bool, error) {
	asg := &runtimev1alpha1.MachineInstance{}
	name, uid := grantInstance(copied)
	switch err := r.PoolReader.Get(ctx, client.ObjectKey{Namespace: copied.GetNamespace(), Name: name}, asg); {
	case apierrors.IsNotFound(err):
		asg = nil
	case err != nil:
		return false, fmt.Errorf("reading the assignment's copy %s live: %w", name, err)
	case !isAssignment(asg) || asg.Labels[runtimev1alpha1.LabelCentralUID] != string(uid):
		asg = nil // another's: the grant's own is gone
	}
	if asg != nil {
		if copied.GetDeletionTimestamp().IsZero() && asg.DeletionTimestamp.IsZero() && names(asg, copied) &&
			phaseOf(asg) == runtimev1alpha1.DelegationPhaseActive {
			return false, nil
		}
		if recorded(asg, copied) {
			return false, nil
		}
	}
	grantUID := types.UID(copied.GetLabels()[runtimev1alpha1.LabelCentralUID])
	// The cell's API creates no grant of an execution without its Machine's name on it.
	of := []client.ListOption{client.InNamespace(copied.GetNamespace())}
	if machine := copied.GetLabels()[runtimev1alpha1.LabelMachine]; machine != "" {
		of = append(of, client.MatchingLabels{runtimev1alpha1.LabelMachine: machine})
	}
	switch copied.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		list := &runtimev1alpha1.NetworkAttachmentList{}
		if err := r.PoolReader.List(ctx, list, of...); err != nil {
			return false, fmt.Errorf("listing the cell's network grants: %w", err)
		}
		return !slices.ContainsFunc(list.Items, func(g runtimev1alpha1.NetworkAttachment) bool {
			return g.Spec.AssignmentRef != nil && g.Spec.AssignmentRef.GrantUID == grantUID && !releasedBy(&g, runtimev1alpha1.FinalizerNetworkProvider)
		}), nil
	default:
		list := &runtimev1alpha1.VolumeAttachmentList{}
		if err := r.PoolReader.List(ctx, list, of...); err != nil {
			return false, fmt.Errorf("listing the cell's volume grants: %w", err)
		}
		return !slices.ContainsFunc(list.Items, func(g runtimev1alpha1.VolumeAttachment) bool {
			return g.Spec.AssignmentRef != nil && g.Spec.AssignmentRef.GrantUID == grantUID && !releasedBy(&g, storagev1alpha1.FinalizerVolumeProvider)
		}), nil
	}
}

// releasedBy: the provider whose finalizer that is let go of grant at its backend. It
// never sets it a second time.
func releasedBy(grant client.Object, finalizer string) bool {
	return !grant.GetDeletionTimestamp().IsZero() && !slices.Contains(grant.GetFinalizers(), finalizer)
}

// belongsTo matches the assignment in central. Its copy has a different UID,
// and a disk has its own epoch.
func belongsTo(grant client.Object, inst *runtimev1alpha1.MachineInstance) bool {
	name, uid := grantInstance(grant)
	return uid != "" && uid == inst.UID && name == inst.Name
}

// grantInstance is the instance grant is of, by its UID in central.
func grantInstance(grant client.Object) (string, types.UID) {
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		return g.Spec.InstanceName, g.Spec.InstanceUID
	case *runtimev1alpha1.VolumeAttachment:
		return g.Spec.InstanceName, g.Spec.InstanceUID
	}
	return "", ""
}

// names reports whether the spec of the assignment asg names grant.
func names(asg *runtimev1alpha1.MachineInstance, grant client.Object) bool {
	if _, ok := grant.(*runtimev1alpha1.NetworkAttachment); ok {
		return slices.ContainsFunc(asg.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return i.AttachmentName == grant.GetName() })
	}
	return slices.ContainsFunc(asg.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.AttachmentName == grant.GetName() })
}

// recorded reports whether the record of asg's current execution has an entry
// of the base grant: by what it grants and its epoch, never by its name
// (contract 2.5, rule 11).
func recorded(asg *runtimev1alpha1.MachineInstance, grant client.Object) bool {
	e := asg.Status.Execution
	if e == nil || e.Subjects == nil {
		return false
	}
	switch g := grant.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		return slices.ContainsFunc(e.Subjects.Plugins, func(p runtimev1alpha1.FenceNetworkPlugin) bool {
			return p.Plugin == g.Spec.PluginName() &&
				slices.Contains(p.Interfaces, runtimev1alpha1.FenceInterface{Name: g.Spec.Interface, UpToEpoch: g.Spec.Epoch + e.Epoch - asg.Spec.Epoch})
		})
	case *runtimev1alpha1.VolumeAttachment:
		return slices.ContainsFunc(e.Subjects.Volumes, func(v runtimev1alpha1.FenceVolume) bool {
			return string(v.VolumeUID) == g.Labels[storagev1alpha1.LabelVolumeUID] && v.UpToEpoch == g.Spec.Epoch+e.Epoch-asg.Spec.Epoch
		})
	}
	return false
}

// execution returns the current execution of the assignment's copy, as its
// record names it, from the cache; nil if there is none.
func (r *Reconciler) execution(ctx context.Context, asg *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.MachineInstance, error) {
	if asg.Status.Execution == nil {
		return nil, nil
	}
	name := fmt.Sprintf("%s.e%d", asg.Spec.MachineRef.Name, asg.Status.Execution.Epoch)
	x, err := getOrNil(ctx, r.Pool, client.ObjectKey{Namespace: asg.Namespace, Name: name}, &runtimev1alpha1.MachineInstance{})
	if err != nil {
		return nil, fmt.Errorf("reading execution %s: %w", name, err)
	}
	if x == nil {
		return nil, nil
	}
	if ref := assignmentOf(x); ref == nil || string(ref.UID) != asg.Labels[runtimev1alpha1.LabelCentralUID] {
		return nil, nil
	}
	return x, nil
}
