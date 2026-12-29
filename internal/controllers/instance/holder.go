// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
)

// A Volume is one Machine's at a time (SingleWriter), and its status.holder says whose.
// This controller alone writes it: with the epochs that the Machine takes of the Volume,
// and away once nothing of the Machine is left on it (releaseVolumes). The holder is the
// Machine and not one of its runs: new epochs and moves leave it as it is.

// holds reports whether m is the holder of vol.
func holds(m *computev1alpha1.Machine, vol *storagev1alpha1.Volume) bool {
	return vol.Status.Holder != nil && vol.Status.Holder.UID == m.UID
}

// take makes m the holder of vol, and upTo the last epoch taken of it, in one write that
// is guarded by the resourceVersion vol was read at. A Volume that changed in between is
// errEpochRace.
func (r *Reconciler) take(ctx context.Context, m *computev1alpha1.Machine, vol *storagev1alpha1.Volume, upTo int64) error {
	obj := storageac.Volume(vol.Name, vol.Namespace).
		WithResourceVersion(vol.ResourceVersion).
		WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(upTo).
			WithHolder(storageac.VolumeHolder().WithName(m.Name).WithUID(m.UID)))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return fmt.Errorf("volume %s: %w", vol.Name, errEpochRace)
		}
		return fmt.Errorf("taking the next attachment epoch of volume %s: %w", vol.Name, err)
	}
	return nil
}

// inUse says that another Machine, the holder of vol, has it.
func (r *Reconciler) inUse(ctx context.Context, vol *storagev1alpha1.Volume) (*VolumeIssue, error) {
	wants, _, err := holderWants(ctx, r.Client, vol)
	if err != nil {
		return nil, err
	}
	message := fmt.Sprintf("Volume %s is held by Machine %s", vol.Name, vol.Status.Holder.Name)
	if !wants {
		message += " (releasing it)"
	}
	return &VolumeIssue{Reason: computev1alpha1.ReasonVolumeInUse, Message: message}, nil
}

// holderWants reports whether the holder of vol, as reader shows it, goes on with vol: it
// is not being deleted, and names it, with the UID of vol if with any. stays is only the
// first of the two.
func holderWants(ctx context.Context, reader client.Reader, vol *storagev1alpha1.Volume) (wants, stays bool, err error) {
	m := &computev1alpha1.Machine{}
	found, err := lookupIn(ctx, reader, m, client.ObjectKey{Namespace: vol.Namespace, Name: vol.Status.Holder.Name})
	if err != nil {
		return false, false, fmt.Errorf("reading the holder of volume %s: %w", vol.Name, err)
	}
	stays = found && holds(m, vol) && m.DeletionTimestamp.IsZero()
	mv := entryFor(m, vol)
	return stays && mv != nil && notThere(*mv, vol) == nil, stays, nil
}

// releaseVolumes clears the holder of every Volume that a Machine named machine has and is
// done with (see holderDone), whatever became of the Machine.
//
// The cache says whether there is anything to do. Only the worker of the holder may
// clear it: another worker could see a Volume already taken but not yet on record.
// Whoever takes the disk again after the live read takes epochs of it, which changes
// the Volume, and then this write loses. So it does if a controller that was deposed
// makes it late. What stands in the way brings the next pass when it goes.
func (r *Reconciler) releaseVolumes(ctx context.Context, machine types.NamespacedName) error {
	vols := &storagev1alpha1.VolumeList{}
	if err := r.List(ctx, vols, client.InNamespace(machine.Namespace), index.VolumeHolder.Is(machine.Name)); err != nil {
		return fmt.Errorf("listing the volumes of machine %s: %w", machine.Name, err)
	}
	for i := range vols.Items {
		cached := &vols.Items[i]
		if _, done, err := holderDone(ctx, r.Client, cached); err != nil {
			return err
		} else if !done {
			continue
		}
		vol := &storagev1alpha1.Volume{}
		found, err := lookupIn(ctx, r.APIReader, vol, client.ObjectKeyFromObject(cached))
		if err != nil {
			return fmt.Errorf("reading volume %s: %w", cached.Name, err)
		}
		if !found || vol.UID != cached.UID || vol.Status.Holder == nil || *vol.Status.Holder != *cached.Status.Holder {
			continue
		}
		assignments, done, err := holderDone(ctx, r.APIReader, vol)
		if err != nil {
			return err
		}
		if !done {
			continue
		}
		if told, err := r.missingWritesTold(ctx, vol); err != nil {
			return err
		} else if !told {
			continue
		}
		if ready, err := r.closeRecords(ctx, vol, assignments); err != nil {
			return err
		} else if !ready {
			continue
		}
		// A patch takes the field away whoever set it, by hand too; an apply only takes away
		// what this controller owns.
		next := vol.DeepCopy()
		next.Status.Holder = nil
		err = r.Status().Patch(ctx, next, client.MergeFromWithOptions(vol, client.MergeFromWithOptimisticLock{}), client.FieldOwner(FieldManager))
		if err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return fmt.Errorf("clearing the holder of volume %s: %w", vol.Name, err)
		}
	}
	return nil
}

// holderDone returns the assignments read for closeRecords and reports whether
// nothing of the holder of vol is left on it, as reader shows it:
//  1. the Machine is gone or being deleted, or does not name the Volume any more, or
//     expects another one of its name
//  2. no assignment of it has the Volume on record. Unless the Machine stays, each is also
//     Revoked, as the record of one that is not could still get it
//  3. the Volume has no attachment
func holderDone(ctx context.Context, reader client.Reader, vol *storagev1alpha1.Volume) ([]runtimev1alpha1.MachineInstance, bool, error) {
	wants, stays, err := holderWants(ctx, reader, vol)
	if err != nil || wants {
		return nil, false, err
	}
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := reader.List(ctx, insts, client.InNamespace(vol.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(vol.Status.Holder.UID)}); err != nil {
		return nil, false, fmt.Errorf("listing the assignments of the holder of volume %s: %w", vol.Name, err)
	}
	for i := range insts.Items {
		a := &insts.Items[i]
		if a.Spec.Role != runtimev1alpha1.RoleAssignment {
			continue
		}
		if !stays && DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseRevoked ||
			slices.ContainsFunc(RecordOf(a), func(s Subject) bool { return s.VolumeUID == vol.UID }) {
			return nil, false, nil
		}
	}
	attached := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, attached, client.InNamespace(vol.Namespace), client.MatchingLabels{storagev1alpha1.LabelVolumeUID: string(vol.UID)}); err != nil {
		return nil, false, fmt.Errorf("listing the attachments of volume %s: %w", vol.Name, err)
	}
	return insts.Items, len(attached.Items) == 0, nil
}

// closeRecords makes a late record write of a pass that took the Volume lose.
// The pass read its assignment before taking the range. If it has written the
// entry since holderDone, this patch loses instead. A later pass must take a
// higher range, so the clear of this Volume version loses in turn.
func (r *Reconciler) closeRecords(ctx context.Context, vol *storagev1alpha1.Volume, assignments []runtimev1alpha1.MachineInstance) (bool, error) {
	mark := fmt.Sprintf("%s/%d", vol.UID, vol.Status.AttachmentEpoch)
	for i := range assignments {
		a := &assignments[i]
		if a.Spec.Role != runtimev1alpha1.RoleAssignment || DelegationEnding(a) || a.Annotations[runtimev1alpha1.AnnotationClearingVolume] == mark {
			continue
		}
		next := a.DeepCopy()
		metav1.SetMetaDataAnnotation(&next.ObjectMeta, runtimev1alpha1.AnnotationClearingVolume, mark)
		err := r.Patch(ctx, next, client.MergeFromWithOptions(a, client.MergeFromWithOptimisticLock{}), client.FieldOwner(FieldManager))
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("marking assignment %s before clearing the holder of volume %s: %w", a.Name, vol.Name, err)
		}
	}
	return true, nil
}

// missingWritesTold reports whether vol says itself what the cells of its holder say of its
// last writes. Nobody else gets it before that: the lifecycle controller writes it, which
// brings the next pass. The assignments are read after the attachments are gone, as a cell
// says it before it gives one back.
func (r *Reconciler) missingWritesTold(ctx context.Context, vol *storagev1alpha1.Volume) (bool, error) {
	insts := &runtimev1alpha1.MachineInstanceList{}
	if err := r.APIReader.List(ctx, insts, client.InNamespace(vol.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: string(vol.Status.Holder.UID)}); err != nil {
		return false, fmt.Errorf("listing the assignments of the holder of volume %s: %w", vol.Name, err)
	}
	for i := range insts.Items {
		e := insts.Items[i].Status.Execution
		if e != nil && slices.ContainsFunc(e.MissingWrites, func(w runtimev1alpha1.MissingWrites) bool {
			return w.VolumeUID == vol.UID && !storagev1alpha1.TellsMissingWrites(vol, w.Epoch)
		}) {
			return false, nil
		}
	}
	return true, nil
}

// accepted reports whether grant stands, and its backend has what it delegates.
func accepted(grant client.Object) bool {
	return grant != nil && grant.GetDeletionTimestamp().IsZero() && meta.IsStatusConditionTrue(GrantConditions(grant), runtimev1alpha1.ConditionDelegated)
}
