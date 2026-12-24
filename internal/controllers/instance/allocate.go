// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
)

// errEpochRace ends a reconcile whose Volume changed between the read and
// the apply of its next attachment epoch. The Machine is reconciled again
// shortly; the epoch, had it been taken, would have been a gap.
var errEpochRace = errors.New("the Volume changed while its next attachment epoch was taken")

// machineVolumes is what the instance controller decided for a Machine's
// volumeRef volumes.
type machineVolumes struct {
	// grants are the VolumeAttachments to apply, by machine volume name.
	grants map[string]VolumeGrant
	// issues are why the other volumes have no attachment yet, in volume order.
	issues []VolumeIssue
	// foreign is set while an attachment of an earlier incarnation of the
	// Machine holds a name; the Machine is reconciled again after foreignRetry.
	foreign bool
}

// volumeGrants decides the VolumeAttachment of epoch for each of m's
// volumeRef volumes:
//   - an existing attachment of this Machine keeps its epoch and Volume UID,
//     and its pool label follows the Volume's placement
//   - an attachment being deleted, naming another Volume, granting an
//     earlier incarnation of its Volume (its volume-uid label is not the live
//     Volume's UID, or the Volume is gone), or of an earlier incarnation of
//     the Machine, is waited for (VolumeReleasing). prune deletes one that
//     names another Volume or an earlier incarnation of it.
//   - otherwise the Volume must exist (VolumeNotFound) and no other Machine
//     may hold it (VolumeInUse); the attachment then takes the Volume's next
//     epoch (see allocate)
func (r *Reconciler) volumeGrants(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (machineVolumes, error) {
	out := machineVolumes{grants: map[string]VolumeGrant{}}
	for _, mv := range m.Spec.Volumes {
		if mv.VolumeRef == nil {
			continue
		}
		volumeKey := client.ObjectKey{Namespace: m.Namespace, Name: mv.VolumeRef.Name}
		name := GrantName(m, epoch, mv.Name)
		va := &runtimev1alpha1.VolumeAttachment{}
		found, err := r.lookup(ctx, va, client.ObjectKey{Namespace: m.Namespace, Name: name})
		if err != nil {
			return out, err
		}
		if !found {
			// The cache may not show an attachment created moments ago. A
			// new epoch would be applied onto it, so the apiserver decides
			// whether there is one before an epoch is taken.
			if found, err = lookupIn(ctx, r.APIReader, va, client.ObjectKey{Namespace: m.Namespace, Name: name}); err != nil {
				return out, err
			}
		}
		switch {
		case found && !ownedBy(va, m.UID):
			out.foreign = true
			out.issues = append(out.issues, VolumeIssue{Volume: mv.Name, Reason: computev1alpha1.ReasonVolumeReleasing,
				Message: fmt.Sprintf("attachment %s belongs to an earlier incarnation of this Machine", name)})
			continue
		case found && (!va.DeletionTimestamp.IsZero() || va.Spec.VolumeRef.Name != mv.VolumeRef.Name):
			out.issues = append(out.issues, VolumeIssue{Volume: mv.Name, Reason: computev1alpha1.ReasonVolumeReleasing,
				Message: fmt.Sprintf("attachment %s is being released", name)})
			continue
		case found:
			g := VolumeGrant{
				UID:       va.UID,
				Epoch:     va.Spec.Epoch,
				VolumeUID: types.UID(va.Labels[storagev1alpha1.LabelVolumeUID]),
				Pool:      va.Labels[storagev1alpha1.LabelVolumePool],
			}
			vol := &storagev1alpha1.Volume{}
			exists, err := r.lookup(ctx, vol, volumeKey)
			if err != nil {
				return out, err
			}
			if !exists || vol.UID != g.VolumeUID {
				// The cache may not show the Volume yet; the apiserver decides.
				if exists, err = lookupIn(ctx, r.APIReader, vol, volumeKey); err != nil {
					return out, err
				}
			}
			if !exists || vol.UID != g.VolumeUID {
				// The attachment grants an incarnation of the Volume that is
				// gone: the Volume was deleted, and maybe re-created under
				// its name. A gone Volume had no attachment published (its
				// volumeprovider keeps it until none is left), so the
				// attachment is released: prune deletes it, as it is not
				// kept, and the next pass allocates one of the live Volume.
				out.issues = append(out.issues, VolumeIssue{Volume: mv.Name, Reason: computev1alpha1.ReasonVolumeReleasing,
					Message: fmt.Sprintf("attachment %s grants an earlier incarnation of Volume %s", name, mv.VolumeRef.Name)})
				continue
			}
			if p := PlacedPool(vol); p != "" {
				g.Pool = p
			}
			if ref := va.Spec.StorageProviderRef; ref != nil {
				// Set once: the grant keeps its provider.
				g.Pool, g.PoolUID = ref.Name, ref.UID
			}
			out.grants[mv.Name] = g
			continue
		}

		g, issue, err := r.allocate(ctx, m, volumeKey, 0)
		if err != nil {
			return out, err
		}
		if issue != nil {
			issue.Volume = mv.Name
			out.issues = append(out.issues, *issue)
			continue
		}
		out.grants[mv.Name] = g
	}
	return out, r.storageProviders(ctx, out.grants)
}

// leaving lists the volumes of m that its instance at epoch, which opts expands,
// is to do without for now: their attachment is on its way out, being deleted
// or of another Volume than m names now, while a guest may use it. A computelet
// takes a disk from a guest that runs only when its instance no longer names
// it, never because a grant is being deleted, so without this the attachment
// would stay, and with it the volume's next one. The instance names the volume
// again in the pass that applies that one.
//
// A guest never starts without a disk m asks for: a volume is taken only from
// a guest that runs, as the cell reports it of the instance as central has it
// now, power and all. Any other instance names all of m's volumes, and waits
// for their grants; its host lets an attachment go that is being deleted, as
// no guest uses it. The boot volume, m's first, is never taken from a guest,
// nor is a volume from a migration's target.
func (r *Reconciler) leaving(ctx context.Context, m *computev1alpha1.Machine, epoch int64, opts InstanceOptions) (sets.Set[string], error) {
	if opts.Role != runtimev1alpha1.RoleActive || opts.PowerOff || instancePower(m.Spec.Power) == runtimev1alpha1.PowerOff {
		return nil, nil
	}
	out := sets.New[string]()
	for i, mv := range m.Spec.Volumes {
		if i == 0 || mv.VolumeRef == nil {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		found, err := r.lookup(ctx, va, client.ObjectKey{Namespace: m.Namespace, Name: GrantName(m, epoch, mv.Name)})
		if err != nil {
			return nil, err
		}
		if found && ownedBy(va, m.UID) && (!va.DeletionTimestamp.IsZero() || va.Spec.VolumeRef.Name != mv.VolumeRef.Name) {
			out.Insert(mv.Name)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	inst := &runtimev1alpha1.MachineInstance{}
	found, err := lookupIn(ctx, r.APIReader, inst, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch)})
	if err != nil || !found || !ownedBy(inst, m.UID) || inst.Spec.Power == runtimev1alpha1.PowerOff ||
		(inst.Status.State != runtimev1alpha1.InstanceStateRunning && inst.Status.State != runtimev1alpha1.InstanceStatePaused) {
		return nil, err
	}
	// The state of an earlier generation may be that of an earlier power-on. A
	// volume the instance does not name already is not given to it meanwhile.
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady); c == nil || c.ObservedGeneration != inst.Generation {
		for _, v := range inst.Spec.Volumes {
			out.Delete(v.Name)
		}
	}
	return out, nil
}

// storageProviders gives each placed grant without a storage provider its
// pool's UID, read past the cache: the reference is set once, so a pool
// recreated under its name must not be named by its predecessor's UID. A
// pool not found leaves the grant without one, until it exists.
func (r *Reconciler) storageProviders(ctx context.Context, grants map[string]VolumeGrant) error {
	for name, g := range grants {
		if g.Pool == "" || g.PoolUID != "" {
			continue
		}
		pool := &storagev1alpha1.VolumePool{}
		switch err := r.APIReader.Get(ctx, client.ObjectKey{Name: g.Pool}, pool); {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return fmt.Errorf("reading volume pool %s: %w", g.Pool, err)
		}
		g.PoolUID = pool.UID
		grants[name] = g
	}
	return nil
}

// allocate gives m a new attachment of the Volume at key. Past the cache, it
// checks that the Volume exists, is not being deleted, and is held by no
// other Machine (SingleWriter, see Holders: an attachment being deleted
// still holds it, until the host and the backend have let it go). Then it takes the Volume's next attachment
// epoch by a status apply guarded by the resourceVersion it read.
//
// A Volume that changed in between returns errEpochRace. An epoch whose
// attachment is never created stays a gap, which ERI §7.2 allows: the
// counter only has to be monotonic. The single worker of the instance
// controller serializes the check and the create within one process. The
// backend's epoch rules are the net behind it.
//
// delegate is how many epochs after the attachment's own go to a cell
// (DelegatedEpochs, or 0): the same write takes them, so none is handed out
// again.
func (r *Reconciler) allocate(ctx context.Context, m *computev1alpha1.Machine, key client.ObjectKey, delegate int64) (VolumeGrant, *VolumeIssue, error) {
	vol := &storagev1alpha1.Volume{}
	if err := r.APIReader.Get(ctx, key, vol); err != nil {
		if apierrors.IsNotFound(err) {
			return VolumeGrant{}, volumeNotFound(key.Name), nil
		}
		return VolumeGrant{}, nil, fmt.Errorf("reading volume %s: %w", key.Name, err)
	}
	if !vol.DeletionTimestamp.IsZero() {
		return VolumeGrant{}, volumeNotFound(key.Name), nil
	}

	// Read after the Volume, whose resourceVersion guards the write below: an epoch
	// that m's next epoch took is either in the counter read above, and then m is
	// past this one, or it changes the Volume. So a volume's epochs are in the
	// order of its Machine's, also if this pass is of a deposed controller.
	if ok, err := r.expandable(ctx, m); err != nil {
		return VolumeGrant{}, nil, err
	} else if !ok {
		return VolumeGrant{}, nil, fmt.Errorf("volume %s: %w", key.Name, errEpochRace)
	}

	attached := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.APIReader.List(ctx, attached, client.InNamespace(m.Namespace),
		client.MatchingLabels{storagev1alpha1.LabelVolumeUID: string(vol.UID)}); err != nil {
		return VolumeGrant{}, nil, fmt.Errorf("listing the attachments of volume %s: %w", key.Name, err)
	}
	if holders := Holders(attached.Items, m.UID); len(holders) > 0 {
		return VolumeGrant{}, &VolumeIssue{Reason: computev1alpha1.ReasonVolumeInUse, Message: InUseMessage(key.Name, holders)}, nil
	}

	next := vol.Status.AttachmentEpoch + 1
	upTo := next
	if delegate > 0 {
		var err error
		if upTo, err = runtimev1alpha1.DelegatedRangeEnd(next, runtimev1alpha1.MaxDelegatedVolumeEpoch); err != nil {
			return VolumeGrant{}, &VolumeIssue{Reason: computev1alpha1.ReasonEpochsExhausted, Message: err.Error()}, nil
		}
	}
	counter := storageac.Volume(vol.Name, vol.Namespace).
		WithResourceVersion(vol.ResourceVersion).
		WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(upTo))
	if err := r.Status().Apply(ctx, counter, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return VolumeGrant{}, nil, fmt.Errorf("volume %s: %w", key.Name, errEpochRace)
		}
		return VolumeGrant{}, nil, fmt.Errorf("taking the next attachment epoch of volume %s: %w", key.Name, err)
	}
	return VolumeGrant{Epoch: next, VolumeUID: vol.UID, Pool: PlacedPool(vol)}, nil, nil
}

func volumeNotFound(volume string) *VolumeIssue {
	return &VolumeIssue{Reason: computev1alpha1.ReasonVolumeNotFound, Message: fmt.Sprintf("Volume %s does not exist", volume)}
}
