// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
// The epochs after the attachment's own that go to a cell (DelegatedEpochs) are
// taken by the same write, so none is handed out again.
func (r *Reconciler) allocate(ctx context.Context, m *computev1alpha1.Machine, key client.ObjectKey) (VolumeGrant, *VolumeIssue, error) {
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
	upTo, err := runtimev1alpha1.DelegatedRangeEnd(next, runtimev1alpha1.MaxDelegatedVolumeEpoch)
	if err != nil {
		return VolumeGrant{}, &VolumeIssue{Reason: computev1alpha1.ReasonEpochsExhausted, Message: err.Error()}, nil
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
