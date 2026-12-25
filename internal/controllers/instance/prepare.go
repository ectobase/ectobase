// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"errors"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// A delegated Machine migrates live between cells with two assignments (models/tla,
// Handover). The instance above its epoch holds the place, as for an offline move. Once
// that has a host, the range after it is prepared at every backend, beside the one that
// is valid, for the cell of that place. It becomes valid when that cell promotes the guest
// it received. Until then nothing of it lets anybody write.

// source is the assignment that a prepared range takes over from.
type source struct {
	assignment *runtimev1alpha1.MachineInstance
	grants     []client.Object // its base grants
	attempt    string
}

// PreparedEpoch is the epoch of the assignment that a delegated Machine's live migration
// prepares, or 0: the one after its target, which holds the place. It is m's own epoch once
// it took over.
func PreparedEpoch(m *computev1alpha1.Machine) int64 {
	st := m.Status.Migration
	if !Delegated(m) || !computev1alpha1.MigrationActive(st) || st.Mode != computev1alpha1.MigrationModeLive {
		return 0
	}
	return st.TargetEpoch + 1
}

// prepare brings the assignment in line that the live migration of m prepares beside a,
// whose base grants are grants. Volumes and interfaces do not change meanwhile, on
// either of the two. placed: its first run has a host, so nothing has to hold the place
// any more.
func (r *Reconciler) prepare(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, grants []client.Object) (placed bool, err error) {
	epoch := PreparedEpoch(m)
	if epoch <= m.Status.Epoch || KeptTarget(m) == 0 {
		return false, nil
	}
	upTo, err := runtimev1alpha1.DelegatedRangeEnd(epoch, runtimev1alpha1.MaxDelegatedMachineEpoch)
	if err != nil {
		return false, err // the lifecycle controller does not start such an attempt
	}
	next := m.DeepCopy()
	next.Status.Epoch, next.Status.DelegatedUpToEpoch = epoch, upTo
	from := &source{assignment: a, grants: grants, attempt: m.Status.Migration.AttemptID}
	p := &runtimev1alpha1.MachineInstance{}
	found, err := lookupIn(ctx, r.APIReader, p, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch)})
	if err != nil {
		return false, fmt.Errorf("reading the prepared assignment of epoch %d: %w", epoch, err)
	}
	if !found {
		if ok, err := r.mayPrepare(ctx, m, a, grants); err != nil || !ok {
			return false, err
		}
		if p, err = r.assign(ctx, next, nil, next.Spec.Volumes, next.Spec.Interfaces, from); err != nil {
			return false, err
		}
	}
	placed = p.Status.Execution != nil && p.Status.Execution.HostRef != nil
	switch {
	case !ownedBy(p, m.UID) || !p.DeletionTimestamp.IsZero() || DelegationEnding(p):
		return placed, nil // the lifecycle controller waits for its end
	case DelegationPhaseOf(p) == runtimev1alpha1.DelegationPhaseActive:
		_, err := r.freeze(ctx, next, p)
		return placed, err
	}
	pass, err := r.grantSubjects(ctx, next, p, from)
	if err != nil || pass.assignment == nil || Undelegated(pass.assignment, pass.grants) != "" || len(RecordOf(pass.assignment)) == 0 {
		return placed, err
	}
	return placed, r.records().Update(ctx, pass.assignment, func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Phase = runtimev1alpha1.DelegationPhaseActive })
}

// mayPrepare: m's attempt still waits for its target, which has a host, and a has all that
// m names and nothing else. What comes or goes on a is settled first: both cells have to
// know the same subjects.
func (r *Reconciler) mayPrepare(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, grants []client.Object) (bool, error) {
	if m.Status.Migration.Phase != computev1alpha1.MigrationPhasePreparing || Undelegated(a, grants) != "" ||
		len(grants) != len(RecordOf(a)) || !sameSubjects(m, a) {
		return false, nil
	}
	target := &runtimev1alpha1.MachineInstance{}
	found, err := r.lookup(ctx, target, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, m.Status.Migration.TargetEpoch)})
	if err != nil || !found || target.Status.HostRef == nil || target.Spec.CellRef == nil {
		return false, err
	}
	live, err := r.live(ctx, client.ObjectKeyFromObject(m), m.UID)
	if err != nil || live == nil {
		return false, err
	}
	st := live.Status.Migration
	return live.DeletionTimestamp.IsZero() && live.Status.Epoch == m.Status.Epoch && computev1alpha1.MigrationActive(st) &&
		st.AttemptID == m.Status.Migration.AttemptID && st.Phase == computev1alpha1.MigrationPhasePreparing, nil
}

// sameSubjects: a names the volumes and interfaces that m does.
func sameSubjects(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) bool {
	return len(m.Spec.Volumes) == len(a.Spec.Volumes) && len(m.Spec.Interfaces) == len(a.Spec.Interfaces) &&
		len(volumesOf(m, a)) == len(a.Spec.Volumes) && len(interfacesOf(m, a)) == len(a.Spec.Interfaces)
}

func volumesOf(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) []computev1alpha1.MachineVolume {
	return slices.DeleteFunc(slices.Clone(m.Spec.Volumes), func(v computev1alpha1.MachineVolume) bool {
		return !slices.ContainsFunc(a.Spec.Volumes, func(has runtimev1alpha1.InstanceVolume) bool { return has.Name == v.Name })
	})
}

func interfacesOf(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) []computev1alpha1.MachineInterface {
	return slices.DeleteFunc(slices.Clone(m.Spec.Interfaces), func(i computev1alpha1.MachineInterface) bool {
		return !slices.ContainsFunc(a.Spec.Interfaces, func(has runtimev1alpha1.InstanceInterface) bool { return has.Name == i.Name })
	})
}

// frozen: m's live migration between cells has begun, so its assignments keep the volumes
// and interfaces they have.
func (r *Reconciler) frozen(ctx context.Context, m *computev1alpha1.Machine) (bool, error) {
	if epoch := PreparedEpoch(m); epoch <= m.Status.Epoch {
		return false, nil
	}
	found, err := lookupIn(ctx, r.APIReader, &runtimev1alpha1.MachineInstance{}, client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, PreparedEpoch(m))})
	return found, err
}

// freeze applies the assignment a of m with nothing changed but its power: no volume or
// interface comes. One that m names no more goes from the spec, and the rest of it once the
// migration is over.
func (r *Reconciler) freeze(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (*subjectsPass, error) {
	p := &subjectsPass{refused: refusals{}, networks: refusals{}}
	var err error
	if p.assignment, err = r.assign(ctx, m, a, volumesOf(m, a), interfacesOf(m, a), nil); err != nil {
		return nil, err
	}
	p.grants, err = r.records().BaseGrants(ctx, a)
	return p, err
}

// grantFrom is the grant of the source that the grant of s takes over from, "" if there is
// none.
func (f *source) grantFrom(s Subject) types.UID {
	if f == nil {
		return ""
	}
	for _, had := range RecordOf(f.assignment) {
		if had.VolumeUID != s.VolumeUID || had.Pool != s.Pool || had.Interface != s.Interface || had.Plugin != s.Plugin {
			continue
		}
		for _, g := range f.grants {
			if had.Of(f.assignment, g) {
				return g.GetUID()
			}
		}
	}
	return ""
}

// again is when a pass is repeated whose write met a change.
func again(err error) (*ctrl.Result, error) {
	if errors.Is(err, errEpochRace) || apierrors.IsConflict(err) || err != nil && applyutil.IsGone(err) {
		return &ctrl.Result{RequeueAfter: epochRetry}, nil
	}
	return nil, err
}
