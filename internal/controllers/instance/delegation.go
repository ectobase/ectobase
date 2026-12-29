// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/index"
)

// ineligibleRetry is how soon a Machine that cannot be delegated is looked at
// again without an event: a provider's Lease and its reports send none.
const ineligibleRetry = 15 * time.Second

// FinalizerRelease holds a Machine being deleted until what it holds at the
// backends is released (see the lifecycle controller). A delegated Machine
// has it before its first epoch, so its assignment never outlives it: only
// the Machine's Fence and its next epoch end a delegation that its cell does
// not answer for.
const FinalizerRelease = "compute.ectobase.dev/fence-release"

// start takes the first epoch of m, and its range, in one write, once m is held and can be
// delegated. Until then it takes no epoch and says why.
func (r *Reconciler) start(ctx context.Context, m *computev1alpha1.Machine) (ctrl.Result, bool, error) {
	epoch := NextEpoch(m)
	refused, err := r.Ineligible(ctx, m, epoch)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if refused != nil {
		res, err := r.applyStatus(ctx, projectStatus(m, nil, nil, nil, nil, nil, metav1.Now(), refused))
		return sooner(res, ineligibleRetry), false, err
	}
	if held, err := r.hold(ctx, m); err != nil || !held {
		return ctrl.Result{RequeueAfter: epochRetry}, false, err
	}
	upTo, err := runtimev1alpha1.DelegatedRangeEnd(epoch, runtimev1alpha1.MaxDelegatedMachineEpoch)
	if err != nil {
		return ctrl.Result{}, false, err // Ineligible said it fits
	}
	if err := r.initEpoch(ctx, m, epoch, upTo); err != nil {
		return ctrl.Result{RequeueAfter: epochRetry}, false, ignoreStale(err)
	}
	return ctrl.Result{}, true, nil
}

// ignoreStale drops the errors of a write whose object changed, or went,
// since it was read: the pass is repeated.
func ignoreStale(err error) error {
	if apierrors.IsConflict(err) || applyutil.IsGone(err) {
		return nil
	}
	return err
}

// sooner is res, looked at again within d.
func sooner(res ctrl.Result, d time.Duration) ctrl.Result {
	if res.RequeueAfter <= 0 || res.RequeueAfter > d {
		res.RequeueAfter = d
	}
	return res
}

// delegated realizes the delegated epoch of m, in the order of the contracts
// note §2.2: the assignment, then per subject its range, the record, and the
// base grant made from the record; then, once every backend accepted, the
// phase Active. Each step goes by what the apiserver shows, so a pass that
// ended anywhere is resumed by the next. From Revoking on the record is
// frozen and the lifecycle controller's, and nothing is granted.
func (r *Reconciler) delegated(ctx context.Context, m *computev1alpha1.Machine) (ctrl.Result, error) {
	epoch := m.Status.Epoch
	key := client.ObjectKey{Namespace: m.Namespace, Name: InstanceName(m, epoch)}
	a := &runtimev1alpha1.MachineInstance{}
	found, err := r.lookup(ctx, a, key)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !found || !ownedBy(a, m.UID) || !a.DeletionTimestamp.IsZero() || DelegationEnding(a) || PreparedEpoch(m) > epoch {
		// Past the cache, but for one that it shows standing: grantSubjects reads
		// that again, after its grants, before it does anything with it.
		a = &runtimev1alpha1.MachineInstance{}
		if found, err = lookupIn(ctx, r.APIReader, a, key); err != nil {
			return ctrl.Result{}, fmt.Errorf("reading assignment %s: %w", key.Name, err)
		}
	}
	if found && !ownedBy(a, m.UID) {
		ctrl.LoggerFrom(ctx).Info("assignment belongs to an earlier incarnation of this Machine; waiting for its removal", "instance", key.Name)
		return ctrl.Result{RequeueAfter: foreignRetry}, nil
	}
	if !found {
		// A lagging cache may show an epoch that is over, whose assignment
		// has gone.
		live := &computev1alpha1.Machine{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(m), live); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if live.UID != m.UID || live.Status.Epoch != epoch || !live.DeletionTimestamp.IsZero() {
			return ctrl.Result{RequeueAfter: epochRetry}, nil
		}
		if a, err = r.assign(ctx, m, nil, m.Spec.Volumes, m.Spec.Interfaces, nil); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !a.DeletionTimestamp.IsZero() || DelegationEnding(a) {
		return r.delegationEnding(ctx, m, a)
	}

	frozen, err := r.frozen(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	var p *subjectsPass
	if frozen {
		p, err = r.freeze(ctx, m, a)
	} else {
		p, err = r.grantSubjects(ctx, m, a, nil)
	}
	switch {
	case errors.Is(err, errEpochRace), apierrors.IsConflict(err), err != nil && applyutil.IsGone(err):
		// Something changed since it was read: the next pass goes by that.
		return ctrl.Result{RequeueAfter: epochRetry}, nil
	case err != nil:
		return ctrl.Result{}, err
	case p.assignment == nil:
		return ctrl.Result{RequeueAfter: epochRetry}, nil
	}

	if err := r.activate(ctx, p); err != nil {
		if errors.Is(err, errEpochRace) {
			err = nil
		}
		return ctrl.Result{RequeueAfter: epochRetry}, ignoreStale(err)
	}
	a = p.assignment
	why := Undelegated(a, p.grants)
	// What comes of its next place, for a move, holds nothing back of the assignment's.
	var targetStop *ctrl.Result
	var targetErr error
	if target := MigrationTarget(m); target > 0 && !frozen {
		targetStop, targetErr = r.expandPlace(ctx, m, target, a)
	}
	placed, err := r.prepare(ctx, m, a, p.grants)
	if retry, err := again(err); retry != nil || err != nil {
		targetStop, targetErr = retry, errors.Join(targetErr, err)
	}
	keep := placeHeld(m, a)
	if placed {
		keep = 0
	}
	if err := r.pruneEpochs(ctx, m, epoch, keep); err != nil {
		return ctrl.Result{}, err
	}

	ready := &metav1.Condition{Type: computev1alpha1.ConditionDelegationReady, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonDelegated,
		Message: fmt.Sprintf("epochs %d to %d are delegated to the Machine's cell", a.Spec.Epoch+1, a.Spec.Delegation.UpToEpoch)}
	if DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseActive {
		if ready = p.refused.condition(); ready == nil {
			ready = &metav1.Condition{Type: computev1alpha1.ConditionDelegationReady, Status: metav1.ConditionFalse,
				Reason: computev1alpha1.ReasonDelegationPreparing, Message: why}
		}
	}
	volumesReady, networkReady := p.conditions()
	res, err := r.applyStatus(ctx, projectStatus(m, a, p.grants, &volumesReady, networkReady, refusedVolumes(a), metav1.Now(), ready, localEpochs(a), r.liveMigratable(m, a, p.grants), networkChangePending(m, p.grants)))
	if len(p.refused) > 0 || p.noClass != nil {
		res = sooner(res, ineligibleRetry)
	}
	if p.waits {
		res = sooner(res, foreignRetry)
	}
	if targetStop != nil && targetStop.RequeueAfter > 0 {
		res = sooner(res, targetStop.RequeueAfter)
	}
	return res, errors.Join(err, targetErr)
}

// activate writes the phase Active of p's assignment once every backend accepted
// all of its record. That is decided on the grants and then the assignment, in
// that order, as the apiserver shows them after the last write to any of them.
// An assignment that went, or whose delegation is being ended, is errEpochRace.
func (r *Reconciler) activate(ctx context.Context, p *subjectsPass) error {
	due := func() bool {
		return DelegationPhaseOf(p.assignment) == runtimev1alpha1.DelegationPhasePreparing && len(RecordOf(p.assignment)) > 0 && Undelegated(p.assignment, p.grants) == ""
	}
	if !due() {
		return nil
	}
	if p.wrote {
		if err := r.readAgain(ctx, p); err != nil {
			return err
		}
		if p.assignment == nil {
			return errEpochRace
		}
		if !due() {
			return nil
		}
	}
	return r.records().Update(ctx, p.assignment, func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Phase = runtimev1alpha1.DelegationPhaseActive })
}

// readAgain reads p's grants and then its assignment past the cache.
func (r *Reconciler) readAgain(ctx context.Context, p *subjectsPass) (err error) {
	if p.assignment, p.grants, err = r.records().grantsThenRecord(ctx, p.assignment, false); err != nil {
		return err
	}
	if p.assignment != nil && DelegationEnding(p.assignment) {
		p.assignment = nil
	}
	p.wrote = false
	return nil
}

// delegationEnding is the pass at an epoch whose delegation is being ended:
// it grants nothing and only shows how far that got. Once it is Revoked, what
// keeps the Machine from its next epoch, if anything, goes first.
func (r *Reconciler) delegationEnding(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	if err := r.pruneEpochs(ctx, m, m.Status.Epoch, placeHeld(m, a)); err != nil {
		return ctrl.Result{}, err
	}
	var ready *metav1.Condition
	if DelegationPhaseOf(a) == runtimev1alpha1.DelegationPhaseRevoked {
		var err error
		if ready, err = r.Ineligible(ctx, m, NextEpoch(m)); err != nil {
			return ctrl.Result{}, err
		}
	}
	refused := ready != nil
	if !refused {
		ready = &metav1.Condition{Type: computev1alpha1.ConditionDelegationReady, Status: metav1.ConditionFalse,
			Reason: computev1alpha1.ReasonDelegationRevoking, Message: revokingMessage(a)}
	}
	network := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionNetworkReady).DeepCopy()
	grants, err := baseGrants(ctx, r.Client, a, index.MachineUID.Is(string(m.UID)))
	if err != nil {
		return ctrl.Result{}, err
	}
	res, err := r.applyStatus(ctx, projectStatus(m, a, grants, nil, network, refusedVolumes(a), metav1.Now(), ready, localEpochs(a), r.liveMigratable(m, a, grants), networkChangePending(m, grants)))
	if refused {
		res = sooner(res, ineligibleRetry)
	}
	return res, err
}

func revokingMessage(a *runtimev1alpha1.MachineInstance) string {
	d := a.Status.Delegation
	switch {
	case d == nil || !DelegationEnding(a):
		return fmt.Sprintf("the delegation of epoch %d is about to be ended: its assignment is being deleted", a.Spec.Epoch)
	case d.Phase == runtimev1alpha1.DelegationPhaseRevoked:
		return fmt.Sprintf("the delegation of epoch %d has ended", a.Spec.Epoch)
	case d.RevokeReason != "":
		return fmt.Sprintf("ending the delegation of epoch %d by a Fence of its whole range (%s)", a.Spec.Epoch, d.RevokeReason)
	}
	return fmt.Sprintf("ending the delegation of epoch %d by releasing its grants", a.Spec.Epoch)
}

// localEpochs is the assignment's LocalEpochsAvailable for its Machine, nil
// while the cell reported none.
func localEpochs(a *runtimev1alpha1.MachineInstance) *metav1.Condition {
	return passedOn(a, runtimev1alpha1.ConditionLocalEpochsAvailable, computev1alpha1.ConditionLocalEpochsAvailable)
}

// refusedVolumes is the assignment's VolumesAuthorized for its Machine, nil while
// no volume of the epoch that its cell runs is refused.
func refusedVolumes(a *runtimev1alpha1.MachineInstance) *metav1.Condition {
	return passedOn(a, runtimev1alpha1.ConditionVolumesAuthorized, computev1alpha1.ConditionVolumesAuthorized)
}

func (r *Reconciler) liveMigratable(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, grants []client.Object) *metav1.Condition {
	if r.LiveMigratable == nil {
		return nil
	}
	return r.LiveMigratable(m, a, grants)
}

// passedOn is a's condition of the type from as one of the type to, nil without it.
func passedOn(a *runtimev1alpha1.MachineInstance, from, to string) *metav1.Condition {
	c := meta.FindStatusCondition(a.Status.Conditions, from)
	if c == nil {
		return nil
	}
	return &metav1.Condition{Type: to, Status: c.Status, Reason: c.Reason, Message: c.Message}
}

func (r *Reconciler) records() Records {
	return Records{Client: r.Client, Reader: r.APIReader, Owner: client.FieldOwner(FieldManager)}
}

// assign applies m's assignment at its epoch with the volumes and interfaces
// given, held by FinalizerDelegation from its create. a is the assignment as
// read, nil to create it, and from what it is created to take over from, nil for
// nothing: that never changes. It returns the assignment as the apiserver has it:
// a itself if that shows all of it already, else what the write was answered with.
func (r *Reconciler) assign(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance,
	volumes []computev1alpha1.MachineVolume, interfaces []computev1alpha1.MachineInterface, from *source) (*runtimev1alpha1.MachineInstance, error) {
	epoch, existing := m.Status.Epoch, a
	if existing == nil {
		existing = &runtimev1alpha1.MachineInstance{}
	}
	opts, err := r.carried(ctx, m, existing, a != nil)
	if err != nil {
		return nil, err
	}
	delegation := runtimeac.EpochDelegation().WithUpToEpoch(m.Status.DelegatedUpToEpoch)
	if d := existing.Spec.Delegation; d != nil && d.From != nil {
		delegation.WithFrom(runtimeac.DelegationSource().WithAssignmentUID(d.From.AssignmentUID))
	} else if a == nil && from != nil {
		delegation.WithFrom(runtimeac.DelegationSource().WithAssignmentUID(from.assignment.UID))
		opts.MigrationGroup, opts.ReceiveAttemptID = from.assignment.Status.HostMigrationGroup, from.attempt
	}
	class, err := r.resolveClass(ctx, m, epoch, existing, a != nil)
	if err != nil {
		return nil, err
	}
	listed := m.DeepCopy()
	listed.Spec.Volumes, listed.Spec.Interfaces = volumes, interfaces
	inst := ExpandInstance(listed, epoch, class, opts).WithFinalizers(runtimev1alpha1.FinalizerDelegation)
	inst.Spec.WithDelegation(delegation)
	if a != nil {
		// Never create it again: its delegation may have ended meanwhile.
		inst.WithUID(a.UID)
	}
	if a != nil && shows(a, inst) {
		return a, nil
	}
	if err := r.Apply(ctx, inst, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return nil, fmt.Errorf("applying assignment %s: %w", *inst.Name, err)
	}
	got := &runtimev1alpha1.MachineInstance{}
	if err := applyutil.Convert(inst, got); err != nil {
		return nil, fmt.Errorf("reading the answer for assignment %s: %w", *inst.Name, err)
	}
	return got, nil
}

// subjectsPass is what a pass made of m's volumes and interfaces.
type subjectsPass struct {
	// assignment and grants are as the apiserver showed them last: by a read, the
	// grants first, or in its answer to a write. assignment is nil if it went, or
	// its delegation is being ended.
	assignment *runtimev1alpha1.MachineInstance
	grants     []client.Object
	// wrote is set if the pass wrote to one of them since it read them (see activate).
	wrote bool
	// issues are why volumes have no grant, in the Machine's order.
	issues []VolumeIssue
	// refused is why subjects were not recorded, networks the interfaces'
	// share of it.
	refused, networks refusals
	noClass           *ClassNotFoundError
	// waits is set while a name is held that sends no event.
	waits bool
	// foreign are the Volumes that m names and is not the holder of: no attachment is
	// created for one.
	foreign map[types.UID]bool
}

// conditions are the Machine's VolumesReady and NetworkReady.
func (p *subjectsPass) conditions() (volumes metav1.Condition, network *metav1.Condition) {
	var vols []runtimev1alpha1.VolumeAttachment
	var nets []runtimev1alpha1.NetworkAttachment
	for _, g := range p.grants {
		switch g := g.(type) {
		case *runtimev1alpha1.VolumeAttachment:
			vols = append(vols, *g)
		case *runtimev1alpha1.NetworkAttachment:
			nets = append(nets, *g)
		}
	}
	volumes = VolumesReady(p.issues)
	if c := VolumesUnserved(vols); c != nil && len(p.issues) == 0 {
		volumes = *c
	}
	if p.noClass != nil {
		return volumes, ClassNotFound(p.noClass)
	}
	if reason, message := p.networks.first(); reason != "" {
		return volumes, &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
	}
	return volumes, NetworkReady(nets)
}

// grantSubjects brings the record of the assignment a, its spec and its base
// grants in line with m's volumes and interfaces. A subject is in the record
// before its grant is created, and the grant is created from the record. What
// m no longer names is released (see Records.Settle).
//
// While the delegation is Preparing the assignment's spec names everything m
// does: the first execution waits for all of it. Once it is Active, a volume
// or interface is added to the spec only with its entry. One that cannot be
// delegated is not added, and does not hold back the next execution.
//
// An entry of a Volume that has another holder, or none, is of a pass that ended
// between the entry and its grant, and went on after others had the Volume. Its epochs
// are given back, and m starts anew with that Volume. But a grant that the backend has
// accepted is what m uses: it stays, and if the Volume has no holder, m is it again.
//
// The grants of a range that is prepared name those of from that they take over from.
func (r *Reconciler) grantSubjects(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, from *source) (*subjectsPass, error) {
	p := &subjectsPass{refused: refusals{}, networks: refusals{}, foreign: map[types.UID]bool{}}
	volumes := map[string]*storagev1alpha1.Volume{} // by machine volume, those that are there
	names := map[types.UID]string{}                 // the grant each Volume wants
	current, err := r.machineVolumes(ctx, m)
	if err != nil {
		return nil, err
	}
	for i, mv := range m.Spec.Volumes {
		if vol := current[i]; notThere(mv, vol) == nil {
			volumes[mv.Name], names[vol.UID] = vol, GrantName(m, a.Spec.Epoch, mv.Name)
			p.foreign[vol.UID] = !holds(m, vol)
		}
	}
	networks, err := r.networks(ctx, m, a.Spec.Epoch)
	if p.noClass = classNotFound(ctx, err); p.noClass == nil && err != nil {
		return nil, err
	}

	retiringOrUnrecorded := false
	retire := func(s Subject, g client.Object) (out bool) {
		defer func() { retiringOrUnrecorded = retiringOrUnrecorded || out }()
		if s.VolumeUID != "" {
			name, wanted := names[s.VolumeUID]
			return !wanted || (g != nil && g.GetName() != name) || (p.foreign[s.VolumeUID] && !accepted(g))
		}
		res, resolved := networks[s.Interface]
		if resolved {
			return res.PluginRef.Name != s.Plugin
		}
		return !slices.ContainsFunc(m.Spec.Interfaces, func(i computev1alpha1.MachineInterface) bool { return i.Name == s.Interface })
	}
	if a, p.grants, err = r.records().Settle(ctx, a, false, retire); err != nil || a == nil {
		return p, err
	}
	// New subjects: the range of each, then the record of all, in one write.
	record := RecordOf(a)
	taken := map[string]bool{}
	deletionPending := false
	for _, g := range p.grants {
		taken[g.GetName()] = true
		deletionPending = deletionPending || !g.GetDeletionTimestamp().IsZero()
		retiringOrUnrecorded = retiringOrUnrecorded || !slices.ContainsFunc(record, func(s Subject) bool { return s.Of(g) })
	}
	entryOf := func(of func(Subject) bool) *Subject {
		if i := slices.IndexFunc(record, of); i >= 0 {
			return &record[i]
		}
		return nil
	}
	added := false
	// What the assignment begins with has its range: nothing was recorded before. An
	// interface that comes later may have been there before, and its backend ended that range
	// for good. Those of a prepared range do not change (see prepare).
	//
	// The interfaces come first: the write that takes their range is refused if m changed since it
	// was read, and the pass ends. So no volume has taken a range by then.
	upTo := a.Spec.Delegation.UpToEpoch
	if a.Status.Delegation != nil && from == nil {
		upTo = 0
	}
	for _, iface := range m.Spec.Interfaces {
		res, ok := networks[iface.Name]
		if !ok || entryOf(func(s Subject) bool { return s.Interface == iface.Name }) != nil {
			continue
		}
		if held, err := r.nameTaken(ctx, m, GrantName(m, a.Spec.Epoch, iface.Name), taken, &runtimev1alpha1.NetworkAttachment{}); err != nil {
			return nil, err
		} else if held {
			p.waits = true
			continue
		}
		refused, err := r.pluginRefusals(ctx, iface.Name, res.PluginRef)
		if err != nil {
			return nil, err
		}
		if len(refused) > 0 {
			p.refused.merge(refused)
			p.networks.merge(refused)
			continue
		}
		if upTo == 0 {
			if refused, upTo, err = r.interfaceRange(ctx, m, iface.Name); err != nil {
				return nil, err
			}
			if upTo == 0 {
				p.networks.merge(refused)
				continue
			}
		}
		record, added = append(record, Subject{Interface: iface.Name, Plugin: res.PluginRef.Name, UpToEpoch: upTo}), true
	}
	for i, mv := range m.Spec.Volumes {
		issue := func(reason, format string, args ...any) {
			p.issues = append(p.issues, VolumeIssue{Volume: mv.Name, Reason: reason, Message: fmt.Sprintf(format, args...)})
		}
		vol := volumes[mv.Name]
		if is := notThere(mv, current[i]); is != nil {
			p.issues = append(p.issues, *is)
			continue
		}
		name := names[vol.UID]
		if entryOf(func(s Subject) bool { return s.VolumeUID == vol.UID }) != nil {
			of := func(is func(client.Object) bool) bool {
				return slices.ContainsFunc(p.grants, func(g client.Object) bool { return volumeOf(g) == vol.UID && is(g) })
			}
			switch {
			case of(func(g client.Object) bool { return !g.GetDeletionTimestamp().IsZero() }), p.foreign[vol.UID] && !of(accepted):
				issue(computev1alpha1.ReasonVolumeReleasing, "an earlier attachment of Volume %s is being released", vol.Name)
			case vol.Status.Holder == nil:
				// A holder comes only with a higher epoch: this one stays a gap.
				if err := r.take(ctx, m, vol, vol.Status.AttachmentEpoch+1); err != nil {
					return nil, err
				}
			}
			continue
		}
		if held, err := r.nameTaken(ctx, m, name, taken, &runtimev1alpha1.VolumeAttachment{}); err != nil {
			return nil, err
		} else if held {
			p.waits = true
			issue(computev1alpha1.ReasonVolumeReleasing, "attachment %s is being released", name)
			continue
		}
		refused, err := r.volumeRefusals(ctx, mv.Name, vol)
		if err != nil {
			return nil, err
		}
		if reason, message := refused.first(); reason != "" {
			p.refused.merge(refused)
			issue(reason, "%s", message)
			continue
		}
		g, unavailable, err := r.allocate(ctx, m, mv)
		if err != nil {
			return nil, err
		}
		if unavailable != nil {
			issue(unavailable.Reason, "%s", unavailable.Message)
			continue
		}
		if g.VolumeUID != vol.UID || g.Pool == "" {
			return nil, errEpochRace // created anew since it was read
		}
		p.foreign[vol.UID] = false
		record, added = append(record, Subject{VolumeUID: g.VolumeUID, Pool: g.Pool, UpToEpoch: g.Epoch + runtimev1alpha1.DelegatedEpochs}), true
	}
	if added {
		if err := r.records().Update(ctx, a, func(d *runtimev1alpha1.InstanceDelegationStatus) { d.Subjects = Record(record) }); err != nil {
			return nil, err
		}
	}

	// The spec: all of m while Preparing, then what the record has, but for
	// a subject whose base grant is going: the cell lets go only of what the
	// spec no longer names, and the grant is released only once it has.
	listedVolumes, listedInterfaces := m.Spec.Volumes, m.Spec.Interfaces
	if DelegationPhaseOf(a) == runtimev1alpha1.DelegationPhaseActive {
		listed := func(of func(Subject) bool) bool {
			s := entryOf(of)
			return s != nil && !slices.ContainsFunc(p.grants, func(g client.Object) bool { return s.Of(g) && !g.GetDeletionTimestamp().IsZero() })
		}
		listedVolumes = slices.DeleteFunc(slices.Clone(listedVolumes), func(mv computev1alpha1.MachineVolume) bool {
			return volumes[mv.Name] == nil || !listed(func(s Subject) bool { return s.VolumeUID == volumes[mv.Name].UID })
		})
		listedInterfaces = slices.DeleteFunc(slices.Clone(listedInterfaces), func(i computev1alpha1.MachineInterface) bool {
			return !listed(func(s Subject) bool { return s.Interface == i.Name })
		})
	}
	was := a
	if a, err = r.assign(ctx, m, a, listedVolumes, listedInterfaces, nil); err != nil {
		return nil, err
	}
	p.assignment, p.wrote = a, added || a != was
	if err := r.applyBaseGrants(ctx, m, a, volumes, networks, p, from); err != nil {
		return nil, err
	}
	if retiringOrUnrecorded {
		// Settle can change a retiring subject or a grant without an entry.
		return p, r.readAgain(ctx, p)
	}
	if deletionPending {
		// Settle reads the grants before the assignment, past the
		// cache. Keep the second read after writes and before activation
		// or a move. A second grant can stand for the entry being released.
		if p.wrote || DelegationPhaseOf(a) != runtimev1alpha1.DelegationPhaseActive || computev1alpha1.MigrationActive(m.Status.Migration) {
			return p, r.readAgain(ctx, p)
		}
		// Settle groups grants by record entry. Preserve the order by name
		// of each kind in condition messages, as readAgain would.
		slices.SortFunc(p.grants, func(x, y client.Object) int { return cmp.Compare(x.GetName(), y.GetName()) })
	}
	if DelegationEnding(a) {
		p.assignment = nil
	}
	return p, nil
}

// interfaceRange takes a range of epochs for the interfaces that this pass adds to the
// assignment of m, iface the first of them, and returns its end, or why there is none. It
// is taken before it is recorded, so a pass that ends in between leaves a gap. The write is
// guarded by what m was read at, whose epoch is the assignment's.
//
// There is none while m migrates: it would be above the epochs that m goes to, and the
// backend would refuse those.
func (r *Reconciler) interfaceRange(ctx context.Context, m *computev1alpha1.Machine, iface string) (refusals, int64, error) {
	refused := refusals{}
	if computev1alpha1.MigrationActive(m.Status.Migration) {
		refused.add(computev1alpha1.ReasonAttachmentNotPrepared, "interface %s was added while the VM moves, and gets its network after that", iface)
		return refused, 0, nil
	}
	upTo, err := runtimev1alpha1.DelegatedRangeEnd(NextEpoch(m), runtimev1alpha1.MaxDelegatedMachineEpoch)
	if err != nil {
		refused.add(computev1alpha1.ReasonEpochsExhausted, "interface %s: %v", iface, err)
		return refused, 0, nil
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(m.ResourceVersion).
		WithStatus(computeac.MachineStatus().WithInterfacesUpToEpoch(upTo))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(InterfaceEpochFieldManager), client.ForceOwnership); err != nil {
		return nil, 0, fmt.Errorf("taking a range of epochs for interface %s: %w", iface, err)
	}
	m.Status.InterfacesUpToEpoch = upTo
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	return refused, upTo, nil
}

// volumeOf is the UID of the Volume grant is of, "" for a network grant.
func volumeOf(grant client.Object) types.UID {
	return types.UID(grant.GetLabels()[storagev1alpha1.LabelVolumeUID])
}

// nameTaken reports whether a grant holds name: one of the assignment
// (taken), or one of an earlier incarnation of m.
func (r *Reconciler) nameTaken(ctx context.Context, m *computev1alpha1.Machine, name string, taken map[string]bool, grant client.Object) (bool, error) {
	if taken[name] {
		return true, nil
	}
	found, err := lookupIn(ctx, r.APIReader, grant, client.ObjectKey{Namespace: m.Namespace, Name: name})
	if err != nil {
		return false, fmt.Errorf("reading grant %s: %w", name, err)
	}
	return found, nil
}

// applyBaseGrants applies the base grant of every entry of a's record that m
// still names, at the epoch the record gives it. Each carries its provider's
// finalizer and FinalizerDelegation from its create, so none goes without its
// release at the backend, whether it was delegated or not. p.grants are a's: one
// being deleted is left alone, one that stands is guarded by its UID, so its
// apply never creates it again. One that shows all of it already is not applied. p
// gets the others as the apiserver answered.
func (r *Reconciler) applyBaseGrants(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance,
	volumes map[string]*storagev1alpha1.Volume, networks map[string]NetworkResolution, p *subjectsPass, from *source) error {
	record, grants := RecordOf(a), p.grants
	existing := map[string]client.Object{}
	for _, g := range grants {
		existing[g.GetName()] = g
	}
	// free reports whether the grant of s may be applied under name.
	free := func(s Subject, name string) bool {
		g := existing[name]
		return g == nil || (s.Of(g) && g.GetDeletionTimestamp().IsZero())
	}
	vols := map[string]VolumeGrant{}
	for _, mv := range m.Spec.Volumes {
		vol, name := volumes[mv.Name], GrantName(m, a.Spec.Epoch, mv.Name)
		if vol == nil {
			continue
		}
		i := slices.IndexFunc(record, func(s Subject) bool { return s.VolumeUID == vol.UID })
		if i < 0 || !free(record[i], name) || p.foreign[vol.UID] && existing[name] == nil {
			continue
		}
		// The volume's grant under another name goes first.
		if slices.ContainsFunc(grants, func(g client.Object) bool { return g.GetName() != name && record[i].Of(g) }) {
			continue
		}
		g := VolumeGrant{Epoch: record[i].GrantEpoch(), VolumeUID: vol.UID, Pool: record[i].Pool}
		if va, ok := existing[name].(*runtimev1alpha1.VolumeAttachment); ok {
			g.UID = va.UID
			if ref := va.Spec.StorageProviderRef; ref != nil {
				g.PoolUID = ref.UID
			}
		}
		vols[mv.Name] = g
	}
	if err := r.storageProviders(ctx, vols); err != nil {
		return err
	}
	nets := map[string]NetworkResolution{}
	for name, res := range networks {
		i := slices.IndexFunc(record, func(s Subject) bool { return s.Interface == name })
		if i < 0 || record[i].Plugin != res.PluginRef.Name || !free(record[i], GrantName(m, a.Spec.Epoch, name)) {
			continue
		}
		// One that stands keeps what it was made with, and a guest that moves live has the
		// network of its source.
		made := existing[GrantName(m, a.Spec.Epoch, name)]
		if made == nil {
			made = from.grantFrom(record[i])
		}
		if na, ok := made.(*runtimev1alpha1.NetworkAttachment); ok && na.Spec.PluginRef != nil {
			res = ResolutionOfGrant(na)
		}
		res.Epoch = record[i].GrantEpoch()
		nets[name] = res
	}
	// delegation is the range of the grant called name, for s, and what it takes over
	// from, which is set with the grant and stays.
	delegation := func(name string, upTo int64, of func(Subject) bool) *runtimeac.EpochDelegationApplyConfiguration {
		d := runtimeac.EpochDelegation().WithUpToEpoch(upTo)
		var takes *runtimev1alpha1.DelegationSource
		if g := existing[name]; g != nil {
			takes = sourceOf(g)
		} else if i := slices.IndexFunc(record, of); i >= 0 {
			if g := from.grantFrom(record[i]); g != nil {
				takes = &runtimev1alpha1.DelegationSource{AssignmentUID: from.assignment.UID, GrantUID: g.GetUID()}
			}
		}
		if takes != nil {
			d.WithFrom(runtimeac.DelegationSource().WithAssignmentUID(takes.AssignmentUID).WithGrantUID(takes.GrantUID))
		}
		return d
	}
	netGrants, volGrants := ExpandGrants(m, a.Spec.Epoch, a.UID, vols, nets)
	for _, na := range netGrants {
		na.WithFinalizers(runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation)
		na.Spec.WithDelegation(delegation(*na.Name, *na.Spec.Epoch+runtimev1alpha1.DelegatedEpochs, func(s Subject) bool { return s.Interface == *na.Spec.Interface }))
		if g := existing[*na.Name]; g != nil {
			na.WithUID(g.GetUID())
			if shows(g, na) {
				continue
			}
		}
		if err := r.Apply(ctx, na, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return fmt.Errorf("applying network attachment %s: %w", *na.Name, err)
		}
		if err := p.answered(na, &runtimev1alpha1.NetworkAttachment{}); err != nil {
			return err
		}
	}
	for _, va := range volGrants {
		va.WithFinalizers(storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerDelegation)
		va.Spec.WithDelegation(delegation(*va.Name, *va.Spec.Epoch+runtimev1alpha1.DelegatedEpochs,
			func(s Subject) bool { return string(s.VolumeUID) == va.Labels[storagev1alpha1.LabelVolumeUID] }))
		if g := existing[*va.Name]; g != nil && shows(g, va) {
			continue
		}
		if err := r.Apply(ctx, va, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
			return fmt.Errorf("applying volume attachment %s: %w", *va.Name, err)
		}
		if err := p.answered(va, &runtimev1alpha1.VolumeAttachment{}); err != nil {
			return err
		}
	}
	return nil
}

// answered puts grant, as the apiserver answered its apply with it, among p's grants.
func (p *subjectsPass) answered(answer any, grant client.Object) error {
	if err := applyutil.Convert(answer, grant); err != nil {
		return fmt.Errorf("reading the answer for a grant: %w", err)
	}
	p.wrote = true
	if i := slices.IndexFunc(p.grants, func(g client.Object) bool { return g.GetUID() == grant.GetUID() }); i >= 0 {
		p.grants[i] = grant
		return nil
	}
	p.grants = append(p.grants, grant)
	return nil
}
