// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
)

// MigrationFieldManager is the field manager under which the computelet writes
// an instance's migration report: status.migration and the Promoted
// condition. A manager of its own keeps InstanceStatus's apply, which leaves
// both out, from removing them.
const MigrationFieldManager = "ectobase-computelet-migration"

// promotedMessage is the message of the Promoted condition.
const promotedMessage = "the machine and its interfaces are promoted on this host"

// InstanceGrantMode is the ERI mode inst's interfaces and machine are
// acquired in: MIGRATION_TARGET for a MigrationTarget instance, ACTIVE
// otherwise.
func InstanceGrantMode(inst *runtimev1alpha1.MachineInstance) corev1alpha1.GrantMode {
	if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
		return corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	}
	return corev1alpha1.GrantMode_GRANT_MODE_ACTIVE
}

// Promoted reports whether inst's Promoted condition is True.
func Promoted(inst *runtimev1alpha1.MachineInstance) bool {
	return meta.IsStatusConditionTrue(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)
}

// promotedCondition is the Promoted condition of inst, stamped with its
// generation. It keeps its lastTransitionTime while inst shows it True
// already, and takes now otherwise.
func promotedCondition(inst *runtimev1alpha1.MachineInstance, now metav1.Time) metav1.Condition {
	c := metav1.Condition{Type: runtimev1alpha1.ConditionPromoted, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonPromoted,
		Message: promotedMessage, ObservedGeneration: inst.Generation, LastTransitionTime: now}
	if prev := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted); prev != nil && prev.Status == metav1.ConditionTrue {
		c.LastTransitionTime = prev.LastTransitionTime
	}
	return c
}

// MigrationReport returns the status MigrationFieldManager owns on inst,
// whole: the migration report mig (nil: none), and the Promoted condition
// while promoted, stamped with inst's generation and keeping its
// lastTransitionTime once True. It returns nil when inst already shows
// exactly that.
func MigrationReport(inst *runtimev1alpha1.MachineInstance, mig *runtimev1alpha1.InstanceMigrationStatus, promoted bool, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	prev := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)
	var c *metav1.Condition
	if promoted {
		cond := promotedCondition(inst, now)
		c = &cond
	}
	samePromoted := prev == nil && c == nil ||
		prev != nil && c != nil && prev.Status == c.Status && prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == c.ObservedGeneration
	if samePromoted && apiequality.Semantic.DeepEqual(mig, inst.Status.Migration) {
		return nil
	}
	status := runtimeac.MachineInstanceStatus()
	if mig != nil {
		report := runtimeac.InstanceMigrationStatus()
		if mig.Endpoint != "" {
			report.WithEndpoint(mig.Endpoint)
		}
		if mig.TargetEndpoint != "" {
			report.WithTargetEndpoint(mig.TargetEndpoint)
		}
		if mig.Phase != "" {
			report.WithPhase(mig.Phase)
		}
		if mig.Message != "" {
			report.WithMessage(mig.Message)
		}
		status.WithMigration(report)
	}
	if c != nil {
		status.WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime))
	}
	return runtimeac.MachineInstance(inst.Name, inst.Namespace).WithUID(inst.UID).WithStatus(status)
}

// reconcileTarget readies a MigrationTarget instance to receive its Machine
// (migration spec §4): finalizers, then Attach and CreateMachine in
// MIGRATION_TARGET mode, then PrepareMigration, once (see prepare), whose
// endpoint it reports in status.migration.endpoint, with
// Ready=False/AwaitingMigration. Its machine is AWAITING_MIGRATION, which is
// Pending. Its power is left to its promotion.
//
// A target never hot-unplugs: a grant copy it no longer names keeps its
// finalizer until the target is released or, promoted, reconciled as Active.
func (r *instanceReconciler) reconcileTarget(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	if Held(inst) {
		return ctrl.Result{}, nil
	}
	if err := r.setFinalizer(ctx, inst, true); err != nil {
		return ctrl.Result{}, ignoreErrGone(err)
	}
	nets, vols, ready, err := r.grants(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{}, r.waitForGrants(ctx, inst)
	}
	machine, _, err := r.realize(ctx, inst, nets, vols)
	if errors.Is(err, errGone) {
		return ctrl.Result{}, nil
	}
	if err != nil {
		return r.fail(ctx, inst, err)
	}
	if err := r.prepare(ctx, inst); err != nil {
		if res, ok := lagging(err, r.resync); ok {
			return res, nil
		}
		return r.fail(ctx, inst, err)
	}
	// The ERI has no watch: observe the machine again after the resync interval.
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, State(machine.GetState()), metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonAwaitingMigration,
		Message: "the machine waits to receive its live migration",
	})
}

// prepare calls PrepareMigration for the target inst, and reports the
// endpoint it returns, unless inst reports an endpoint already. A target is
// prepared once: the ERI does not promise PrepareMigration is idempotent,
// and a repeated one may tear down the receiver the source migrates to. The
// reported endpoint outlives a computelet restart; one the cache does not show
// yet is read past it, so a reconcile queued before it was written does not
// prepare again, and ends with errLagging.
func (r *instanceReconciler) prepare(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	if prepared(inst) {
		return nil
	}
	latest, err := r.latest(ctx, inst)
	if err != nil {
		return err
	}
	if prepared(latest) {
		return errLagging
	}
	ref, err := MachineRef(inst)
	if err != nil {
		return err
	}
	resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.PrepareMigration, &machinev1alpha1.PrepareMigrationRequest{Ref: ref})
	if err != nil {
		return fmt.Errorf("preparing the migration: %w", err)
	}
	return r.setMigration(ctx, inst, &runtimev1alpha1.InstanceMigrationStatus{Endpoint: resp.GetEndpoint()}, false)
}

// prepared reports whether inst reports the endpoint its PrepareMigration
// returned.
func prepared(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Status.Migration != nil && inst.Status.Migration.Endpoint != ""
}

// setMigration applies the migration report (see MigrationReport) under
// MigrationFieldManager, and records on inst what it wrote, so a later write
// of the same pass starts from it. An instance gone meanwhile is done. The
// report's message is redacted of the credentials of inst's volume
// connections (see secrets): it may carry a host's error.
func (r *instanceReconciler) setMigration(ctx context.Context, inst *runtimev1alpha1.MachineInstance, mig *runtimev1alpha1.InstanceMigrationStatus, promoted bool) error {
	if mig != nil && mig.Message != "" {
		secrets, err := r.secrets(ctx, inst.Namespace, inst.Name)
		if err != nil {
			return err
		}
		mig = mig.DeepCopy()
		mig.Message = secrets.String(mig.Message)
	}
	now := metav1.Now()
	obj := MigrationReport(inst, mig, promoted, now)
	if obj == nil {
		return nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(MigrationFieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("writing the migration report: %w", err))
	}
	inst.Status.Migration = mig.DeepCopy()
	if promoted {
		meta.SetStatusCondition(&inst.Status.Conditions, promotedCondition(inst, now))
	} else {
		meta.RemoveStatusCondition(&inst.Status.Conditions, runtimev1alpha1.ConditionPromoted)
	}
	return nil
}

// Withdrawn reports whether the lifecycle controller took inst's target
// endpoint back (a rollback): it names the endpoint still, so the computelet
// knows which one to answer for (see answerWithdrawn).
func Withdrawn(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.Migration != nil && inst.Spec.Migration.Withdrawn
}

// answerWithdrawn reports a definitive answer for the target endpoint the
// lifecycle controller withdrew from inst, whose machine's migration is mig
// (migration spec §3.8): a migration to it that still runs is cancelled,
// and the machine's phase reported, Cancelled, or Succeeded if the transfer
// won; an ended one is reported as it ended; an answer inst reports already
// is kept. A machine with no migration to it gets the report Cancelled with
// NotStartedMessage: written only once the endpoint is seen withdrawn, after
// which no Migrate to it is ever called (see reportedMigration). The
// lifecycle controller deletes the target only on such an answer, never on
// silence.
func (r *instanceReconciler) answerWithdrawn(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref *machinev1alpha1.MachineRef, endpoint string, mig *machinev1alpha1.MigrationStatus) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	if mig.GetTargetEndpoint() == endpoint {
		if mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
			resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.CancelMigration, &machinev1alpha1.CancelMigrationRequest{Ref: ref})
			if err != nil {
				return nil, fmt.Errorf("cancelling the migration to withdrawn %s: %w", endpoint, err)
			}
			mig = resp.GetMigration()
		}
		if report := MigrationOf(mig); report != nil {
			return report, nil
		}
	}
	reported, err := r.reportedMigration(ctx, inst, endpoint)
	if err != nil || reported != nil {
		return reported, err
	}
	return &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, Phase: runtimev1alpha1.InstanceMigrationCancelled,
		Message: runtimev1alpha1.NotStartedMessage}, nil
}

// TargetEndpoint is the endpoint the lifecycle controller asks inst, a live
// migration's source, to migrate to; "" when it asks for none.
func TargetEndpoint(inst *runtimev1alpha1.MachineInstance) string {
	if inst.Spec.Migration == nil {
		return ""
	}
	return inst.Spec.Migration.TargetEndpoint
}

// MigrationOf is the report of a machine's ERI migration m: the endpoint it
// migrates to, its phase and message; nil without a migration.
func MigrationOf(m *machinev1alpha1.MigrationStatus) *runtimev1alpha1.InstanceMigrationStatus {
	var phase runtimev1alpha1.InstanceMigrationPhase
	switch m.GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:
		phase = runtimev1alpha1.InstanceMigrationRunning
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
		phase = runtimev1alpha1.InstanceMigrationSucceeded
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED:
		phase = runtimev1alpha1.InstanceMigrationFailed
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED:
		phase = runtimev1alpha1.InstanceMigrationCancelled
	default:
		return nil
	}
	return &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: m.GetTargetEndpoint(), Phase: phase, Message: m.GetMessage()}
}

// MigrationHolds reports whether a live migration holds inst's machine, as
// the host reports it in machine, as it is: the computelet then neither
// corrects its power nor hot-unplugs a volume from it. It holds:
//   - while the machine reports a migration Running, whatever the
//     instance's target endpoint
//   - for good once the machine, or the instance's report, shows a migration
//     Succeeded, even after the target endpoint is withdrawn: the Machine
//     runs on the target, and powering the source on again would run a
//     second copy. Only the prune of the source's epoch ends it.
//   - while the instance has a target endpoint, until the migration to it
//     ended Failed or Cancelled, as the machine reports it, or as the
//     instance reports it when the machine reports no migration to it (a
//     refused Migrate)
//
// Only the node tier's manager stands between a migrated-away source and its
// power: the host never learns of the promotion elsewhere (ERI spec §7.3).
func MigrationHolds(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	mig, report := machine.GetMigration(), inst.Status.Migration
	switch mig.GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
		return true
	}
	if report != nil && report.Phase == runtimev1alpha1.InstanceMigrationSucceeded {
		return true
	}
	endpoint := TargetEndpoint(inst)
	if endpoint == "" {
		return false
	}
	if mig.GetTargetEndpoint() == endpoint {
		return !ended(MigrationOf(mig))
	}
	return report == nil || report.TargetEndpoint != endpoint || !ended(report)
}

// Migrating reports whether inst, a live migration's source, reports its
// migration Running. The ERI has no watch, and the lifecycle controller
// switches over, and the target's routes are promoted, only once the source
// reports the migration Succeeded: while it runs, the machine is observed
// every migration poll interval instead of every resync. A target needs no
// poll: its promotion follows its role, which an event delivers.
func Migrating(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Status.Migration != nil && inst.Status.Migration.Phase == runtimev1alpha1.InstanceMigrationRunning
}

// ended reports whether the migration report r ended Failed or Cancelled.
func ended(r *runtimev1alpha1.InstanceMigrationStatus) bool {
	return r != nil && (r.Phase == runtimev1alpha1.InstanceMigrationFailed || r.Phase == runtimev1alpha1.InstanceMigrationCancelled)
}

// migrateSource drives the source side of a live migration of inst, whose
// machine, as realize observed it, is machine (migration spec §4):
//   - a target endpoint the machine does not migrate to yet: Migrate, which
//     is idempotent. A migration to the endpoint is never started again, a
//     Failed one included: a terminal phase allows a new Migrate, and a
//     repeated one would restart it before the lifecycle controller saw it.
//     A refusal that is not transient is reported as Failed. Nor is Migrate
//     called while the instance reports the migration to the endpoint ended
//     (see reportedMigration): a refusal leaves the machine without one.
//     A migration to another endpoint that still runs is cancelled first:
//     a Migrate while one runs elsewhere is refused.
//   - a withdrawn target endpoint: a definitive answer for it, never a
//     Migrate (see answerWithdrawn)
//   - no target endpoint while the machine's migration runs: CancelMigration
//
// It returns the report to write: the machine's migration, or what inst
// shows while the machine reports none. An error comes without a report to
// retry with backoff, and with one, the Failed report of a Migrate answered
// STALE_EPOCH or FENCED, for fail to report Superseded once the report is
// written.
func (r *instanceReconciler) migrateSource(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return inst.Status.Migration, nil // realize found it valid; nothing ran under another ref
	}
	endpoint, mig := TargetEndpoint(inst), machine.GetMigration()
	switch {
	case endpoint != "" && Withdrawn(inst):
		return r.answerWithdrawn(ctx, inst, ref, endpoint, mig)
	case endpoint != "" && mig.GetTargetEndpoint() != endpoint:
		reported, err := r.reportedMigration(ctx, inst, endpoint)
		if err != nil {
			return nil, err
		}
		if reported != nil {
			return reported, nil
		}
		if mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING {
			// The endpoint was replaced while the migration to the old one
			// runs: a Migrate to another endpoint would be refused.
			if _, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.CancelMigration, &machinev1alpha1.CancelMigrationRequest{Ref: ref}); err != nil {
				return nil, fmt.Errorf("cancelling the migration to %s: %w", mig.GetTargetEndpoint(), err)
			}
		}
		resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.Migrate, &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: endpoint})
		if err != nil {
			err = fmt.Errorf("migrating to %s: %w", endpoint, err)
			switch Classify(err) {
			case Transient:
				return nil, err
			case Superseded:
				return &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: err.Error()}, err
			}
			return &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, Phase: runtimev1alpha1.InstanceMigrationFailed, Message: err.Error()}, nil
		}
		mig = resp.GetMigration()
	case endpoint == "" && mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:
		resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.CancelMigration, &machinev1alpha1.CancelMigrationRequest{Ref: ref})
		if err != nil {
			return nil, fmt.Errorf("cancelling the migration: %w", err)
		}
		mig = resp.GetMigration()
	}
	if report := MigrationOf(mig); report != nil {
		return report, nil
	}
	return inst.Status.Migration, nil
}

// reportedMigration returns inst's migration report when it shows the
// migration to endpoint ended (Succeeded, Failed or Cancelled), and nil
// otherwise. A refused Migrate is reported Failed in the instance's status
// alone, so a report the cache does not show yet is read past it: a
// reconcile queued before the report was written must not call Migrate
// again, and ends with errLagging, as it would undo what was written since,
// a Superseded Ready included.
func (r *instanceReconciler) reportedMigration(ctx context.Context, inst *runtimev1alpha1.MachineInstance, endpoint string) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	endedAt := func(m *runtimev1alpha1.InstanceMigrationStatus) bool {
		return m != nil && m.TargetEndpoint == endpoint && (m.Phase == runtimev1alpha1.InstanceMigrationSucceeded || ended(m))
	}
	if endedAt(inst.Status.Migration) {
		return inst.Status.Migration, nil
	}
	latest, err := r.latest(ctx, inst)
	if err != nil {
		return nil, err
	}
	if endedAt(latest.Status.Migration) {
		return nil, errLagging
	}
	return nil, nil
}

// errLagging stops a pass that read its instance past the cache and found a
// migration report the cache does not show yet. The pass acted on an older
// version, and stops before it writes anything; the newer version's event
// enqueues the instance again.
var errLagging = errors.New("the cache lags behind the instance's migration report")

// lagging is the result that ends a pass stopped by errGone or errLagging,
// and whether err is one of them. A lagging pass looks again soon, should the
// event have been missed.
func lagging(err error, resync time.Duration) (ctrl.Result, bool) {
	switch {
	case errors.Is(err, errGone):
		return ctrl.Result{}, true
	case errors.Is(err, errLagging):
		return ctrl.Result{RequeueAfter: min(endpointsRetry, resync)}, true
	}
	return ctrl.Result{}, false
}

// latest reads inst past the cache. An instance deleted or replaced since is
// errGone.
func (r *instanceReconciler) latest(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*runtimev1alpha1.MachineInstance, error) {
	latest := &runtimev1alpha1.MachineInstance{}
	if err := r.reader.Get(ctx, client.ObjectKeyFromObject(inst), latest); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, errGone
		}
		return nil, fmt.Errorf("reading the instance: %w", err)
	}
	if latest.UID != inst.UID {
		return nil, errGone
	}
	return latest, nil
}

// NeedsPromote reports whether inst is a migration target whose role turned
// Active and that its computelet has not promoted yet: it reported a migration
// endpoint, which only a target does, and Promoted is not True. Its machine
// and interfaces are held in MIGRATION_TARGET mode until promoted: an
// ACTIVE re-acquire of them would conflict.
func NeedsPromote(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.Role == runtimev1alpha1.RoleActive && inst.Status.Migration != nil &&
		inst.Status.Migration.Endpoint != "" && !Promoted(inst)
}

// promote finalizes, on the target host, the migration inst received
// (migration spec §4.4): NetworkPlugin.Promote for every interface, through
// its plugin's socket (see pluginFor), VolumePlugin.Promote for every
// staged volume when the host has a VolumePlugin, then
// MachineRuntime.Promote, all idempotent, then the Promoted condition. The
// interfaces and the volumes go first: a pass that stops between finds the
// machine still a target, and promotes everything again.
//
// The finalizer of every grant copy goes on before the first call, as in
// realize: a copy that is gone stops the pass with errGone. The target's
// realize put them on already, so this is a no-op but for a copy replaced
// since.
func (r *instanceReconciler) promote(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) error {
	ref, err := MachineRef(inst)
	if err != nil {
		return err
	}
	via := make([]pluginConn, 0, len(inst.Spec.Interfaces))
	for _, iface := range inst.Spec.Interfaces {
		p, _, err := r.pluginFor(iface.Name, nets[iface.AttachmentName])
		if err != nil {
			return err
		}
		via = append(via, p)
	}
	reqs := make([]*networkpluginv1alpha1.PromoteRequest, 0, len(inst.Spec.Interfaces))
	for _, iface := range inst.Spec.Interfaces {
		req, err := PromoteInterfaceRequest(inst, iface.Name, nets[iface.AttachmentName])
		if err != nil {
			return err
		}
		reqs = append(reqs, req)
	}
	type volumePromote struct {
		name string
		req  *volumepluginv1alpha1.PromoteRequest
	}
	var volumePromotes []volumePromote
	if r.volumePlugin != nil {
		for _, v := range inst.Spec.Volumes {
			if v.AttachmentName == "" {
				continue
			}
			req, err := PromoteVolumeRequest(vols[v.AttachmentName])
			if err != nil {
				return err
			}
			volumePromotes = append(volumePromotes, volumePromote{name: v.Name, req: req})
		}
	}
	for _, iface := range inst.Spec.Interfaces {
		if err := r.setFinalizer(ctx, nets[iface.AttachmentName], true); err != nil {
			return err
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		if err := r.setFinalizer(ctx, vols[vol.AttachmentName], true); err != nil {
			return err
		}
	}
	for i, iface := range inst.Spec.Interfaces {
		if _, err := eriCall(ctx, r, via[i].eriEndpoint(), via[i].client.Promote, reqs[i]); err != nil {
			return fmt.Errorf("promoting interface %s: %w", iface.Name, err)
		}
	}
	for _, p := range volumePromotes {
		if _, err := eriCall(ctx, r, endpointVolumePlugin, r.volumePlugin.Promote, p.req); err != nil {
			return fmt.Errorf("promoting volume %s: %w", p.name, err)
		}
	}
	if _, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.Promote, &machinev1alpha1.PromoteRequest{Ref: ref}); err != nil {
		return fmt.Errorf("promoting the machine: %w", err)
	}
	return r.setMigration(ctx, inst, inst.Status.Migration, true)
}
