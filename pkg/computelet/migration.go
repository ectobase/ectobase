// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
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
	"github.com/ectobase/ectobase/eri/eristatus"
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
		if mig.AttemptID != "" {
			report.WithAttemptID(mig.AttemptID)
		}
		if mig.TransferStarted {
			report.WithTransferStarted(true)
		}
		if mig.Durable {
			report.WithDurable(true)
		}
		if mig.DurableWrites {
			report.WithDurableWrites(true)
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
// Pending. Its power is left to its promotion, and it is never sent
// UpdatePower. Its MigrationTargetReady condition says whether it can still
// complete its attempt (see TargetReadyFor).
//
// A target never hot-unplugs: a grant copy it no longer names keeps its
// finalizer until the target is released or, promoted, reconciled as an execution.
func (r *instanceReconciler) reconcileTarget(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (ctrl.Result, error) {
	if Held(inst) {
		return ctrl.Result{}, nil
	}
	if err := r.setFinalizer(ctx, inst, true); err != nil {
		return ctrl.Result{}, ignoreErrGone(err)
	}
	nets, vols, waits, err := r.grants(ctx, inst, nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waits != "" {
		return ctrl.Result{}, r.waitForGrants(ctx, inst, waits)
	}
	// The runtime side of the capability gate (design §4.24): a target
	// placed by a Host label that lagged its MachineRuntime is refused
	// before anything is created for it, and never prepared to receive.
	if why := r.eps.LiveMigrationRefusal(); why != "" && !prepared(inst) {
		return r.failTarget(ctx, inst, &gateRefusal{Reason: runtimev1alpha1.ReasonLiveMigrationUnsupported, Message: why})
	}
	machine, _, err := r.realize(ctx, inst, nets, vols, nil)
	if errors.Is(err, errGone) {
		return ctrl.Result{}, nil
	}
	if err != nil {
		return r.failTarget(ctx, inst, err)
	}
	if err := r.prepare(ctx, inst); err != nil {
		if res, ok := lagging(err, r.resync); ok {
			return res, nil
		}
		return r.failTarget(ctx, inst, err)
	}
	if err := r.setTargetReady(ctx, inst, TargetReadyFor(inst, machine)); err != nil {
		return ctrl.Result{}, err
	}
	// The ERI has no watch: observe the machine again after the resync interval, or
	// sooner until it has its guest, which stands still from then until its cell knows.
	again := r.resync
	if machine.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_AWAITING_MIGRATION {
		again = min(again, r.migrationPoll)
	}
	return ctrl.Result{RequeueAfter: again}, r.setStatus(ctx, inst, State(machine.GetState()), metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonAwaitingMigration,
		Message: "the machine waits to receive its live migration",
	})
}

// prepare calls PrepareMigration for the target inst, naming the attempt it
// receives, and reports the endpoint it returns, unless inst reports an
// endpoint already. The call is journalled (design §4.19; see
// prepareOutcome): resolved by a repeat answered OK, by its machine's
// promotion, by the inventory listing its receive, or by its deletion
// (Forget). A target is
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
	attempt := ReceiveAttempt(inst)
	if attempt == "" {
		return fmt.Errorf("%w: the migration target names no attempt to receive (spec.migration.receiveAttemptID)", ErrInvalid)
	}
	if _, err := (&gate{r: r, inst: inst}).check(ctx, opPrepare, "", ""); err != nil {
		return err
	}
	key := machineCallKey(ref)
	key.Attempt = attempt
	id, err := r.journal.Begin(JournalPrepareMigration, key)
	if err != nil {
		return fmt.Errorf("journalling PrepareMigration of %s: %w", key.describe(), err)
	}
	resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.PrepareMigration, &machinev1alpha1.PrepareMigrationRequest{Ref: ref, AttemptId: attempt})
	if jerr := r.journal.EndCall(id, r.prepareOutcome(ctx, ref, attempt, err), "", errMessage(err)); jerr != nil {
		return fmt.Errorf("journalling the outcome of PrepareMigration of %s: %w", key.describe(), jerr)
	}
	if err != nil {
		return fmt.Errorf("preparing the migration: %w", err)
	}
	if n := len(resp.GetEndpoint()); n > runtimev1alpha1.MaxEndpointLength {
		return fmt.Errorf("%w: the runtime's endpoint for the migration has %d bytes, at most %d are allowed", ErrInvalid, n, runtimev1alpha1.MaxEndpointLength)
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
// endpoint back (a rollback): it names the endpoint and its attempt still,
// so the computelet knows which attempt to answer for (see answerWithdrawn).
func Withdrawn(inst *runtimev1alpha1.MachineInstance) bool {
	return inst.Spec.Migration != nil && inst.Spec.Migration.Withdrawn
}

// answerWithdrawn reports an answer for the attempt the lifecycle
// controller withdrew from inst, to endpoint (migration spec §3.8, [af]
// §4.22.1): what CancelMigration of the attempt returns, which the host
// holds durably. For an attempt it never started, the host keeps a
// tombstone, so a Migrate of it that is still on its way is refused. An
// answer inst reports already that settles the attempt (Succeeded, or
// positive evidence it never handed the machine over) is kept, without a
// call. The computelet never infers that the attempt did not start from a
// machine that shows no migration: a Migrate whose answer was lost may still
// start one. Without an answer, the previous report stands, and the call is
// repeated. The lifecycle controller lets the target go only on such
// positive evidence, never on silence.
func (r *instanceReconciler) answerWithdrawn(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref *machinev1alpha1.MachineRef, endpoint, attempt string) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	if settled(inst.Status.Migration, attempt) {
		return inst.Status.Migration, nil
	}
	st, err := r.cancelMigration(ctx, ref, attempt, endpoint)
	if err != nil {
		return nil, fmt.Errorf("cancelling attempt %s to withdrawn %s: %w", attempt, endpoint, err)
	}
	if report := MigrationOf(st); report != nil {
		return report, nil
	}
	return nil, fmt.Errorf("CancelMigration of attempt %s answered no outcome", attempt)
}

// settled reports whether r is an outcome of attempt the lifecycle
// controller acts on, and no later answer changes: Succeeded, or positive
// evidence the attempt never handed the machine over.
func settled(r *runtimev1alpha1.InstanceMigrationStatus, attempt string) bool {
	return r != nil && attempt != "" && r.AttemptID == attempt &&
		(r.Phase == runtimev1alpha1.InstanceMigrationSucceeded || NeverHandedOver(r))
}

// NeverHandedOver reports whether the report r is positive evidence that
// its attempt never handed the machine over, and never will: a durable
// Cancelled, or a durable Failed before the transfer started ([af]
// §4.22.1).
func NeverHandedOver(r *runtimev1alpha1.InstanceMigrationStatus) bool {
	if r == nil || !r.Durable {
		return false
	}
	return r.Phase == runtimev1alpha1.InstanceMigrationCancelled || r.Phase == runtimev1alpha1.InstanceMigrationFailed && !r.TransferStarted
}

// TargetEndpoint is the endpoint the lifecycle controller asks inst, a live
// migration's source, to migrate to; "" when it asks for none.
func TargetEndpoint(inst *runtimev1alpha1.MachineInstance) string {
	if inst.Spec.Migration == nil {
		return ""
	}
	return inst.Spec.Migration.TargetEndpoint
}

// AttemptID is the attempt the lifecycle controller asks inst, a live
// migration's source, to migrate as; "" when it asks for none.
func AttemptID(inst *runtimev1alpha1.MachineInstance) string {
	if inst.Spec.Migration == nil {
		return ""
	}
	return inst.Spec.Migration.AttemptID
}

// MigrationOf is the report of a machine's ERI migration attempt m: its
// attempt, the endpoint it migrates to, its phase and message, whether its
// transfer started, and, for a terminal phase, that the host holds it
// durably (the ERI's migration attempts: a terminal phase of an attempt is
// its last, persisted before it is answered); nil without a migration.
func MigrationOf(m *machinev1alpha1.MigrationStatus) *runtimev1alpha1.InstanceMigrationStatus {
	var phase runtimev1alpha1.InstanceMigrationPhase
	terminal := true
	switch m.GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING:
		phase, terminal = runtimev1alpha1.InstanceMigrationRunning, false
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED:
		phase, terminal = runtimev1alpha1.InstanceMigrationCancelRequested, false
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED:
		phase = runtimev1alpha1.InstanceMigrationSucceeded
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_FAILED:
		phase = runtimev1alpha1.InstanceMigrationFailed
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED:
		phase = runtimev1alpha1.InstanceMigrationCancelled
	default:
		return nil
	}
	return &runtimev1alpha1.InstanceMigrationStatus{
		TargetEndpoint: m.GetTargetEndpoint(), AttemptID: m.GetAttemptId(), Phase: phase, Message: m.GetMessage(),
		TransferStarted: m.GetTransferStarted(), Durable: terminal && m.GetAttemptId() != "",
	}
}

// withDurableWrites is the report r, and, if its migration Succeeded, what the
// source's machine says of its guest's writes (the ERI's durable_writes). The
// word that shown, the report on the instance, has of the same attempt stands:
// central goes by it, and the machine may be gone since.
func withDurableWrites(r, shown *runtimev1alpha1.InstanceMigrationStatus, machine *machinev1alpha1.Machine) *runtimev1alpha1.InstanceMigrationStatus {
	if r == nil || r.Phase != runtimev1alpha1.InstanceMigrationSucceeded {
		return r
	}
	said := *r
	said.DurableWrites = machine.GetDurableWrites()
	if shown != nil && shown.Phase == r.Phase && shown.AttemptID == r.AttemptID {
		said.DurableWrites = shown.DurableWrites
	}
	return &said
}

// running reports whether the ERI migration m has not ended: RUNNING, or
// CANCEL_REQUESTED.
func running(m *machinev1alpha1.MigrationStatus) bool {
	switch m.GetPhase() {
	case machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCEL_REQUESTED:
		return true
	}
	return false
}

// MigrationHolds reports whether a live migration holds inst's machine, as
// the host reports it in machine, as it is: the computelet then neither
// corrects its power nor unplugs a volume or an interface from it. It holds:
//   - while the machine reports a migration Running or CancelRequested,
//     whatever the instance's attempt
//   - for good once the machine, or the instance's report, shows a migration
//     Succeeded, even after the target endpoint is withdrawn: the Machine
//     runs on the target, and powering the source on again would run a
//     second copy. Only the prune of the source's epoch ends it.
//   - while the instance has a target endpoint, until its attempt ended with
//     positive evidence that it never handed the machine over (see
//     NeverHandedOver), as the machine reports it, or as the instance
//     reports it when the machine reports no migration of it (a refused
//     Migrate, a tombstone)
//
// Only the node tier's manager stands between a migrated-away source and its
// power: the host never learns of the promotion elsewhere (ERI spec §7.3).
func MigrationHolds(inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) bool {
	mig, report := machine.GetMigration(), inst.Status.Migration
	if running(mig) || mig.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_SUCCEEDED {
		return true
	}
	if report != nil && report.Phase == runtimev1alpha1.InstanceMigrationSucceeded {
		return true
	}
	if TargetEndpoint(inst) == "" {
		return false
	}
	attempt := AttemptID(inst)
	if attempt != "" && mig.GetAttemptId() == attempt {
		return !NeverHandedOver(MigrationOf(mig))
	}
	return report == nil || report.AttemptID != attempt || !NeverHandedOver(report)
}

// Migrating reports whether inst, a live migration's source, reports its
// migration Running or CancelRequested. The ERI has no watch, and the
// lifecycle controller switches over, and the target's routes are promoted,
// only once the source reports the migration Succeeded: while it runs, the
// machine is observed every migration poll interval instead of every
// resync. A target needs no poll: its promotion follows its role, which an
// event delivers.
func Migrating(inst *runtimev1alpha1.MachineInstance) bool {
	if inst.Status.Migration == nil {
		return false
	}
	switch inst.Status.Migration.Phase {
	case runtimev1alpha1.InstanceMigrationRunning, runtimev1alpha1.InstanceMigrationCancelRequested:
		return true
	}
	return false
}

// migrateSource drives the source side of a live migration of inst, whose
// machine, as realize observed it, is machine (migration spec §4, [af] §4.22.1).
// refused, unless "", is why it starts no migration (see migrate). Every Migrate and CancelMigration names an attempt, and is
// journalled (see Journal):
//   - a target endpoint the machine does not migrate to as its attempt yet:
//     Migrate, which is idempotent per attempt. An attempt is never started
//     again once the instance reports it ended (see reportedMigration): the
//     host keeps its outcome. A Migrate the host refuses for a cancelled
//     attempt (CANCELLED) is reported durably Cancelled; another refusal
//     that is not transient is tombstoned first (CancelMigration of the
//     attempt), so a Migrate of it still on its way cannot start it, and is
//     reported Failed with the host's answer. Another attempt that still
//     runs is cancelled first: a Migrate while one runs is refused.
//   - a withdrawn target endpoint: an answer for its attempt from
//     CancelMigration, never a Migrate (see answerWithdrawn)
//   - no target endpoint while the machine's migration runs: CancelMigration
//     of its attempt
//
// It returns the report to write: the machine's migration, or what inst
// shows while the machine reports none of the attempt. An error comes
// without a report to retry with backoff, and with one, the Failed report
// of a Migrate answered STALE_EPOCH or FENCED, for fail to report
// Superseded once the report is written.
func (r *instanceReconciler) migrateSource(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, refused string) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return inst.Status.Migration, nil // realize found it valid; nothing ran under another ref
	}
	endpoint, attempt, mig := TargetEndpoint(inst), AttemptID(inst), machine.GetMigration()
	switch {
	case endpoint != "" && attempt == "":
		// The apiserver refuses it; met anyway, nothing is called.
		return inst.Status.Migration, fmt.Errorf("%w: target endpoint %s comes without an attempt id", ErrInvalid, endpoint)
	case endpoint != "" && Withdrawn(inst):
		return r.answerWithdrawn(ctx, inst, ref, endpoint, attempt)
	case endpoint != "" && mig.GetAttemptId() != attempt:
		reported, err := r.reportedMigration(ctx, inst, attempt)
		if err != nil {
			return nil, err
		}
		if reported != nil {
			return reported, nil
		}
		if running(mig) {
			// Another attempt still runs: a Migrate would be refused.
			st, err := r.cancelMigration(ctx, ref, mig.GetAttemptId(), mig.GetTargetEndpoint())
			if err != nil {
				return nil, fmt.Errorf("cancelling attempt %s to %s: %w", mig.GetAttemptId(), mig.GetTargetEndpoint(), err)
			}
			if running(st) {
				return nil, fmt.Errorf("attempt %s to %s still stops (%s)", mig.GetAttemptId(), mig.GetTargetEndpoint(), st.GetPhase())
			}
		}
		// The runtime side of the capability gate (design §4.24): a source
		// whose MachineRuntime lacks the protocol is never sent Migrate,
		// whatever its Host's label said when central started the attempt.
		// Nothing is reported: no Migrate of the attempt left this host, so
		// central's timeout rolls it back, and the withdrawn endpoint is
		// answered as any other (answerWithdrawn).
		if why := r.eps.LiveMigrationRefusal(); why != "" {
			err := fmt.Errorf("refusing to migrate to %s as attempt %s: %s", endpoint, attempt, why)
			if r.eps.lacksLiveMigration() {
				err = fmt.Errorf("%w: %w", errCannotMigrate, err)
			}
			return nil, err
		}
		st, report, err := r.migrate(ctx, ref, attempt, endpoint, refused)
		if err != nil || report != nil {
			return report, err
		}
		mig = st
	case endpoint == "" && running(mig):
		st, err := r.cancelMigration(ctx, ref, mig.GetAttemptId(), mig.GetTargetEndpoint())
		if err != nil {
			return nil, fmt.Errorf("cancelling the migration: %w", err)
		}
		mig = st
	}
	if report := MigrationOf(mig); report != nil {
		return report, nil
	}
	return inst.Status.Migration, nil
}

// disksDiffer says how the disks machine has differ from volumes, those its
// instance names and the target of a migration has; "" if they do not. A disk is
// a name and, where machine says it, an attachment. The guest's memory knows the
// disks machine has, so it goes on only with those.
func disksDiffer(volumes []*machinev1alpha1.Volume, machine *machinev1alpha1.Machine) string {
	want, has := map[string]string{}, map[string]string{}
	for _, v := range volumes {
		want[v.GetName()] = v.GetAttachmentId()
	}
	for _, v := range machine.GetVolumes() {
		has[v.GetName()] = cmp.Or(v.GetAttachmentId(), want[v.GetName()])
	}
	if maps.Equal(want, has) {
		return ""
	}
	disks := func(of map[string]string) string {
		var out []string
		for _, name := range slices.Sorted(maps.Keys(of)) {
			disk := name
			if of[name] != "" {
				disk += " (" + of[name] + ")"
			}
			out = append(out, disk)
		}
		return strings.Join(out, " ")
	}
	return fmt.Sprintf("the guest has the disks [%s], and its target would have [%s]", disks(has), disks(want))
}

// migrate calls Migrate of attempt to endpoint, journalled, and returns the
// attempt's status, or, for a refusal, the report to write (see
// migrateSource) with the error to return. refused, unless "", is why this
// host refuses the attempt itself: Migrate is not called.
func (r *instanceReconciler) migrate(ctx context.Context, ref *machinev1alpha1.MachineRef, attempt, endpoint, refused string) (*machinev1alpha1.MigrationStatus, *runtimev1alpha1.InstanceMigrationStatus, error) {
	report := &runtimev1alpha1.InstanceMigrationStatus{TargetEndpoint: endpoint, AttemptID: attempt, Phase: runtimev1alpha1.InstanceMigrationFailed}
	if refused != "" {
		return r.refuseAttempt(ctx, ref, report, fmt.Errorf("migrating to %s as attempt %s: %s", endpoint, attempt, refused))
	}
	jid, err := r.journal.BeginAttempt(JournalMigrate, attempt, ref, endpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("journalling Migrate of attempt %s: %w", attempt, err)
	}
	resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.Migrate, &machinev1alpha1.MigrateRequest{Ref: ref, TargetEndpoint: endpoint, AttemptId: attempt})
	state, phase, err := attemptAnswer("Migrate", attempt, resp.GetMigration(), err)
	if jerr := r.journal.EndAttempt(jid, state, phase, errMessage(err)); jerr != nil {
		return nil, nil, fmt.Errorf("journalling the outcome of Migrate of attempt %s: %w", attempt, jerr)
	}
	if err == nil {
		return resp.GetMigration(), nil, nil
	}
	err = fmt.Errorf("migrating to %s as attempt %s: %w", endpoint, attempt, err)
	report.Message = err.Error()
	switch {
	case errors.Is(err, errOtherAttempt):
		// No answer for this attempt: asked again.
		return nil, nil, err
	case eristatus.Reason(err) == eristatus.ReasonCancelled:
		report.Phase, report.Durable = runtimev1alpha1.InstanceMigrationCancelled, true
		return nil, report, nil
	case Classify(err) == Transient:
		return nil, nil, err
	case Classify(err) == Superseded:
		// The host refuses the epoch for good; a report the lifecycle
		// controller holds on, and Superseded once it is written.
		return nil, report, err
	}
	return r.refuseAttempt(ctx, ref, report, err)
}

// refuseAttempt is migrate's answer for an attempt refused for good, for why,
// which report is to say: the attempt is tombstoned before it is reported, so a
// Migrate of it still on its way cannot start it after all.
func (r *instanceReconciler) refuseAttempt(ctx context.Context, ref *machinev1alpha1.MachineRef, report *runtimev1alpha1.InstanceMigrationStatus, why error) (*machinev1alpha1.MigrationStatus, *runtimev1alpha1.InstanceMigrationStatus, error) {
	st, err := r.cancelMigration(ctx, ref, report.AttemptID, report.TargetEndpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("%w; tombstoning the attempt: %w", why, err)
	}
	if st.GetPhase() != machinev1alpha1.MigrationPhase_MIGRATION_PHASE_CANCELLED {
		// A Migrate of the attempt started after all: report it.
		return st, nil, nil
	}
	report.Durable, report.Message = true, why.Error()
	return nil, report, nil
}

// cancelMigration calls CancelMigration of attempt to endpoint, journalled,
// and returns the attempt's established outcome.
func (r *instanceReconciler) cancelMigration(ctx context.Context, ref *machinev1alpha1.MachineRef, attempt, endpoint string) (*machinev1alpha1.MigrationStatus, error) {
	jid, err := r.journal.BeginAttempt(JournalCancelMigration, attempt, ref, endpoint)
	if err != nil {
		return nil, fmt.Errorf("journalling CancelMigration of attempt %s: %w", attempt, err)
	}
	resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.CancelMigration,
		&machinev1alpha1.CancelMigrationRequest{Ref: ref, AttemptId: attempt, TargetEndpoint: endpoint})
	state, phase, err := attemptAnswer("CancelMigration", attempt, resp.GetMigration(), err)
	if jerr := r.journal.EndAttempt(jid, state, phase, errMessage(err)); jerr != nil {
		return nil, fmt.Errorf("journalling the outcome of CancelMigration of attempt %s: %w", attempt, jerr)
	}
	if err != nil {
		return nil, err
	}
	return resp.GetMigration(), nil
}

// attemptAnswer is the journal's state and phase of a migration call of
// attempt answered m and err, and the error to return. An answer that names
// another attempt is no answer for this one: the call may have taken effect
// on it, unknown how, so it is Uncertain, and resolves no other call of the
// attempt.
func attemptAnswer(op, attempt string, m *machinev1alpha1.MigrationStatus, err error) (JournalState, machinev1alpha1.MigrationPhase, error) {
	if err != nil {
		return journalState(err), m.GetPhase(), err
	}
	if got := m.GetAttemptId(); got != attempt {
		return JournalUncertain, machinev1alpha1.MigrationPhase_MIGRATION_PHASE_UNSPECIFIED,
			fmt.Errorf("%w: %s of attempt %s answered for attempt %q", errOtherAttempt, op, attempt, got)
	}
	return JournalCompleted, m.GetPhase(), nil
}

// errOtherAttempt: a migration call was answered for another attempt.
var errOtherAttempt = errors.New("the answer names another migration attempt")

// journalState is the journal's state of a call answered err: Completed
// when answered, Failed when refused definitely or never made (the
// session ended), Uncertain otherwise (the call may have taken effect).
func journalState(err error) JournalState {
	switch {
	case err == nil:
		return JournalCompleted
	case sessionRefused(err):
		// The ending session refused the call before making it.
		return JournalFailed
	case eristatus.Reason(err) == eristatus.ReasonCancelled, Classify(err) != Transient:
		return JournalFailed
	}
	return JournalUncertain
}

// errMessage is err's message, "" for none.
func errMessage(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// reportedMigration returns inst's migration report when it shows attempt
// ended (Succeeded, or with positive evidence it never handed the machine
// over), and nil otherwise. A refused Migrate is reported in the instance's
// status alone, so a report the cache does not show yet is read past it: a
// reconcile queued before the report was written must not call Migrate
// again, and ends with errLagging, as it would undo what was written since,
// a Superseded Ready included.
func (r *instanceReconciler) reportedMigration(ctx context.Context, inst *runtimev1alpha1.MachineInstance, attempt string) (*runtimev1alpha1.InstanceMigrationStatus, error) {
	endedAt := func(m *runtimev1alpha1.InstanceMigrationStatus) bool {
		return settled(m, attempt) || m != nil && m.AttemptID == attempt && m.Phase == runtimev1alpha1.InstanceMigrationFailed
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

// NeedsPromote reports whether inst was a migration target, is the execution
// now, and was not promoted by its computelet yet: it reported a migration endpoint,
// which only a target does, and Promoted is not True. Its machine and interfaces are held
// in MIGRATION_TARGET mode until promoted: an ACTIVE re-acquire of them would
// conflict.
func NeedsPromote(inst *runtimev1alpha1.MachineInstance) bool {
	return isExecution(inst) && inst.Status.Migration != nil &&
		inst.Status.Migration.Endpoint != "" && !Promoted(inst)
}

// promote finalizes, on the target host, the migration inst received
// (migration spec §4.4): NetworkPlugin.Promote for every interface, through
// its plugin's socket (see pluginFor), VolumePlugin.Promote for every
// staged volume through the plugin that staged it (see volumePluginFor), then
// MachineRuntime.Promote, all idempotent, then the Promoted condition. The
// interfaces and the volumes go first: a pass that stops between finds the
// machine still a target, and promotes everything again.
//
// None of them is issued before every grant's provider handed it over (see
// handoffPending), nor if the guest's memory may not match its volumes (see
// memoryMatches): VolumeRuntime.Promote moved the writer authority to
// the target (design §4.24) and NetworkRuntime.Promote its identity, before
// the plugins activate them on this host and the runtime resumes the guest.
//
// Every Promote is journalled (design §4.19, §4.22.3): Completed when
// answered OK, left open and repeated otherwise, CompletionPending rather
// than Uncertain when every CompletionCondition held at its intent. A
// runtime Promote answered EXECUTION_STATE_LOST, or that shows the machine
// lost, is Failed for good, and so is the machine's promotion when its host
// reports the received state lost before any Promote (see ExecutionLost):
// no Promote of the target's epoch is made again, by this session or a
// later one, and the pass ends with errExecutionStateLost, or errMemoryDropped,
// before any call (design §4.22.2, "The recovery path"). Every Promote names the attempt
// the target received (ReceiveAttempt), and the runtime Promote is keyed by
// it.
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
	attempt := ReceiveAttempt(inst)
	if attempt == "" {
		return fmt.Errorf("%w: the migration target names no attempt it received (spec.migration.receiveAttemptID)", ErrInvalid)
	}
	machineKey := machineCallKey(ref)
	machineKey.Attempt = attempt
	if reason := r.journal.PromoteBarred(machineKey); reason != "" {
		return fmt.Errorf("%w: the journal says so of epoch %d; no Promote of it is made", promoteBarred(reason), ref.GetEpoch())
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
		via  volumeConn
		req  *volumepluginv1alpha1.PromoteRequest
	}
	var volumePromotes []volumePromote
	for _, v := range inst.Spec.Volumes {
		req, err := PromoteVolumeRequest(vols[v.AttachmentName])
		if err != nil {
			return err
		}
		conn, err := VolumeConnection(vols[v.AttachmentName])
		if err != nil {
			return err
		}
		p, err := r.volumePluginFor(req.GetAttachmentId(), conn.GetDriver())
		if err != nil {
			return fmt.Errorf("volume %s on host %s: %w", v.Name, r.host, err)
		}
		volumePromotes = append(volumePromotes, volumePromote{name: v.Name, via: p, req: req})
	}
	// Every host-scoped request names this host's incarnation.
	host, err := r.incarnation(ctx, inst.Spec.HostRef.Generation)
	if err != nil {
		return err
	}
	for _, req := range reqs {
		req.Host = host
	}
	for _, p := range volumePromotes {
		p.req.Host = host
	}
	for _, iface := range inst.Spec.Interfaces {
		if err := r.setFinalizer(ctx, nets[iface.AttachmentName], true); err != nil {
			return err
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if err := r.setFinalizer(ctx, vols[vol.AttachmentName], true); err != nil {
			return err
		}
	}
	// The machine as its host reports it: a received state it reports lost
	// is definite, and nothing is promoted; the receive it reports decides
	// whether the Promotes are completions (CompletionConditions).
	observed, err := r.existingMachine(ctx, ref)
	if err != nil {
		return err
	}
	if ExecutionLost(observed) {
		return r.barPromote(machineKey, ReasonExecutionStateLost, fmt.Sprintf("its host reports the machine %v, receive %v", observed.GetState(), observed.GetReceive().GetState()))
	}
	if StandsStill(observed) {
		// The host holds it as its own, so it was promoted here, and a later
		// migration away failed: there is nothing left to promote.
		return r.setMigration(ctx, inst, inst.Status.Migration, true)
	}
	a, err := r.readAllocation(ctx, inst)
	if err != nil {
		return err
	}
	cond := completionConditions(inst, nets, vols, a, ReceivedAttempt(observed))
	for _, iface := range inst.Spec.Interfaces {
		if refusal := a.check(inst, opPromote, iface.Name, nets[iface.AttachmentName].Spec.PluginName()); refusal != nil {
			return refusal
		}
	}
	if refusal := a.check(inst, opPromote, "", ""); refusal != nil {
		return refusal
	}
	// The providers' own handoff goes first (design §4.22.2, §4.24): every
	// grant's central original promoted and taken as an active holder's
	// (VolumeRuntime.Promote, NetworkRuntime.Promote), then this host's
	// plugins, then the runtime.
	if pending := handoffPending(inst, nets, vols); pending != "" {
		return fmt.Errorf("%w: %s", errHandoffPending, pending)
	}
	// Then whether the guest goes on with its memory: decided once, before the
	// first Promote on this host.
	if !r.journal.KeepsMemory(machineKey) {
		if unmatched := memoryMatches(inst, vols); unmatched != "" {
			return r.barPromote(machineKey, ReasonMemoryDropped, "the guest's memory may not match its volumes: "+unmatched)
		}
		if err := r.journal.KeepMemory(machineKey); err != nil {
			return fmt.Errorf("journalling that %s goes on with its memory: %w", machineKey.describe(), err)
		}
	}
	for i, iface := range inst.Spec.Interfaces {
		key := JournalKey{Kind: AttachmentNetwork, Attachment: reqs[i].GetAttachmentId(), Machine: ref.GetId(), MachineUID: ref.GetMachineId(),
			Epoch: reqs[i].GetEpoch(), Name: iface.Name, Plugin: via[i].name}
		id, err := r.beginPromote(key, cond)
		if err != nil {
			return err
		}
		_, err = eriCall(ctx, r, via[i].endpoint, via[i].client.Promote, reqs[i])
		if jerr := r.endPromote(id, key, err, false); jerr != nil {
			return jerr
		}
		if err != nil {
			return fmt.Errorf("promoting interface %s: %w", iface.Name, err)
		}
	}
	// The guest runs on all of its volumes or on none: each is tried, and one that is
	// not taken over ends the pass. The next one repeats all, which the journal takes
	// for the same calls.
	if err := eachDisk(len(volumePromotes), func(i int) error {
		p := volumePromotes[i]
		key := JournalKey{Kind: AttachmentVolume, Attachment: p.req.GetAttachmentId(), Machine: ref.GetId(), Name: p.req.GetVolumeId(), Epoch: p.req.GetEpoch(),
			Plugin: p.via.Name}
		id, err := r.beginPromote(key, cond)
		if err != nil {
			return err
		}
		_, err = eriCall(ctx, r, p.via.Endpoint, p.via.client.Promote, p.req)
		if jerr := r.endPromote(id, key, err, false); jerr != nil {
			return jerr
		}
		if err != nil {
			return fmt.Errorf("promoting volume %s: %w", p.name, err)
		}
		return nil
	}); err != nil {
		return err
	}
	// The runtime Promote lets the machine run here: the gate is evaluated
	// again, past the cache, right before it (design §4.22.2, step 10).
	if a, err = r.readAllocation(ctx, inst); err != nil {
		return err
	}
	if refusal := a.check(inst, opPromote, "", ""); refusal != nil {
		return refusal
	}
	id, err := r.beginPromote(machineKey, cond)
	if err != nil {
		return err
	}
	resp, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.Promote, &machinev1alpha1.PromoteRequest{Ref: ref, AttemptId: attempt})
	evidence := PromoteUncertain
	if err == nil {
		evidence = PromoteEvidence(ref, resp.GetMachine())
		if evidence == PromoteUncertain {
			err = fmt.Errorf("%w: the promoted machine is %v", errPromoteUnconfirmed, resp.GetMachine().GetState())
		}
	}
	if jerr := r.endPromote(id, machineKey, err, evidence == PromoteLost); jerr != nil {
		return jerr
	}
	switch {
	case eristatus.Reason(err) == eristatus.ReasonExecutionStateLost:
		return fmt.Errorf("%w: %v", errExecutionStateLost, err)
	case evidence == PromoteLost:
		return fmt.Errorf("%w: the promoted machine is %v", errExecutionStateLost, resp.GetMachine().GetState())
	case errors.Is(err, errPromoteUnconfirmed):
		return err
	case err != nil:
		return fmt.Errorf("promoting the machine: %w", err)
	}
	return r.setMigration(ctx, inst, inst.Status.Migration, true)
}

// machineCallKey keys the calls about a machine: its ERI id, Machine UID and epoch.
func machineCallKey(ref *machinev1alpha1.MachineRef) JournalKey {
	return JournalKey{Machine: ref.GetId(), MachineUID: ref.GetMachineId(), Epoch: ref.GetEpoch()}
}

// beginPromote records the intent of a Promote of key, a completion when
// cond holds.
func (r *instanceReconciler) beginPromote(key JournalKey, cond CompletionConditions) (uint64, error) {
	why := ""
	if !cond.Holds() {
		why = "not a completion: " + cond.Missing()
	}
	id, err := r.journal.BeginCompletion(JournalPromote, key, cond.Holds(), why)
	if err != nil {
		return 0, fmt.Errorf("journalling Promote of %s: %w", key.describe(), err)
	}
	return id, nil
}

// endPromote records the outcome of the Promote id of key, answered err,
// lost when its answer showed the machine lost (see promoteOutcome).
func (r *instanceReconciler) endPromote(id uint64, key JournalKey, err error, lost bool) error {
	state, reason := promoteOutcome(err, lost)
	if jerr := r.journal.EndCall(id, state, reason, errMessage(err)); jerr != nil {
		return fmt.Errorf("journalling the outcome of Promote of %s: %w", key.describe(), jerr)
	}
	return nil
}

// errExecutionStateLost: the target's execution state is definitively gone
// (its VMM ended after the transfer): it is never promoted, and central is
// asked to recover it (see executionLost).
var errExecutionStateLost = errors.New("the machine's execution state is lost")

// errMemoryDropped: the guest's memory may not match its volumes, so the target
// is never promoted, and central is asked to start the Machine from them (see
// executionLost).
var errMemoryDropped = errors.New("the guest's memory is dropped")

// memoryMatches names the volumes of inst, whose grants are all handed over,
// that the guest's memory may not match, and why, "" if the guest may go on with
// it (M5 contracts 13.7). For every volume, the source was its last writer
// (status.handover.source), and nothing that the guest was told is written is
// missing: the source's host vouched for that (status.handover.complete), or the
// source's runtime told the guest of no write before the volume's backend had it
// (spec.migration.durableWrites), which a Fence of the source cannot undo. The
// latter says nothing of what another writer left in the volume.
func memoryMatches(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment) string {
	durable := inst.Spec.Migration != nil && inst.Spec.Migration.DurableWrites
	var unmatched []string
	for _, v := range inst.Spec.Volumes {
		switch h := vols[v.AttachmentName].Status.Handover; {
		case h == nil || h.Source != runtimev1alpha1.HandoverReleased && h.Source != runtimev1alpha1.HandoverFenced:
			unmatched = append(unmatched, "volume "+v.Name+" may have had another writer since the migration's source")
		case !h.Complete && !durable:
			unmatched = append(unmatched, "volume "+v.Name+" may lack writes that the guest was told are done")
		}
	}
	return strings.Join(unmatched, ", ")
}

// errHandoffPending: a grant's provider has not taken the target as the
// active holder yet (see handoffPending): nothing is promoted on the host,
// and the pass looks again soon. The grant copy's status, which the cell agent
// delivers, enqueues the instance too.
var errHandoffPending = errors.New("waiting for the providers' handoff")

// handoffPending names the grant copies of inst whose provider has not
// taken them as an active holder's at their epoch yet, "" when none: a
// copy is handed over once it is Active and its Ready condition, as its
// provider wrote it in central, is True with reason Ready. A target's
// grant reports MigrationTarget until its provider's ACTIVE Publish (a
// volume) or Commit (a network) succeeded, which follows the provider's
// own Promote of a held target: the writer handoff of a volume (§4.24),
// the identity transfer of a network attachment. A volume also has to say how its
// source ended (promotedEpoch at its epoch, and handover, written in one apply);
// a network grant's promotedEpoch does not count, as it stays unset when the
// target was never committed as one. Partial handoff keeps the guest paused: no plugin and
// no runtime Promote is issued.
//
// That Ready counts for this handoff alone. A volume grant is one
// publication: its epoch is immutable, and the copy is matched to inst (see
// volumeReadyFor), so no other attempt's Ready is on it. A network grant's
// copy must be inst's too, and its Ready of the binding it shows now (see
// committedAsBound).
func handoffPending(inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) string {
	var pending []string
	handedOver := func(mode runtimev1alpha1.GrantMode, conds []metav1.Condition) bool {
		ready := meta.FindStatusCondition(conds, runtimev1alpha1.ConditionReady)
		return mode == runtimev1alpha1.GrantModeActive && ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == runtimev1alpha1.ReasonReady
	}
	for _, iface := range inst.Spec.Interfaces {
		if na := nets[iface.AttachmentName]; !grantOf(na, inst) || !handedOver(na.Spec.Mode, na.Status.Conditions) || !committedAsBound(na) {
			pending = append(pending, "interface "+iface.Name)
		}
	}
	for _, v := range inst.Spec.Volumes {
		if va := vols[v.AttachmentName]; !handedOver(va.Spec.Mode, va.Status.Conditions) || va.Status.PromotedEpoch != va.Spec.Epoch || va.Status.Handover == nil {
			pending = append(pending, "volume "+v.Name)
		}
	}
	return strings.Join(pending, ", ")
}

// committedAsBound reports whether the network grant copy na was last
// committed with the binding it shows now, at its epoch. The provider
// writes committedBinding in the same apply as the Ready of its Commit;
// without it, Ready says less: it is True with reason Ready once the grant
// is prepared, before any Commit, and it still speaks of the earlier
// binding when the binding changed and the provider has not seen it.
func committedAsBound(na *runtimev1alpha1.NetworkAttachment) bool {
	bound, committed := na.Status.Binding, na.Status.CommittedBinding
	return bound != nil && committed != nil && apiequality.Semantic.DeepEqual(committed, bound) && committed.Epoch == na.Spec.Epoch
}

// errPromoteUnconfirmed: the Promote was answered, but the machine it
// observed proves neither the promotion nor the loss; the promotion is
// repeated later.
var errPromoteUnconfirmed = errors.New("the promotion is not confirmed by the machine observed")

// PromoteOutcome is what the machine a Promote returned proves.
type PromoteOutcome int

const (
	// PromoteUncertain: nothing; the Promote is repeated.
	PromoteUncertain PromoteOutcome = iota
	// PromoteConfirmed: the instance's own machine exists and runs (or is
	// stopped) on this host: promoted.
	PromoteConfirmed
	// PromoteLost: its execution state is gone.
	PromoteLost
)

func (o PromoteOutcome) String() string {
	return [...]string{"Uncertain", "Confirmed", "Lost"}[o]
}

// PromoteEvidence is what m, the machine a Promote of ref returned, proves.
// Only the machine ref names (its id, Machine UID and epoch) counts. One
// TERMINATED, or whose execution state is lost, lost it; one RUNNING or
// STOPPED is promoted; anything else (no machine, PENDING while its VMM
// does not answer) proves nothing: a timeout or a failed inspection is
// never evidence of the loss.
func PromoteEvidence(ref *machinev1alpha1.MachineRef, m *machinev1alpha1.Machine) PromoteOutcome {
	got := m.GetRef()
	if m == nil || got.GetId() != ref.GetId() || got.GetMachineId() != ref.GetMachineId() || got.GetEpoch() != ref.GetEpoch() {
		return PromoteUncertain
	}
	switch {
	case m.GetExecutionState() == machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST,
		m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED:
		return PromoteLost
	case m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING,
		m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:
		return PromoteConfirmed
	}
	return PromoteUncertain
}
