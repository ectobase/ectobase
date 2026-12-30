// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/backoff"
	"github.com/ectobase/ectobase/internal/guestactivation"
	"github.com/ectobase/ectobase/internal/redact"
	"github.com/ectobase/ectobase/internal/startqueue"
)

// endpointsRetry is how soon an instance is reconciled again while the
// host's endpoints are not ready.
const endpointsRetry = time.Second

// instanceReconciler drives the host's ERI services for the instances bound to it.
type instanceReconciler struct {
	client.Client
	// reader reads from the apiserver, past the cache.
	reader  client.Reader
	host    string
	resync  time.Duration
	restage time.Duration
	// migrationPoll replaces resync while a source's migration runs (see
	// Migrating).
	migrationPoll time.Duration
	// callTimeout bounds every ERI call (see eriCall).
	callTimeout time.Duration
	eps         *endpoints
	machines    machinev1alpha1.MachineRuntimeClient

	// terminatedGrace is how long a machine must stay TERMINATED before its
	// instance asks for recovery (see watchTerminated), timed in terminated
	// by now (nil: time.Now).
	terminatedGrace time.Duration
	terminated      terminations
	now             func() time.Time
	// recent holds the last successful stages of each instance, under eps.pass.
	recent map[types.UID]stageWindow
	swept  time.Time
	// journal records the migration calls (see Journal).
	journal *Journal
}

// Reconcile drives one instance (see reconcile). A returned error, which
// controller-runtime logs, is redacted of the credentials of the instance's
// volume connections (see secrets), as every message the reconciler writes
// is (see setStatus and setMigration): a host must not echo them (ERI
// §7.6), so this is a defence in depth.
func (r *instanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.eps.pass.Lock()
	defer r.eps.pass.Unlock()
	res, err := r.reconcile(ctx, req)
	if err == nil {
		return res, nil
	}
	if errors.Is(err, errPluginGone) {
		// The instance shows it (see setPlugins); look again after the
		// resync interval, as the plugin coming back enqueues nothing.
		ctrl.LoggerFrom(ctx).Info("holding attachments whose plugin is gone; looking again after the resync interval",
			"reason", problem(err, errPluginGone), "after", r.resync)
		return ctrl.Result{RequeueAfter: r.resync}, nil
	}
	secrets, listErr := r.secrets(ctx, req.Namespace, req.Name)
	if listErr != nil {
		return res, redact.Withhold(err, fmt.Sprintf("an error whose message is withheld, as it may echo a volume credential: %v", listErr))
	}
	return res, secrets.Error(err)
}

// secrets returns the credentials of the authorizations of the volume grant
// copies of the instance name in namespace, read from the cache, in every
// form a host may echo them (see ConnectionSecrets).
func (r *instanceReconciler) secrets(ctx context.Context, namespace, name string) (redact.Secrets, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("listing the volume grant copies to redact: %w", err)
	}
	var s redact.Secrets
	for i := range list.Items {
		va := &list.Items[i]
		if va.Spec.InstanceName != name || va.Status.Authorization == nil {
			continue
		}
		conn, err := VolumeConnection(va)
		if err != nil {
			conn = &corev1alpha1.VolumeConnection{} // no attributes to echo it with
		}
		conn.Credential = va.Status.Authorization.Credential
		ConnectionSecrets(&s, conn)
	}
	return s, nil
}

func (r *instanceReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// The cache holds only instances labelled with this host; hostRef is the binding.
	if inst.Spec.HostRef == nil || inst.Spec.HostRef.Name != r.host {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		// Nothing is reconciled while the host's endpoints fail their check.
		// The check passing enqueues nothing, so look again soon: right
		// after start, the first beat may simply not have finished yet.
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}

	if !inst.DeletionTimestamp.IsZero() {
		if held, err := r.holds(ctx, inst); err != nil || !held {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.release(ctx, inst)
	}
	if Rejected(inst) {
		// Its host cannot fit it: nothing is acquired again, and what was is
		// released, until its host scheduler binds it elsewhere.
		if held, err := r.holds(ctx, inst); err != nil || !held {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.release(ctx, inst)
	}
	if inst.Spec.Reservation != nil {
		return ctrl.Result{}, nil // it only holds a place yet: nothing is done for it
	}
	switch inst.Spec.Role {
	case runtimev1alpha1.RoleExecution, runtimev1alpha1.RoleMigrationTarget:
	default:
		return ctrl.Result{}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonUnsupported,
			Message: fmt.Sprintf("the computelet does not act on %s instances", inst.Spec.Role),
		})
	}
	over, err := r.over(ctx, inst)
	if errors.Is(err, errGenerationUnknown) {
		ctrl.LoggerFrom(ctx).Info("looking again soon", "reason", err.Error(), "bound", inst.Spec.HostRef.Generation)
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if over != "" {
		return r.reconcileOver(ctx, inst, over)
	}
	if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
		return r.reconcileTarget(ctx, inst)
	}
	if NeedsPromote(inst) && !Held(inst) {
		// The promotion goes first: a hot-unplug the target cannot make, or
		// a removed boot volume, would otherwise keep the Machine a target,
		// which only its promotion lets run. A STALE_EPOCH or FENCED Promote
		// is Superseded: recovery handles the Machine (migration spec §7).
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
		err = r.promote(ctx, inst, nets, vols)
		switch {
		case errors.Is(err, errGone):
			return ctrl.Result{}, nil
		case errors.Is(err, errExecutionStateLost), errors.Is(err, errMemoryDropped):
			return r.executionLost(ctx, inst, err)
		case errors.Is(err, errPromoteUnconfirmed):
			ctrl.LoggerFrom(ctx).Info("the promotion is not confirmed yet; promoting again later", "reason", err.Error())
			return ctrl.Result{RequeueAfter: min(r.migrationPoll, r.resync)}, nil
		case errors.Is(err, errHandoffPending):
			ctrl.LoggerFrom(ctx).Info("the providers have not handed the grants over yet; promoting later", "reason", err.Error())
			return ctrl.Result{RequeueAfter: min(r.migrationPoll, r.resync)}, nil
		}
		if err != nil {
			return r.fail(ctx, inst, err)
		}
	}
	// What inst no longer names is let go all the same: that does not depend on
	// what the machine does.
	read, unobserved := r.observe(ctx, inst)
	disks := disksOnTheWay(inst, read)
	if err := r.letGoMigrated(ctx, inst); err != nil {
		return ctrl.Result{}, err
	}
	copies, gone, again, err := r.releaseRemoved(ctx, inst, read, errors.Is(unobserved, errMachineUnread))
	if err != nil {
		return ctrl.Result{}, err
	}
	res, err := r.reconcileRest(ctx, inst, read, unobserved, disks, copies, gone)
	if err == nil && again > 0 && (res.RequeueAfter == 0 || again < res.RequeueAfter) {
		res.RequeueAfter = again
	}
	return res, err
}

// reconcileRest is the pass for inst after what it does not name any more of its interfaces
// was let go. read is its machine, or unobserved why nobody knows it, and gone are the
// interfaces that stay held for want of their plugin. copies are the grant copies of all.
func (r *instanceReconciler) reconcileRest(ctx context.Context, inst *runtimev1alpha1.MachineInstance, read *machinev1alpha1.Machine, unobserved error, disks *onTheWay, copies networks, gone []string) (ctrl.Result, error) {
	if unobserved != nil {
		if err := r.setPlugins(ctx, inst, gone); err != nil {
			return ctrl.Result{}, err
		}
		if errors.Is(unobserved, errMachineUnread) && Classify(unobserved) != Superseded {
			return ctrl.Result{}, unobserved // backoff: the status would show a state nobody saw
		}
		return r.fail(ctx, inst, unobserved)
	}
	held, err := r.releaseRemovedVolumes(ctx, inst, disks)
	if err != nil {
		return ctrl.Result{}, err
	}
	if held != nil {
		// A removed volume the machine may still have plugged keeps its grant
		// copy, and with it the Volume. Look again after the resync interval.
		// realize does not run, so the condition names only gone.
		if err := r.setPlugins(ctx, inst, gone); err != nil {
			return ctrl.Result{}, err
		}
		if Held(inst) {
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
		return ctrl.Result{RequeueAfter: disks.again(r.clock(), r.resync)}, r.setStatus(ctx, inst, inst.Status.State, *held)
	}
	if Held(inst) {
		return ctrl.Result{}, r.setPlugins(ctx, inst, gone)
	}
	if err := r.setFinalizer(ctx, inst, true); err != nil {
		return ctrl.Result{}, ignoreErrGone(err)
	}

	nets, vols, waits, err := r.grants(ctx, inst, disks)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waits != "" {
		if err := r.setPlugins(ctx, inst, gone); err != nil {
			return ctrl.Result{}, err
		}
		var res ctrl.Result
		if inst.Spec.Power == runtimev1alpha1.PowerOff {
			res.RequeueAfter = r.resync // its machine may still be stopping
		}
		return res, r.waitForGrants(ctx, inst, waits)
	}
	machine, kept, err := r.realize(ctx, inst, nets, vols, disks)
	if err != nil {
		// Staging can have succeeded, but a refused CreateMachine
		// must be tried again before this execution can become Ready.
		delete(r.recent, inst.UID)
		if errors.Is(err, errGone) {
			return ctrl.Result{}, nil
		}
		return r.fail(ctx, inst, err)
	}
	if err := r.setPlugins(ctx, inst, append(gone, kept...)); err != nil {
		return ctrl.Result{}, err
	}
	volumes, err := Volumes(disks.without(inst), vols)
	if err != nil {
		return ctrl.Result{}, err
	}
	differ, err := r.sayInterfaces(ctx, inst, copies, machine, disks.whyLate(), true)
	if err != nil {
		return ctrl.Result{}, err
	}
	report, migrateErr := r.migrateSource(ctx, inst, machine, cmp.Or(disks.String(), openPlug("volume", r.openPlugs(machine.GetRef(), JournalAttachVolume)),
		openPlug("interface", r.openPlugs(machine.GetRef(), JournalAttachInterface)), disksDiffer(volumes, machine), differ))
	report = withDurableWrites(report, inst.Status.Migration, machine)
	if res, ok := lagging(migrateErr, r.resync); ok {
		return res, nil
	}
	if migrateErr != nil && report == nil {
		// Its recovery does not wait for the answer, if the machine has ended.
		if _, err := r.watchTerminated(ctx, inst, machine, ""); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, migrateErr // backoff
	}
	if migrateErr != nil {
		// A STALE_EPOCH or FENCED Migrate: Superseded, then reported
		// Failed. Superseded goes first, so a pass that sees the report
		// sees the instance held too, and cannot report it Ready again.
		res, err := r.fail(ctx, inst, migrateErr)
		if err != nil {
			return res, err
		}
		return res, r.setMigration(ctx, inst, report, Promoted(inst))
	}
	if NeverHandedOver(report) && !settled(inst.Status.Migration, report.AttemptID) {
		// The attempt may have ended since the machine was read.
		ref, err := MachineRef(inst)
		if err != nil {
			return ctrl.Result{}, err
		}
		now, err := r.existingMachine(ctx, ref)
		if err != nil {
			return ctrl.Result{}, err
		}
		if now != nil {
			machine = now
		}
	}
	still := StandsStill(machine)
	if still {
		// Before the report that the migration failed: central starts no other
		// attempt for a guest that stands still.
		if err := r.setStatus(ctx, inst, runtimev1alpha1.InstanceStatePaused, pausedReady(machine)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.setMigration(ctx, inst, report, Promoted(inst)); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.letGoMigrated(ctx, inst); err != nil {
		return ctrl.Result{}, err
	}
	state := State(machine.GetState())
	// The ERI has no watch: observe the machine, and its migration, again
	// after the resync interval, or when a terminated machine's grace ends,
	// or after the migration poll interval while its migration runs.
	again, err := r.watchTerminated(ctx, inst, machine, "")
	if err != nil {
		return ctrl.Result{}, err
	}
	if Migrating(inst) {
		again = min(again, r.migrationPoll)
	}
	again = disks.again(r.clock(), again)
	if still {
		return ctrl.Result{RequeueAfter: again}, nil
	}
	ready := ReadyFor(inst.Spec.Power, state)
	if state == runtimev1alpha1.InstanceStateRunning && ready.Status == metav1.ConditionTrue {
		disks.say(&ready, lacking(machine, volumes))
	}
	var observed *runtimev1alpha1.InstanceGuestActivation
	if differ == "" && disks.String() == "" {
		observed = guestActivation(inst, machine, vols, nets, r.clock())
	}
	return ctrl.Result{RequeueAfter: again}, r.setStatusAndVolumes(ctx, inst, state, ready, disks.volumeStatus(inst, vols, machine), observed)
}

// watchTerminated asks central to recover inst once its machine has stayed
// Terminated (see Terminated, and Unanswered) for longer than the grace period, as the
// local clock times it (terminated-recovery spec §1), and returns when to
// observe the machine again: when the grace period ends, if sooner than the
// resync interval. There is no grace for a machine whose generation is over, as
// nothing brings it back; over then says why (see over). A machine that leaves the
// state before starts anew. A migration that is still open may be answered within the grace
// period. An answer that comes later finds the epoch released, and changes nothing. The
// request is applied under RecoveryFieldManager (see
// RecoveryRequest).
func (r *instanceReconciler) watchTerminated(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, over string) (time.Duration, error) {
	now := r.clock()
	since := r.terminated.observe(inst.UID, Terminated(inst, machine) || Unanswered(inst, machine), now)
	if since.IsZero() {
		return r.resync, nil
	}
	grace := r.terminatedGrace
	if over != "" {
		grace = 0
	}
	if wait := since.Add(grace).Sub(now); wait > 0 {
		// Look again just past the grace period's end.
		return min(r.resync, wait+10*time.Millisecond), nil
	}
	obj := RecoveryRequest(inst, r.host, grace, metav1.NewTime(now))
	if obj == nil {
		return r.resync, nil
	}
	c := &obj.Status.Conditions[0]
	if over != "" {
		c.WithMessage(over)
	}
	if Unanswered(inst, machine) {
		c.WithMessage(*c.Message + unansweredMessage)
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(RecoveryFieldManager), client.ForceOwnership); err != nil {
		return 0, ignoreGone(fmt.Errorf("asking for the recovery of a terminated machine: %w", err))
	}
	return r.resync, nil
}

// clock is the time.
func (r *instanceReconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// realize runs the create sequence (spec §6). It builds everything it can
// without calling the host first, so an invalid instance acquires nothing.
// It then attaches every interface through its plugin's socket (see
// pluginFor), stages the volume grants through their plugins (see
// volumePluginFor and previousStages), creates the machine, and corrects its power.
// Every call is idempotent, so a reconcile after a partial failure simply
// repeats the sequence. A MigrationTarget instance is acquired in
// MIGRATION_TARGET mode (see InstanceGrantMode), and its power is not
// corrected; nor is a source's while its migration holds it (see
// MigrationHolds).
//
// A staged volume reaches the machine through its staged device (see
// StagedVolumes). A source whose machine migrated away stages nothing (see
// MigratedAway); its machine exists, and a repeated CreateMachine ignores
// its volumes (ERI spec §7.6).
//
// For a machine that is TERMINATED nothing is called: no guest uses a device of
// it again, and an Attach or a Stage that fails, as after a restart of the host,
// would keep its recovery from being asked for (see watchTerminated).
//
// A plugin dropped while in use (spec §4.1): an interface of an
// execution whose plugin the host no longer serves (see pluginFor), but that
// was realized here already, is kept: its grant copy carries the computelet's
// finalizer and the host's machine is the instance's and has the interface
// (see keeps). Nothing is attached or detached for it; the machine is read
// instead of created, and its power is still corrected, so the machine is
// observed as before. realize returns
// one message per such interface (see setPlugins). Any other interface
// whose plugin is missing (a new instance or interface, a migration target)
// fails the pass with errPluginUnavailable. A volume the running machine has
// is kept in the same way while its volume plugin is out (see
// keepsVolume); the Host's VolumePluginsReady shows that. So is one whose
// grant copy carries no authorization for this host now: an authorization
// decides what is staged, never what runs. A volume the machine lacks is
// staged only with one (see authorizeStage). An execution's machine is
// started, created or powered on, only with every volume staged under its
// authorization in the same pass (see authorizeStart).
//
// A guest that runs gets the volumes and the interfaces that it lacks (see plugRunning and
// plugCards). What such a one waits for is noted in disks, and ends the pass for no other (see
// onTheWay). Nothing is started in such a pass.
func (r *instanceReconciler) realize(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment, disks *onTheWay) (*machinev1alpha1.Machine, []string, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return nil, nil, err
	}
	named := disks.without(inst)
	volumes, err := Volumes(named, vols)
	if err != nil {
		return nil, nil, err
	}

	// The machine's interfaces come from the attaches, so they are filled in
	// below; building the request now checks the class.
	create, err := CreateMachineRequest(named, nil, volumes)
	if err != nil {
		return nil, nil, err
	}
	// existing is the host's machine (nil: the host has none). What it has
	// already is adopted without the allocation check; whatever it lacks is
	// gated (design §4.8, "Gated operations").
	existing, err := r.existingMachine(ctx, ref)
	if err != nil {
		return nil, nil, err
	}
	own := ownMachine(existing, ref)
	if own && existing.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED {
		return existing, nil, nil
	}
	if disksOnTheWay(inst, existing) == nil {
		if disks.any() {
			return nil, nil, &gateRefusal{Reason: runtimev1alpha1.ReasonPending, Waits: true,
				Message: "the guest ran, and does not any more; it starts again once this is settled: " + disks.String()}
		}
		disks = nil // a start needs every disk
	} else if disks != nil {
		disks.machine = existing
	}
	g := &gate{r: r, inst: inst}
	for _, na := range nets {
		g.attachments = append(g.attachments, na.BackendAttachmentID())
	}
	for _, va := range vols {
		g.attachments = append(g.attachments, va.BackendAttachmentID())
	}
	// attaches[i] is nil for an interface kept without its plugin.
	attaches := make([]*networkpluginv1alpha1.AttachRequest, len(named.Spec.Interfaces))
	via := make([]pluginConn, len(named.Spec.Interfaces))
	var kept []string
	for i, iface := range named.Spec.Interfaces {
		na := nets[iface.AttachmentName]
		p, kinds, err := r.pluginFor(iface.Name, na)
		if errors.Is(err, errPluginUnavailable) && isExecution(inst) &&
			controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet) {
			if keeps(existing, ref, iface.Name, na) {
				kept = append(kept, fmt.Sprintf("%s: the running machine keeps it, and nothing is attached or detached for it until the plugin is back",
					problem(err, errPluginUnavailable)))
				continue
			}
		}
		var req *networkpluginv1alpha1.AttachRequest
		if err == nil {
			req, err = AttachRequest(inst, iface.Name, na, kinds)
		}
		if err != nil {
			if disks.waitsForCard(iface, na, err) {
				continue
			}
			return nil, nil, err
		}
		attaches[i], via[i] = req, p
	}
	// Every host-scoped request names this host's incarnation.
	host, err := r.incarnation(ctx, inst.Spec.HostRef.Generation)
	if err != nil {
		return nil, nil, err
	}
	stages, keptVolumes, err := r.stageRequests(named, vols, ref, existing, host, disks)
	if err != nil {
		return nil, nil, err
	}
	if len(keptVolumes) > 0 {
		ctrl.LoggerFrom(ctx).Info("the machine keeps volumes whose plugin is out, or that no authorization covers now; nothing is staged for them", "volumes", keptVolumes)
	}
	for _, a := range attaches {
		if a != nil {
			a.Host = host
		}
	}
	// The finalizer keeps each grant copy, which carries the attachment id,
	// until Detach has run, and each volume grant copy, and with it the
	// Volume, until the machine no longer uses the disk and it is unstaged.
	// Every copy gets it before the first ERI call, so a copy that is gone
	// stops the sequence with nothing acquired.
	for _, iface := range disks.without(named).Spec.Interfaces {
		if err := r.setFinalizer(ctx, nets[iface.AttachmentName], true); err != nil {
			return nil, nil, err
		}
	}
	for _, vol := range disks.without(named).Spec.Volumes {
		if err := r.setFinalizer(ctx, vols[vol.AttachmentName], true); err != nil {
			return nil, nil, err
		}
	}

	attachedBy := make(map[string]*networkpluginv1alpha1.AttachResponse, len(named.Spec.Interfaces))
	for i, iface := range named.Spec.Interfaces {
		if attaches[i] == nil {
			continue
		}
		na := nets[iface.AttachmentName]
		attached, err := r.attach(ctx, g, inst, iface, na, via[i], attaches[i], own && networks(nets).hasCard(existing, iface))
		if err == nil && disks != nil && !networks(nets).hasCard(existing, iface) {
			// The VM is not recovered for an interface that its guest never had.
			if msg := Rebound(na, attached); msg != "" {
				err = &gateRefusal{Reason: runtimev1alpha1.ReasonPending, Message: msg}
			}
		}
		if err != nil {
			if disks.waitsForCard(iface, na, err) {
				continue
			}
			return nil, nil, err
		}
		attachedBy[iface.AttachmentName] = attached
		create.Spec.Interfaces = append(create.Spec.Interfaces, Interface(iface.Name, attaches[i].GetAttachmentId(), attached))
	}
	var staged map[string]*corev1alpha1.VolumeDevice
	if len(stages) > 0 {
		staged, err = r.stage(ctx, g, ref, stages, disks, func(ctx context.Context, s *volumeStage) (context.Context, error) {
			if s.held {
				// The host may have lost the staging though it kept the
				// machine (a stopped one, over a reboot), so the repeat
				// stages on the same evidence as the first.
				err := r.authorizeStage(ctx, inst, s, types.UID(host.GetUid()))
				if _, refused := errors.AsType[*gateRefusal](err); refused {
					return nil, errStagingKept
				}
				return ctx, err
			}
			sctx, err := g.check(ctx, opStage, "", "")
			if err != nil {
				return nil, err
			}
			return sctx, r.authorizeStage(ctx, inst, s, g.a.hostUID)
		})
		if err != nil {
			return nil, nil, err
		}
		create.Spec.Volumes = StagedVolumes(create.Spec.Volumes, staged)
	} else {
		delete(r.recent, inst.UID)
	}

	machine := existing
	repeat := len(kept) == 0 && len(keptVolumes) == 0 && !disks.any()
	if repeat && own {
		// The machine may be gone since it was read, and a repeat would make
		// it anew: without the evidence for that it is left as read.
		err := r.authorizeStart(ctx, opCreate, inst, staged, types.UID(host.GetUid()))
		if _, refused := errors.AsType[*gateRefusal](err); err != nil && !refused {
			return nil, nil, err
		}
		repeat = err == nil
	}
	if repeat {
		cctx := ctx
		if !own {
			var err error
			if cctx, err = g.check(ctx, opCreate, "", ""); err != nil {
				return nil, nil, err
			}
			if err := r.authorizeStart(ctx, opCreate, inst, staged, g.a.hostUID); err != nil {
				return nil, nil, err
			}
		}
		// A repeated CreateMachine returns the machine the host has.
		created, err := eriCall(cctx, r, endpointMachineRuntime, r.machines.CreateMachine, create)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", errCreateMachine, err)
		}
		machine = created.GetMachine()
	}
	// A migration target's power follows its promotion, and a source's is
	// held by its migration (see MigrationHolds). A TERMINATED machine is
	// never powered on again: its VM died, a host refuses to start it, and
	// its recovery is central's (see watchTerminated). One that is to be off
	// was powered off at the start of the pass (see observe).
	if on := machinev1alpha1.Power_POWER_ON; Power(inst.Spec.Power) == on && inst.Spec.Role != runtimev1alpha1.RoleMigrationTarget &&
		!MigrationHolds(inst, machine) && machine.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED && machine.GetPower() != on {
		if machine, err = r.unplugRemoved(ctx, inst, nets, machine); err != nil {
			return nil, nil, err
		}
		if left := networks(nets).leftover(inst, machine); len(left) > 0 {
			return nil, nil, &gateRefusal{Reason: runtimev1alpha1.ReasonPending, Waits: true,
				Message: fmt.Sprintf("the VM starts once the card of interface %s, which was removed, is out of it", cardNames(left))}
		}
		pctx, err := g.check(ctx, opPowerOn, "", "")
		if err != nil {
			return nil, nil, err
		}
		if err := r.authorizeStart(ctx, opPowerOn, inst, staged, g.a.hostUID); err != nil {
			return nil, nil, err
		}
		if err := r.plug(pctx, ref, machine, create.Spec.Volumes, create.Spec.Interfaces); err != nil {
			return nil, nil, err
		}
		if machine, err = r.updatePower(pctx, inst, ref, on); err != nil {
			return nil, nil, err
		}
	}
	if disks != nil {
		if machine, err = r.plugRunning(ctx, g, inst, machine, create.Spec.Volumes, staged, vols, disks); err != nil {
			return nil, nil, err
		}
		if machine, err = r.plugCards(ctx, g, inst, machine, create.Spec.Interfaces, nets, disks); err != nil {
			return nil, nil, err
		}
	}
	r.bind(ctx, inst, nets, attachedBy)
	return machine, kept, nil
}

// attach makes the Attach of iface, inst's, through p. held: the machine has it already, so
// the call is a repeat. Any other is gated, and needs its live grant.
func (r *instanceReconciler) attach(ctx context.Context, g *gate, inst *runtimev1alpha1.MachineInstance, iface runtimev1alpha1.InstanceInterface, na *runtimev1alpha1.NetworkAttachment,
	p pluginConn, req *networkpluginv1alpha1.AttachRequest, held bool) (*networkpluginv1alpha1.AttachResponse, error) {
	if !held {
		var err error
		if ctx, err = g.check(ctx, opAttach, iface.Name, na.Spec.PluginName()); err != nil {
			return nil, err
		}
		if err := r.authorizeAttach(ctx, inst, na); err != nil {
			return nil, err
		}
	}
	attached, err := eriCall(ctx, r, p.endpoint, p.client.Attach, req)
	if err != nil {
		return nil, fmt.Errorf("%w %s: %w", errAttach, iface.Name, err)
	}
	return attached, CheckBinding(iface.Name, attached)
}

// ownMachine reports whether machine is the one of ref.
func ownMachine(machine *machinev1alpha1.Machine, ref *machinev1alpha1.MachineRef) bool {
	return machine != nil && machine.GetRef().GetMachineId() == ref.GetMachineId() && machine.GetRef().GetEpoch() == ref.GetEpoch()
}

// observe reads the machine of inst before anything else is done for inst, and
// powers it off when inst is to be off: a guest is stopped whatever the state
// of its grants and its plugins, and a failed Attach, Stage or unplug does not
// keep it running. The state it observes goes to inst and to its status, as the
// rest of the pass may not come to observe one: a state reported at inst's
// generation was seen at that generation. Central goes by that: it takes a
// volume from a guest that runs, and never from one that is yet to start.
//
// A machine that shows off gets the power-off too, while a power-on of it has no known
// outcome: that one may still come, and only a later request keeps it from starting the
// guest. The machine is reported Stopped once the power-off was answered.
//
// The machine is left as it is while a migration holds it (see
// MigrationHolds), and a TERMINATED one, whose VM died, has nothing to stop. A
// machine the host no longer has runs no guest, whatever inst still says.
//
// It returns the machine, nil if there is none or nobody asked, and fails with
// errMachineUnread if the machine could not be read.
func (r *instanceReconciler) observe(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*machinev1alpha1.Machine, error) {
	if Held(inst) {
		return nil, nil
	}
	ref, err := MachineRef(inst)
	if errors.Is(err, ErrInvalid) {
		return nil, nil // realize never called the host, and reports it
	}
	if err != nil {
		return nil, err
	}
	machine, err := r.existingMachine(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errMachineUnread, err)
	}
	if machine == nil {
		state := runtimev1alpha1.InstanceStatePending
		switch s := inst.Status.State; {
		case s == "" || s == runtimev1alpha1.InstanceStateTerminated:
			return nil, nil
		case inst.Spec.Power == runtimev1alpha1.PowerOff:
			state = runtimev1alpha1.InstanceStateStopped
		case s != runtimev1alpha1.InstanceStateRunning && s != runtimev1alpha1.InstanceStatePaused:
			return nil, nil
		}
		return nil, r.setState(ctx, inst, state, ReadyFor(inst.Spec.Power, state))
	}
	if off := machinev1alpha1.Power_POWER_OFF; Power(inst.Spec.Power) == off && !MigrationHolds(inst, machine) &&
		machine.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED && (machine.GetPower() != off || r.journal.openPowerOn(ref)) {
		updated, err := r.updatePower(ctx, inst, ref, off)
		if err != nil {
			// What the error is reported with. Stopped is the word that no guest starts
			// any more, which only the answer gives.
			if inst.Status.State = State(machine.GetState()); inst.Status.State == runtimev1alpha1.InstanceStateStopped {
				inst.Status.State = runtimev1alpha1.InstanceStatePending
			}
			return nil, err
		}
		machine = updated
	}
	state := State(machine.GetState())
	ready := ReadyFor(inst.Spec.Power, state)
	if StandsStill(machine) {
		state, ready = runtimev1alpha1.InstanceStatePaused, pausedReady(machine)
	}
	return machine, r.setState(ctx, inst, state, ready)
}

// errMachineUnread is observe's failure to read the machine: nothing is known of
// it in this pass.
var errMachineUnread = errors.New("reading the machine")

// setState is setStatus for a state that inst does not show yet, and has inst
// show it for the rest of the pass. That a machine is stopped is said anew at
// every generation: central ends an epoch by it, which a stop before the last
// power-on does not permit.
func (r *instanceReconciler) setState(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState, ready metav1.Condition) error {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady); state == inst.Status.State &&
		(state != runtimev1alpha1.InstanceStateStopped || c != nil && c.ObservedGeneration == inst.Generation) {
		return nil
	}
	if err := r.setStatus(ctx, inst, state, ready); err != nil {
		return err
	}
	inst.Status.State = state
	return nil
}

// plug gives machine, of ref, which is about to be powered on, those of volumes and
// of cards that it lacks: a guest starts with all that its instance names, or not at
// all. That is how one reaches a machine that is off; a guest that runs gets it by
// plugRunning and plugCards, and nothing is plugged into a machine that still stops. A
// repeat after a lost answer, or by the next computelet, finds it plugged or
// plugs it again, which is the same call. Under the quarantine that a lost answer
// brings, only that call is made (repeatOf), and the start waits for its end.
func (r *instanceReconciler) plug(ctx context.Context, ref *machinev1alpha1.MachineRef, machine *machinev1alpha1.Machine, volumes []*machinev1alpha1.Volume, cards []*machinev1alpha1.Interface) error {
	lacks := lacking(machine, volumes)
	cards = slices.DeleteFunc(slices.Clone(cards), func(card *machinev1alpha1.Interface) bool {
		return slices.ContainsFunc(machine.GetInterfaces(), func(has *machinev1alpha1.Interface) bool {
			return has.GetName() == card.GetName() && (has.GetAttachmentId() == "" || has.GetAttachmentId() == card.GetAttachmentId())
		})
	})
	if len(lacks)+len(cards) > 0 && !stopped(machine) {
		var with []string
		if len(lacks) > 0 {
			with = append(with, volumeNames(lacks))
		}
		if len(cards) > 0 {
			with = append(with, "interface "+cardNames(cards))
		}
		return &gateRefusal{Reason: runtimev1alpha1.ReasonPending, Waits: true,
			Message: fmt.Sprintf("the machine is still being stopped; it starts again with %s", strings.Join(with, " and "))}
	}
	for _, card := range cards {
		if _, err := eriCall(repeatOf(ctx, JournalAttachInterface), r, endpointMachineRuntime, r.machines.AttachInterface, &machinev1alpha1.AttachInterfaceRequest{Ref: ref, Interface: card}); err != nil {
			return fmt.Errorf("%w %s: %w", errPlugCard, card.GetName(), err)
		}
	}
	for _, v := range lacks {
		if _, err := eriCall(repeatOf(ctx, JournalAttachVolume), r, endpointMachineRuntime, r.machines.AttachVolume, &machinev1alpha1.AttachVolumeRequest{Ref: ref, Volume: v}); err != nil {
			return fmt.Errorf("%w %s: %w", errPlug, v.GetName(), err)
		}
	}
	return nil
}

// lacking are those of volumes that machine does not have plugged, of that
// attachment where machine says which.
func lacking(machine *machinev1alpha1.Machine, volumes []*machinev1alpha1.Volume) []*machinev1alpha1.Volume {
	return slices.DeleteFunc(slices.Clone(volumes), func(v *machinev1alpha1.Volume) bool {
		return keepsVolume(machine, machine.GetRef(), v.GetName(), v.GetAttachmentId())
	})
}

// volumeNames names volumes for a message.
func volumeNames(volumes []*machinev1alpha1.Volume) string {
	names := make([]string, 0, len(volumes))
	for _, v := range volumes {
		names = append(names, v.GetName())
	}
	return "volume " + strings.Join(names, ", ")
}

// updatePower sets the machine of ref, inst's, to power. The generation orders
// the requests: a delayed one never undoes a later one at a runtime promising
// safe retry of UpdatePower.
func (r *instanceReconciler) updatePower(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref *machinev1alpha1.MachineRef, power machinev1alpha1.Power) (*machinev1alpha1.Machine, error) {
	updated, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.UpdatePower, &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: power, Generation: inst.Generation})
	if err != nil {
		return nil, fmt.Errorf("updating power: %w", err)
	}
	return updated.GetMachine(), nil
}

// existingMachine reads the host's machine of ref, nil when it has none.
func (r *instanceReconciler) existingMachine(ctx context.Context, ref *machinev1alpha1.MachineRef) (*machinev1alpha1.Machine, error) {
	got, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.GetMachine, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	switch {
	case status.Code(err) == codes.NotFound:
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("reading the machine: %w", err)
	}
	return got.GetMachine(), nil
}

// keeps reports whether machine (nil: none) is the host's record that the
// interface name, attached through the grant copy na, was realized for the
// machine of ref:
//   - machine is ref's machine at ref's epoch, as CreateMachine would check
//     (another machine, or another epoch's, vouches for nothing), and
//   - it has an interface name of na's attachment_id. An interface of that
//     name with another one is another attachment's: one whose Attach failed
//     after the name was reused, say.
func keeps(machine *machinev1alpha1.Machine, ref *machinev1alpha1.MachineRef, name string, na *runtimev1alpha1.NetworkAttachment) bool {
	if machine == nil || machine.GetRef().GetMachineId() != ref.GetMachineId() || machine.GetRef().GetEpoch() != ref.GetEpoch() {
		return false
	}
	id, err := attachmentID(na)
	return err == nil && slices.ContainsFunc(machine.GetInterfaces(), func(i *machinev1alpha1.Interface) bool {
		return i.GetName() == name && i.GetAttachmentId() == id
	})
}

// keepsVolume reports whether machine (nil: none) is ref's machine at its
// epoch and has the volume name, of attachment where it says which.
func keepsVolume(machine *machinev1alpha1.Machine, ref *machinev1alpha1.MachineRef, name, attachment string) bool {
	if machine == nil || machine.GetRef().GetMachineId() != ref.GetMachineId() || machine.GetRef().GetEpoch() != ref.GetEpoch() {
		return false
	}
	return slices.ContainsFunc(machine.GetVolumes(), func(v *machinev1alpha1.Volume) bool {
		return v.GetName() == name && (v.GetAttachmentId() == "" || v.GetAttachmentId() == attachment)
	})
}

// errPluginUnavailable marks an interface or a volume whose plugin this host
// does not have, or that fails its check, or (an interface's) has no device
// kind the grant accepts: the instance reports
// Ready=False/PluginUnavailable, naming the plugin and the host, and is
// retried after the resync interval. Nothing goes through another plugin's
// socket.
var errPluginUnavailable = errors.New("plugin unavailable")

// errAmbiguousDriver marks a volume whose driver two plugins of the host
// claim: neither is called, and the instance reports
// Ready=False/AmbiguousDriver and is retried after the resync interval.
var errAmbiguousDriver = errors.New("two volume plugins claim one driver")

// pluginFor returns the socket of the plugin na pins and the device kinds
// its Attach accepts (see AcceptedKinds). A grant that pins no plugin names
// no socket, and is ErrInvalid.
func (r *instanceReconciler) pluginFor(iface string, na *runtimev1alpha1.NetworkAttachment) (pluginConn, []corev1alpha1.DeviceKind, error) {
	if na.Spec.PluginName() == "" {
		return pluginConn{}, nil, fmt.Errorf("%w: interface %s: its grant pins no network plugin", ErrInvalid, iface)
	}
	p, ok := r.eps.Plugin(na.Spec.PluginName())
	if !ok {
		return pluginConn{}, nil, fmt.Errorf("%w: interface %s needs network plugin %q, which host %s does not have or which fails its check", errPluginUnavailable, iface, na.Spec.PluginName(), r.host)
	}
	kinds := AcceptedKinds(p.kinds, na.Spec.DeviceKinds)
	if len(kinds) == 0 {
		return pluginConn{}, nil, fmt.Errorf("%w: interface %s: host %s realizes device kinds %v through network plugin %q, and its grant accepts %v",
			errPluginUnavailable, iface, r.host, p.kinds, na.Spec.PluginName(), na.Spec.DeviceKinds)
	}
	return p, kinds, nil
}

// bind reports on each network grant copy of inst where its interface was
// plumbed (see BindingStatus), once the machine is created: a host that
// cannot create it, and rejects it to another host at the same epoch, never
// becomes the host its interface is committed on.
//
// A binding the copy shows at the epoch is never overwritten with other
// bytes (see Rebound): the backend keeps the one it committed. An
// execution then asks central to recover it (BindingChangedRequest), which
// moves the Machine to a new epoch with new grants.
//
// Nothing here stops the instance's pass: a write that fails is logged,
// and repeated on the next resync, while the instance's status, migration
// and termination watch go on.
func (r *instanceReconciler) bind(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, attached map[string]*networkpluginv1alpha1.AttachResponse) {
	log := ctrl.LoggerFrom(ctx)
	var rebound []string
	for _, iface := range inst.Spec.Interfaces {
		na, resp := nets[iface.AttachmentName], attached[iface.AttachmentName]
		if resp == nil {
			continue // kept without its plugin (see realize): not attached in this pass
		}
		if msg := Rebound(na, resp); msg != "" {
			rebound = append(rebound, msg)
			continue
		}
		obj := BindingStatus(na, resp)
		if obj == nil {
			continue
		}
		if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); ignoreGone(err) != nil {
			log.Error(err, "reporting the binding", "interface", iface.Name)
		}
	}
	if len(rebound) == 0 {
		return
	}
	msg := strings.Join(rebound, "; ")
	if !isExecution(inst) {
		// A migration target's grants go with its attempt; its source runs on.
		log.Info("a migration target's host answered another binding; leaving it to its attempt", "rebound", msg)
		return
	}
	obj := BindingChangedRequest(inst, msg, metav1.Now())
	if obj == nil {
		return
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(RecoveryFieldManager), client.ForceOwnership); ignoreGone(err) != nil {
		log.Error(err, "asking for the recovery of an instance whose interface was rebound")
	}
}

// volumeStage is the Stage of one instance volume, through its plugin.
type volumeStage struct {
	name  string
	via   volumeConn
	req   *volumepluginv1alpha1.StageRequest
	grant *runtimev1alpha1.VolumeAttachment
	// held: the instance's machine has the volume already, so its Stage is a
	// repeat, and req has its credential. Any other Stage is gated.
	held bool
	// version is the grant version read past the cache by authorizeStage.
	version string
}

// volumePluginFor is the volume plugin attachment is acted on through: the
// one that staged it, by name, whatever the plugins claim now (see
// Journal.StagedBy); one not staged yet goes by its driver (see
// endpoints.VolumePluginFor).
func (r *instanceReconciler) volumePluginFor(attachment, driver string) (volumeConn, error) {
	plugin, staged, err := r.journal.StagedBy(attachment)
	switch {
	case err != nil:
		return volumeConn{}, err
	case staged:
		return r.eps.VolumePlugin(plugin)
	}
	return r.eps.VolumePluginFor(driver)
}

// stageRequests builds the Stage of every volume of inst on host, each with
// its plugin. A volume existing, the machine of ref, has already is kept, and named
// instead, while its plugin cannot be told or called (not a migration
// target's), or its grant copy carries no authorization for host.
func (r *instanceReconciler) stageRequests(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment,
	ref *machinev1alpha1.MachineRef, existing *machinev1alpha1.Machine, host *corev1alpha1.HostIncarnation, disks *onTheWay) ([]volumeStage, []string, error) {
	var stages []volumeStage
	var kept []string
	for _, v := range inst.Spec.Volumes {
		va := vols[v.AttachmentName]
		req, err := StageRequest(inst, va)
		if err != nil {
			return nil, nil, err
		}
		req.Host = host
		held := keepsVolume(existing, ref, v.Name, req.GetAttachmentId())
		p, err := r.volumePluginFor(req.GetAttachmentId(), req.GetConnection().GetDriver())
		if err != nil {
			if isExecution(inst) && held {
				kept = append(kept, fmt.Sprintf("%s: %v", v.Name, err))
				continue
			}
			if disks.waits(inst, v.Name, va, err) {
				continue
			}
			return nil, nil, fmt.Errorf("volume %s on host %s: %w", v.Name, r.host, err)
		}
		if held {
			if !authorized(va, inst, host) {
				kept = append(kept, v.Name+": its grant carries no authorization for this host")
				continue
			}
			req.Connection.Credential = va.Status.Authorization.Credential
		}
		stages = append(stages, volumeStage{name: v.Name, via: p, req: req, grant: va, held: held})
	}
	return stages, kept, nil
}

// errStagingKept answers for a volume the machine has: its Stage is not
// repeated, and what the machine has stays as it is.
var errStagingKept = errors.New("the volume stays as it is staged")

// stage stages the volumes in order, returning only devices staged in
// this pass. A disk left as it is (errStagingKept or a recent repeat)
// can never count towards a start. A source whose machine migrated away stages
// nothing (see MigratedAway), and gets none.
func (r *instanceReconciler) stage(ctx context.Context, g *gate, ref *machinev1alpha1.MachineRef, stages []volumeStage, disks *onTheWay,
	check func(ctx context.Context, s *volumeStage) (context.Context, error)) (map[string]*corev1alpha1.VolumeDevice, error) {
	inst := g.inst
	away, err := r.migratedAway(ctx, inst, ref)
	if err != nil || away {
		return nil, err
	}
	staged := make(map[string]*corev1alpha1.VolumeDevice, len(stages))
	before := r.previousStages(g, ref, disks)
	next := stageWindow{at: before.at, versions: make(map[types.UID]stageVersion, len(stages))}
	for _, s := range stages {
		sctx, err := check(ctx, &s)
		if err == nil && before.keeps(s, disks) {
			next.versions[s.grant.UID] = s.checked()
			continue
		}
		var device *corev1alpha1.VolumeDevice
		if err == nil {
			device, err = r.stageOne(sctx, s)
		}
		if errors.Is(err, errStagingKept) || err != nil && disks.waits(inst, s.name, s.grant, err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		staged[s.name] = device
		// The live read supplies the credential, but the cached
		// grant supplied the volume id. A success with an older
		// copy says nothing about a request built from the new one.
		if s.version == s.grant.ResourceVersion {
			next.versions[s.grant.UID] = s.checked()
		}
	}
	if settledExecution(inst) {
		r.recent[inst.UID] = next
	}
	return staged, nil
}

func (r *instanceReconciler) stageOne(ctx context.Context, s volumeStage) (*corev1alpha1.VolumeDevice, error) {
	resp, err := eriCall(ctx, r, s.via.Endpoint, s.via.client.Stage, s.req)
	if err != nil {
		// The cache, which secrets reads, may not show this credential yet.
		var echoed redact.Secrets
		ConnectionSecrets(&echoed, s.req.GetConnection())
		return nil, fmt.Errorf("%w %s: %w", errStage, s.name, echoed.Error(err))
	}
	if resp.GetDevice().GetKind() == nil {
		return nil, fmt.Errorf("%w: staging volume %s returned no device", ErrInvalid, s.name)
	}
	return resp.GetDevice(), nil
}

// migratedAway reads inst's machine while a source's migration is in play
// (inst has a target endpoint, or a source's migration report, which names
// the endpoint it migrated to), and reports whether it migrated away (see
// MigratedAway). Otherwise it calls nothing: only a source's machine can
// migrate away, and a target's report, which names only its own endpoint,
// would have every instance ever migrated to this host read on every
// resync. A source whose endpoint was withdrawn, or cleared, still has its
// report.
func (r *instanceReconciler) migratedAway(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref *machinev1alpha1.MachineRef) (bool, error) {
	if TargetEndpoint(inst) == "" && (inst.Status.Migration == nil || inst.Status.Migration.TargetEndpoint == "") {
		return false, nil
	}
	got, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.GetMachine, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	if ignoreERINotFound(err) != nil {
		return false, fmt.Errorf("reading the machine before staging its volumes: %w", err)
	}
	return MigratedAway(inst, got.GetMachine()), nil
}

// sayTransient returns err, a transient error of a pass for inst, having shown
// it on inst if its host answered UNAVAILABLE, or not in time, and its guest does not
// run: this may say what the start waits for, as requests from before that the
// storage has not answered, and nothing else shows it. A guest that runs is left
// Ready: a plugin or a runtime that restarts does it no harm.
func (r *instanceReconciler) sayTransient(ctx context.Context, inst *runtimev1alpha1.MachineInstance, err error) error {
	if s, code := inst.Status.State, status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded || s == runtimev1alpha1.InstanceStateRunning || s == runtimev1alpha1.InstanceStatePaused {
		return err
	}
	return errors.Join(err, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPending, Message: err.Error()}))
}

// waitForGrants reports Ready=False/WaitingForGrants, for the grant of what.
// Grant copy changes re-enqueue the instance.
func (r *instanceReconciler) waitForGrants(ctx context.Context, inst *runtimev1alpha1.MachineInstance, what string) error {
	return r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonWaitingForGrants,
		Message: fmt.Sprintf("waiting for the grant copy of %s to be Ready at the instance's epoch", what),
	})
}

// errCreateMachine and errStage mark an error of CreateMachine and of Stage, which
// realize returns wrapped: a host that cannot fit a new machine, or a disk it makes
// locally for one, rejects it (see fail). errPlug marks one of AttachVolume, errAttach
// of Attach, and errPlugCard of AttachInterface.
var (
	errCreateMachine = errors.New("creating machine")
	errStage         = errors.New("staging volume")
	errPlug          = errors.New("plugging volume")
	errAttach        = errors.New("attaching interface")
	errPlugCard      = errors.New("plugging interface")
)

// fail reacts to an error of realize as its Outcome says (spec §7). A
// CreateMachine or a Stage answered INSUFFICIENT_CAPACITY (NoFit) for a machine the
// host does not have rejects inst (see reject); any other NoFit is reported
// in place and retried after the resync interval, like a Conflict: a machine
// the host has is never released for want of room.
func (r *instanceReconciler) fail(ctx context.Context, inst *runtimev1alpha1.MachineInstance, err error) (ctrl.Result, error) {
	// A gated operation the allocation check refused (design §4.8): not
	// made; the instance is neither rejected nor released, and is looked at
	// again soon.
	if refusal, ok := errors.AsType[*gateRefusal](err); ok {
		return ctrl.Result{RequeueAfter: min(gateRetry, r.resync)}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: refusal.Reason, Message: refusal.Message,
		})
	}
	if errors.Is(err, errPluginUnavailable) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPluginUnavailable, Message: err.Error(),
		})
	}
	if errors.Is(err, errAmbiguousDriver) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonAmbiguousDriver, Message: err.Error(),
		})
	}
	// An intent the journal could not record: the call was not made (design
	// §4.19, "Durability failures").
	if errors.Is(err, ErrJournalUnwritable) || errors.Is(err, ErrJournalUnverified) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: ReasonJournalUnwritable, Message: err.Error(),
		})
	}
	outcome := Classify(err)
	if outcome == Transient {
		return ctrl.Result{}, r.sayTransient(ctx, inst, err) // backoff
	}
	if outcome == NoFit && (errors.Is(err, errCreateMachine) || errors.Is(err, errStage)) {
		absent, gerr := r.machineAbsent(ctx, inst)
		if gerr != nil {
			return ctrl.Result{}, gerr
		}
		if absent {
			return ctrl.Result{}, r.reject(ctx, inst, err)
		}
	}
	var result ctrl.Result
	if outcome == Conflict || outcome == NoFit {
		result.RequeueAfter = r.resync
	}
	return result, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
		Status: metav1.ConditionFalse, Reason: outcome.Reason(), Message: err.Error(),
	})
}

// reject gives inst back to its host scheduler, as its host cannot fit its
// machine (terminated-recovery spec §3; err is CreateMachine's or Stage's answer):
// Ready=False/NoFit first, so that no later pass acquires anything for it
// again (see Rejected), then the release of everything acquired for it on
// this host (see release), its own finalizer last. The host scheduler binds
// it to another host once that finalizer is gone, and never back here: this
// host tombstoned the holders it released (see AnnotationRejectedHosts).
func (r *instanceReconciler) reject(ctx context.Context, inst *runtimev1alpha1.MachineInstance, err error) error {
	if serr := r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit,
		Message: fmt.Sprintf("host %s cannot fit the machine, and gives it back to be placed on another host: %v", r.host, err),
	}); serr != nil {
		return serr
	}
	return r.release(ctx, inst)
}

// machineAbsent reports whether the host has no machine for inst.
func (r *instanceReconciler) machineAbsent(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (bool, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return false, err
	}
	_, err = eriCall(ctx, r, endpointMachineRuntime, r.machines.GetMachine, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	switch {
	case status.Code(err) == codes.NotFound:
		return true, nil
	case err != nil:
		return false, fmt.Errorf("reading the machine the host cannot fit: %w", err)
	}
	return false, nil
}

// release undoes the create sequence (spec §6, Delete):
//  1. DeleteMachine
//  2. Detach for every interface whose grant copy carries an attachment id,
//     dropping the copy's finalizer (see detach)
//  3. Detach every other grant copy of the instance that still carries the
//     computelet's finalizer: an interface removed from the instance after it
//     was attached, whose copy it no longer names (see removed)
//  4. Unstage every volume grant copy of the instance that the computelet
//     holds, staged or not, and drop its finalizer with what the plugin said
//     (see releaseVolume): with the machine gone, no disk is plugged any more
//  5. drop the instance's own finalizer
//
// Cleanup verbs never fail on staleness, so release runs for a superseded
// instance too, and NotFound counts as done. A release whose ids are missing
// (ErrInvalid) has nothing to release under them, and is logged and skipped.
// Until every other release succeeds the finalizers stay.
//
// An interface whose plugin the host no longer serves stays held (see
// errPluginGone), and so does the instance's own finalizer, while the rest
// is released: the machine is deleted first, so no other interface or
// volume is in use any more. The instance then reports
// NetworkPluginsReady=False/PluginUnavailable (see setPlugins), naming
// each such interface and how to free it, and release returns errPluginGone.
// A volume whose plugin is out stays held in the same way; the instance
// then reports Ready=False/PluginUnavailable, unless its Ready already says
// that it was superseded or rejected, which its host scheduler acts on.
func (r *instanceReconciler) release(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	delete(r.recent, inst.UID)
	log := ctrl.LoggerFrom(ctx)
	ref, err := r.deleteMachine(ctx, inst)
	if err != nil {
		return err
	}
	if ref != nil {
		// The source epoch is retired: its attempts' records go, as their
		// tombstones do on the host.
		if err := r.journal.Forget(ref.GetId()); err != nil {
			return fmt.Errorf("forgetting the machine's migration attempts: %w", err)
		}
	}
	// gone are the interfaces held for want of their plugin.
	var gone []string
	// Every grant copy is read past the cache, which can lag behind the
	// finalizer this computelet applied before it attached.
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := r.reader.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if err := r.detach(ctx, inst, iface.Name, na); err != nil {
			if !errors.Is(err, errPluginGone) {
				return err
			}
			gone = append(gone, problem(err, errPluginGone))
		}
	}
	// The lists carry the host label, as the cache does (cell-apiserver spec
	// §6): a copy this host holds always carries it, since the binding
	// controller removes it only once no hold remains.
	own := client.MatchingLabels{runtimev1alpha1.LabelHost: r.host}
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.reader.List(ctx, list, client.InNamespace(inst.Namespace), own); err != nil {
		return fmt.Errorf("listing grant copies: %w", err)
	}
	for i := range list.Items {
		if na := &list.Items[i]; removed(inst, na) {
			if err := r.detach(ctx, inst, na.Spec.Interface, na); err != nil {
				if !errors.Is(err, errPluginGone) {
					return err
				}
				gone = append(gone, problem(err, errPluginGone))
			}
		}
	}
	// The machine is gone, so no volume grant copy is in use any more: every
	// one the computelet holds for the instance is let go, read past the cache
	// as the network grant copies are.
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.reader.List(ctx, vols, client.InNamespace(inst.Namespace), own); err != nil {
		return fmt.Errorf("listing volume grant copies: %w", err)
	}
	host, err := r.incarnation(ctx, inst.Spec.HostRef.Generation)
	if err != nil {
		return err
	}
	var goneVolumes []string
	var pending error
	for i := range vols.Items {
		if va := &vols.Items[i]; heldVolume(inst, va) {
			err := r.releaseVolume(ctx, va, host)
			switch {
			case errors.Is(err, errPluginGone):
				goneVolumes = append(goneVolumes, problem(err, errPluginGone))
			case errors.Is(err, errBindingPending):
				pending = err
			case err != nil:
				return err
			}
		}
	}
	if err := r.setPlugins(ctx, inst, gone); err != nil {
		return err
	}
	if len(goneVolumes) > 0 && !Held(inst) && !Rejected(inst) {
		if err := r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPluginUnavailable, Message: pluginsMessage(goneVolumes),
		}); err != nil {
			return err
		}
	}
	if gone = append(gone, goneVolumes...); len(gone) > 0 {
		return fmt.Errorf("%w: %s", errPluginGone, pluginsMessage(gone))
	}
	if pending != nil {
		// The copy changing enqueues the instance again.
		log.Info("holding a volume grant copy", "reason", pending.Error())
		return nil
	}
	r.terminated.forget(inst.UID)
	return r.setFinalizer(ctx, inst, false)
}

// deleteMachine deletes inst's machine and returns its ref, nil if inst has none:
// without its ids, realize never called the host, and nothing was acquired.
func (r *instanceReconciler) deleteMachine(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*machinev1alpha1.MachineRef, error) {
	del, err := DeleteMachineRequest(inst)
	if errors.Is(err, ErrInvalid) {
		ctrl.LoggerFrom(ctx).Info("deleting no machine: the instance has no machine ref", "reason", err.Error())
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if _, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.DeleteMachine, del); ignoreERINotFound(err) != nil {
		return nil, fmt.Errorf("deleting machine: %w", err)
	}
	return del.GetRef(), nil
}

// releaseRemovedVolumes hot-unplugs, while the instance lives, every volume
// whose grant copy the computelet holds but that the instance no longer names.
// The machine's DetachVolume runs first, then the Unstage of the plugin that
// staged it (see releaseVolume), and only once both succeeded (NotFound counts
// as done) is the copy's finalizer dropped: until then the copy, and through
// the cell agent the central grant and the Volume, stay held, so no other machine
// can take the Volume while this one may still have the disk plugged.
//
// A volume that the machine does not list is unplugged as well: an AttachVolume of it may
// still come, and the runtime's record may lack what its hypervisor has. Only its OK says
// that neither is so. One whose name another volume has was unplugged before that one got
// the name (see plugRunning). If the runtime does not promise safe retry
// of AttachVolume, a DetachVolume does not keep it from doing so, and the copy stays held
// until the machine is deleted: nothing is unstaged that a guest may get.
//
// A copy that is only being deleted is no order to unplug, while the instance
// names it: a guest that loses one disk and runs on goes on writing to the
// others, and what it leaves on them is no longer the state of one moment. The
// guest keeps the disk until the instance no longer names it, which is how
// central takes a volume from a running Machine, or until its machine is
// stopped (see stopped). The way out for a copy that nobody but its deletion
// takes away is therefore to power the Machine off and on.
//
// A held copy was named when the host scheduler had the host hold it. So one that
// the instance, read after the copy, does not name was taken from it. A cache that
// lags may show the copy of an added volume before the instance that names it.
//
// The boot volume is never hot-unplugged. A removed volume that the machine
// boots from (the instance's first volume, or one the machine reports with
// the boot order) keeps its copy until the machine is deleted.
//
// Nothing is unplugged while a live migration holds the machine (see
// MigrationHolds): the copies stay held, and no condition is reported, so the
// reconcile goes on to report the migration.
//
// It returns the Ready condition to report while a copy stays held for one
// of those reasons (BootVolumeInUse, VolumeDetachFailed, and WaitingForGrants
// for one that is only being deleted), or nil once every volume it is to
// release is released. A volume that cannot be taken from a guest that runs is
// noted in disks instead of VolumeDetachFailed: that holds up nothing else.
func (r *instanceReconciler) releaseRemovedVolumes(ctx context.Context, inst *runtimev1alpha1.MachineInstance, disks *onTheWay) (*metav1.Condition, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing volume grant copies: %w", err)
	}
	var gone []*runtimev1alpha1.VolumeAttachment
	var live *runtimev1alpha1.MachineInstance
	for i := range list.Items {
		va := &list.Items[i]
		if !removedVolume(inst, va) {
			continue
		}
		if va.DeletionTimestamp.IsZero() {
			if live == nil {
				live = &runtimev1alpha1.MachineInstance{}
				if err := r.reader.Get(ctx, client.ObjectKeyFromObject(inst), live); err != nil {
					return nil, client.IgnoreNotFound(err)
				}
			}
			if live.UID != inst.UID || namesVolume(live, va) {
				continue // the cache is behind; its event brings the next pass
			}
		}
		gone = append(gone, va)
	}
	if len(gone) == 0 {
		return nil, nil
	}

	host, err := r.incarnation(ctx, inst.Spec.HostRef.Generation)
	if err != nil {
		return nil, err
	}
	ref, err := MachineRef(inst)
	if errors.Is(err, ErrInvalid) {
		// Without its ids, realize never called the host: no machine has
		// the disk plugged.
		for _, va := range gone {
			if err := r.releaseVolume(ctx, va, host); err != nil && !errors.Is(err, errBindingPending) {
				return nil, err
			}
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// boot goes before failed, and failed before kept.
	var boot, failed, kept *metav1.Condition
	detachFailed := func(va *runtimev1alpha1.VolumeAttachment, has bool, err error) {
		if !disks.leaves(va, has, err) {
			failed = &metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonVolumeDetachFailed, Message: err.Error()}
		}
	}
	got, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.GetMachine, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	if ignoreERINotFound(err) != nil {
		detachFailed(gone[0], true, fmt.Errorf("reading the machine to unplug a removed volume: %w", err))
		return failed, nil
	}
	if disksOnTheWay(inst, got.GetMachine()) == nil {
		disks = nil
	}
	if MigrationHolds(inst, got.GetMachine()) {
		// The machine is left as it is while its migration holds it: every
		// removed volume keeps its copy until the migration ends Failed or
		// Cancelled, or the source's epoch is pruned.
		return nil, nil
	}
	plugged := map[string]*machinev1alpha1.Volume{}
	for _, v := range got.GetMachine().GetVolumes() {
		plugged[v.GetName()] = v
	}

	for _, va := range gone {
		name := va.Spec.Volume
		disk, isPlugged := plugged[name]
		if bootVolume(inst, va) || (isPlugged && disk.GetBootOrder() == BootOrder) {
			boot = &metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonBootVolumeInUse,
				Message: fmt.Sprintf("volume %s is the machine's boot volume, which is never hot-unplugged; its grant copy %s stays held until the machine is deleted", name, va.Name)}
			continue
		}
		if namesVolume(inst, va) && !stopped(got.GetMachine()) {
			kept = &metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonWaitingForGrants,
				Message: fmt.Sprintf("the grant copy %s of volume %s is being deleted while the instance names it; the guest keeps the disk until its machine is powered off", va.Name, name)}
			continue
		}
		attachment := va.BackendAttachmentID()
		open, _ := r.journal.openPlug(JournalAttachVolume, ref, name, attachment)
		var unplug []string
		switch has := disk.GetAttachmentId(); {
		case isPlugged && has == "":
			unplug = append(unplug, "")
			if open {
				unplug = append(unplug, attachment)
			}
		case open || got.GetMachine() != nil && (!isPlugged || has == attachment):
			unplug = append(unplug, attachment)
		}
		var err error
		for _, id := range unplug {
			if _, err = eriCall(ctx, r, endpointMachineRuntime, r.machines.DetachVolume, &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: name, AttachmentId: id}); ignoreERINotFound(err) != nil {
				break
			}
		}
		if ignoreERINotFound(err) != nil {
			disks.takes(name)
			detachFailed(va, true, unplugError(name, err))
			continue
		}
		if _, mayCome := r.journal.openPlug(JournalAttachVolume, ref, name, attachment); mayCome {
			disks.takes(name)
			detachFailed(va, true, fmt.Errorf("volume %s may still be plugged by a call that the runtime did not answer; its grant copy %s stays held until the machine is deleted", name, va.Name))
			continue
		}
		err = r.releaseVolume(ctx, va, host)
		if errors.Is(err, errBindingPending) {
			continue // never staged: the copy changing enqueues the instance
		}
		if err != nil {
			detachFailed(va, false, err)
		}
	}
	return cmp.Or(boot, failed, kept), nil
}

// stopped reports whether no guest runs in machine (nil: the host has none),
// by the runtime's word, nor will before this computelet asks for it: it is
// off as it was asked to be, or its VM died. One that is off although it is to
// run is not: the runtime may be starting it.
func stopped(machine *machinev1alpha1.Machine) bool {
	switch machine.GetState() {
	case machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED:
		return true
	case machinev1alpha1.MachineState_MACHINE_STATE_STOPPED:
		return machine.GetPower() == machinev1alpha1.Power_POWER_OFF
	}
	return machine == nil
}

// holds reports whether the computelet still holds inst, or, though it let go of
// it already, a volume grant copy of it: the host scheduler's label, which puts
// the hold on, may come late.
func (r *instanceReconciler) holds(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (bool, error) {
	if controllerutil.ContainsFinalizer(inst, runtimev1alpha1.FinalizerComputelet) {
		return true, nil
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, vols, client.InNamespace(inst.Namespace)); err != nil {
		return false, fmt.Errorf("listing volume grant copies: %w", err)
	}
	return slices.ContainsFunc(vols.Items, func(va runtimev1alpha1.VolumeAttachment) bool { return heldVolume(inst, &va) }), nil
}

// heldVolume reports whether va is a volume grant copy of inst that the
// computelet holds.
func heldVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return va.Spec.InstanceName == inst.Name && controllerutil.ContainsFinalizer(va, runtimev1alpha1.FinalizerComputelet)
}

// removedVolume reports whether va is a volume grant copy of inst that the
// computelet holds and is to release once it may: inst no longer names it, or
// it is being deleted. The cell agent deletes such a copy once its central grant is
// being deleted, and only the computelet can release it.
func removedVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return heldVolume(inst, va) && (!va.DeletionTimestamp.IsZero() || !namesVolume(inst, va))
}

// namesVolume reports whether va is the grant copy of one of inst's volumes.
func namesVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return slices.ContainsFunc(inst.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return v.AttachmentName == va.Name })
}

// bootVolume reports whether va grants inst's boot volume, its first.
func bootVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return len(inst.Spec.Volumes) > 0 && inst.Spec.Volumes[0].AttachmentName == va.Name
}

// removed reports whether na is a grant copy of inst that the computelet holds
// but inst no longer names: an interface removed after it was attached. The
// cell agent deletes such a copy, and only the computelet can release it.
func removed(inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) bool {
	if na.Spec.InstanceName != inst.Name || !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet) {
		return false
	}
	return !slices.ContainsFunc(inst.Spec.Interfaces, func(iface runtimev1alpha1.InstanceInterface) bool {
		return iface.AttachmentName == na.Name
	})
}

// errPluginGone marks a held interface or volume whose plugin the host no
// longer serves, or that its plugin forgot, so it cannot be released: that only ever goes through its
// own plugin, and the plugin's absence does not prove the attachment gone.
// For an interface:
// Its grant copy keeps the computelet's finalizer, and the instance reports
// NetworkPluginsReady=False/PluginUnavailable (see setPlugins) until the
// plugin is back or an operator removes that finalizer by hand. The pass is
// retried after the resync interval: the plugin coming back enqueues
// nothing.
var errPluginGone = errors.New("plugin gone")

// problem is err's message without its sentinel's prefix, for a condition.
func problem(err, sentinel error) string {
	return strings.TrimPrefix(err.Error(), sentinel.Error()+": ")
}

// detach releases inst's interface iface, attached through the grant copy
// na, then drops the copy's finalizer.
//
// Detach runs whenever the copy carries an attachment id, and is this
// instance's or carries the finalizer: an extra Detach is safe (NotFound
// counts as done, unless the plugin had attached it in this boot, see
// sessionConn.forgot), a missed one leaks the attachment. A held copy whose
// plugin the host no longer serves is errPluginGone, and stays held.
func (r *instanceReconciler) detach(ctx context.Context, inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment) error {
	if na.Spec.InstanceName != inst.Name && !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet) {
		return nil // another instance's grant, never attached by this one
	}
	if err := r.detachHeld(ctx, inst, iface, na); err != nil {
		return err
	}
	return r.setFinalizer(ctx, na, false)
}

// detachHeld is detach for a copy that stays held.
func (r *instanceReconciler) detachHeld(ctx context.Context, inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment) error {
	held := controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerComputelet)
	detach, err := DetachRequest(inst, iface, na)
	switch {
	case errors.Is(err, ErrInvalid):
		// The attachment id is gone, so nothing can be detached under it;
		// holding the finalizer would hold it forever.
		ctrl.LoggerFrom(ctx).Info("releasing no attachment: the grant copy has no attachment id", "interface", iface, "reason", err.Error())
	case err != nil:
		return err
	default:
		p, ok := r.eps.Plugin(na.Spec.PluginName())
		switch {
		case !ok && held:
			return fmt.Errorf("%w: interface %s was attached through network plugin %q, which host %s does not serve now, and it is only ever detached through it: restore the plugin's socket on the host, or remove the finalizer %s from grant copy %s by hand to forget the attachment",
				errPluginGone, iface, na.Spec.PluginName(), r.host, runtimev1alpha1.FinalizerComputelet, na.Name)
		case !ok:
			// Not held, and its plugin is not here: nothing was attached under it.
		default:
			if _, err := eriCall(ctx, r, p.endpoint, p.client.Detach, detach); errors.Is(err, errPluginForgot) {
				return forgotten("interface "+iface, r.host, err)
			} else if ignoreERINotFound(err) != nil {
				return fmt.Errorf("detaching interface %s: %w", iface, err)
			}
		}
	}
	return nil
}

// grants loads the grant copies inst names, by name. waits names the first
// interface or volume whose copy is missing, being deleted or not Ready, or of another
// instance;
// "" when all are there. A volume or an interface that disks takes note of is not among
// them, and is not waited for.
func (r *instanceReconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance, disks *onTheWay) (nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment, waits string, err error) {
	nets = map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		found, err := r.lookup(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na)
		if err != nil {
			return nil, nil, "", err
		}
		if !found || !networkReady(na) || !grantOf(na, inst) {
			if !found {
				na = nil
			}
			if disks.waitsForCard(iface, na, &gateRefusal{Reason: runtimev1alpha1.ReasonWaitingForGrants, Waits: true, Message: "it waits for its grant to be Ready"}) {
				continue
			}
			return nil, nil, "interface " + iface.Name, nil
		}
		nets[na.Name] = na
	}
	vols = map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, vol := range inst.Spec.Volumes {
		va := &runtimev1alpha1.VolumeAttachment{}
		found, err := r.lookup(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va)
		if err != nil {
			return nil, nil, "", err
		}
		usable := found && volumeReadyFor(va, inst)
		if !found {
			va = nil
		}
		var trouble error = &gateRefusal{Reason: runtimev1alpha1.ReasonWaitingForGrants, Waits: true, Message: "it waits for its grant to be Ready"}
		if usable {
			_, trouble = StageRequest(inst, va)
		}
		if trouble != nil && disks.waits(inst, vol.Name, va, trouble) {
			continue
		}
		if !usable {
			return nil, nil, "volume " + vol.Name, nil
		}
		vols[va.Name] = va
	}
	return nets, vols, "", nil
}

// networkReady reports whether a network grant copy is usable. One being deleted is not:
// nothing is (re-)attached through it. Its finalizer stays until the instance releases, as
// its machine has the interface. Whose it is, grantOf says, and not its epoch: an interface
// that was added later has epochs of its own.
func networkReady(na *runtimev1alpha1.NetworkAttachment) bool {
	return na.DeletionTimestamp.IsZero() && na.Status.Phase == runtimev1alpha1.GrantPhaseReady
}

// volumeReadyFor is networkReady for a volume grant copy. Its epoch is the
// volume's, taken from the Volume's counter in central, not the instance's,
// so the copy is matched to inst by its instanceName instead, which names
// inst at its epoch. A Machine re-created under its name reuses that name,
// so the copy must also be owned by inst (see grantOf). A copy that says that
// the host of the binding it shows let go of it is never taken again there; a
// source whose machine migrated away takes nothing, and only goes on to report.
func volumeReadyFor(va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance) bool {
	return va.DeletionTimestamp.IsZero() && va.Status.Phase == runtimev1alpha1.GrantPhaseReady &&
		va.Spec.InstanceName == inst.Name && grantOf(va, inst) && (!releasedAt(va) || migratedSource(inst))
}

func releasedAt(va *runtimev1alpha1.VolumeAttachment) bool {
	if a := va.Status.Authorization; a != nil && saidAt(va, a.BindingRevision) {
		return true
	}
	b := va.Status.HostBinding
	return b != nil && saidAt(va, b.Revision)
}

// grantOf reports whether the grant copy belongs to inst: an owner reference
// carries inst's UID. The cell agent owns every grant copy it delivers by its
// instance copy, and a Machine re-created under its name gets a new instance
// copy, so a lingering copy of the earlier incarnation never matches.
func grantOf(grant metav1.Object, inst *runtimev1alpha1.MachineInstance) bool {
	return slices.ContainsFunc(grant.GetOwnerReferences(), func(ref metav1.OwnerReference) bool {
		return ref.UID == inst.UID
	})
}

func (r *instanceReconciler) lookup(ctx context.Context, key client.ObjectKey, obj client.Object) (bool, error) {
	if err := r.Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// errGone stops a reconcile that found its instance or a grant copy deleted
// (or replaced) while adding a finalizer to it. Nothing may be acquired then:
// without the finalizer nothing would release it. The event that deleted or
// replaced the object enqueues the instance again.
var errGone = errors.New("the object is gone")

// ignoreErrGone ends a reconcile stopped by errGone without an error.
func ignoreErrGone(err error) error {
	if errors.Is(err, errGone) {
		return nil
	}
	return err
}

// setFinalizer adds (want) or drops the computelet's finalizer on an instance, a
// network grant copy or a volume grant copy. It is added by a server-side
// apply guarded by the object's UID: the finalizer is the only field the
// computelet applies on these objects. It is dropped by
// applyutil.DropFinalizer, which removes that entry alone: an apply of no
// finalizer would also remove the foregroundDeletion or orphan finalizer of
// the object's deletion.
//
// Adding it to an object that is gone returns an error wrapping errGone, so
// the caller acquires nothing. Dropping it from one that is gone is done.
func (r *instanceReconciler) setFinalizer(ctx context.Context, obj client.Object, want bool) error {
	if controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerComputelet) == want {
		return nil
	}
	if !want {
		if err := applyutil.DropFinalizer(ctx, r.Client, r.reader, obj, runtimev1alpha1.FinalizerComputelet); err != nil {
			return fmt.Errorf("dropping the finalizer of %s: %w", obj.GetName(), err)
		}
		return nil
	}
	finalizer := runtimev1alpha1.FinalizerComputelet
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		apply = runtimeac.MachineInstance(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	case *runtimev1alpha1.NetworkAttachment:
		apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	default:
		return fmt.Errorf("the computelet puts no finalizer on %T", obj)
	}
	if err := r.Apply(ctx, apply, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if isGone(err) {
			return fmt.Errorf("adding the finalizer to %s: %w: %w", obj.GetName(), errGone, err)
		}
		return fmt.Errorf("applying the finalizer of %s: %w", obj.GetName(), err)
	}
	controllerutil.AddFinalizer(obj, finalizer)
	return nil
}

// setStatus applies the status the computelet owns (see InstanceStatus), with
// Ready's message redacted of the credentials of inst's volume connections
// (see secrets): it often carries a host's error. The volumes stay as they were
// reported last, for a pass that ends before it knows them.
func (r *instanceReconciler) setStatus(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState, ready metav1.Condition) error {
	return r.setStatusAndVolumes(ctx, inst, state, ready, inst.Status.Volumes, nil)
}

func (r *instanceReconciler) setStatusAndVolumes(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState, ready metav1.Condition, volumes []runtimev1alpha1.InstanceVolumeStatus, observed *runtimev1alpha1.InstanceGuestActivation) error {
	secrets, err := r.secrets(ctx, inst.Namespace, inst.Name)
	if err != nil {
		return err
	}
	ready.Message = secrets.String(ready.Message)
	for i := range volumes {
		volumes[i].Message = secrets.String(volumes[i].Message)
	}
	obj := InstanceStatus(inst, r.host, state, volumes, ready, metav1.Now())
	rv, err := applyutil.InstanceStatus(ctx, r.Status(), FieldManager, inst, obj)
	if err != nil {
		return ignoreGone(fmt.Errorf("writing instance status: %w", err))
	}
	guestactivation.Publish(ctx, r.Status(), inst, rv, observed)
	return nil
}

// setPlugins applies the NetworkPluginsReady condition under PluginsFieldManager:
// False/PluginUnavailable while problems name an interface that the host holds through a
// network plugin it no longer serves, and none otherwise. It never flips Ready: a running
// machine keeps its interfaces (spec §4.1). The message does not depend on the order of
// problems, so a pass that finds the same ones applies nothing, and does not enqueue the
// instance again at once.
func (r *instanceReconciler) setPlugins(ctx context.Context, inst *runtimev1alpha1.MachineInstance, problems []string) error {
	if len(problems) == 0 {
		return r.setWhileFalse(ctx, inst, PluginsFieldManager, runtimev1alpha1.ConditionNetworkPluginsReady, "", "")
	}
	return r.setWhileFalse(ctx, inst, PluginsFieldManager, runtimev1alpha1.ConditionNetworkPluginsReady, runtimev1alpha1.ReasonPluginUnavailable, pluginsMessage(problems))
}

// setWhileFalse applies the condition t of inst, which is there only while it is False (see
// whileFalse), under manager, and records on inst what it wrote. An instance gone meanwhile
// is done.
func (r *instanceReconciler) setWhileFalse(ctx context.Context, inst *runtimev1alpha1.MachineInstance, manager, t, reason, message string) error {
	now := metav1.Now()
	obj := whileFalse(inst, t, reason, message, now)
	if obj == nil {
		return nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("writing the condition %s: %w", t, err))
	}
	if reason == "" {
		meta.RemoveStatusCondition(&inst.Status.Conditions, t)
		return nil
	}
	meta.SetStatusCondition(&inst.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionFalse, Reason: reason, Message: message,
		ObservedGeneration: inst.Generation, LastTransitionTime: now})
	return nil
}

// ignoreGone drops the errors of an apply whose object was deleted after it
// was read: the UID precondition makes the apiserver answer 409 Conflict (or
// 404) instead of creating an orphan.
func ignoreGone(err error) error {
	if isGone(err) {
		return nil
	}
	return err
}

// isGone reports whether an apply guarded by a UID failed because its object
// was deleted, or replaced by one of another UID.
func isGone(err error) bool {
	return apierrors.IsNotFound(err) || apierrors.IsConflict(err)
}

// eriCall makes one ERI call of the instance reconciler, bounded by its
// callTimeout, so a wedged endpoint cannot hold a reconcile (and with one
// worker, every instance of the host) forever. A call that timed out is
// DeadlineExceeded, which is Transient. It is about one VM, so it says nothing of
// the endpoint; an answer shows that the MachineRuntime works (see
// endpoints.stalled).
func eriCall[Req, Resp any](ctx context.Context, r *instanceReconciler, endpoint string, call func(context.Context, Req, ...grpc.CallOption) (Resp, error), req Req) (Resp, error) {
	ctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := call(ctx, req)
	if endpoint == endpointMachineRuntime && ctx.Err() == nil {
		r.eps.answered()
	}
	return resp, err
}

// ignoreERINotFound treats an ERI NotFound as done, as releases do.
func ignoreERINotFound(err error) error {
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// options cap the wait after a failed call, to the cell or on the host, at the resync interval,
// after which each VM is looked at anyway.
func (r *instanceReconciler) options() controller.Options {
	return controller.Options{RateLimiter: backoff.AtMost(r.resync)}
}

// SetupWithManager registers the reconciler. Grant copies, cached pool-wide,
// map to their instance by spec.instanceName.
func (r *instanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	toInstance := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		var name string
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			name = g.Spec.InstanceName
		case *runtimev1alpha1.VolumeAttachment:
			name = g.Spec.InstanceName
		}
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
	})
	opts := r.options()
	opts.Logger = mgr.GetControllerOptions().Logger
	return ctrl.NewControllerManagedBy(mgr).
		Named("computelet").
		WithOptions(startqueue.Executions(opts, mgr.GetCache())).
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, toInstance).
		WatchesRawSource(source.Channel(r.eps.changed, handler.EnqueueRequestsFromMapFunc(r.all))).
		Complete(r)
}

// all are the instances of the host: its generation is another one, or has ended.
func (r *instanceReconciler) all(ctx context.Context, _ client.Object) []reconcile.Request {
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, list); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "listing the host's instances: they are looked at after the resync interval")
	}
	requests := make([]reconcile.Request, len(list.Items))
	for i := range list.Items {
		requests[i].NamespacedName = client.ObjectKeyFromObject(&list.Items[i])
	}
	return requests
}

// executionLost handles a target that is never promoted: its host reports its
// execution state lost (errExecutionStateLost), or its guest's memory may not
// match the volumes (errMemoryDropped). It reports Terminated, and asks central
// to replace its epoch at once (see ExecutionLostRequest).
func (r *instanceReconciler) executionLost(ctx context.Context, inst *runtimev1alpha1.MachineInstance, lost error) (ctrl.Result, error) {
	reason, message := runtimev1alpha1.ReasonTerminated, fmt.Sprintf("%s: the machine's execution state is lost on host %s before its promotion: %s", ExecutionStateLostMessage, r.host, lost)
	if errors.Is(lost, errMemoryDropped) {
		reason, message = runtimev1alpha1.ReasonMemoryDropped, fmt.Sprintf("on host %s: %s", r.host, lost)
	}
	if obj := ExecutionLostRequest(inst, reason, message, metav1.Now()); obj != nil {
		if err := r.Status().Apply(ctx, obj, client.FieldOwner(RecoveryFieldManager), client.ForceOwnership); err != nil {
			return ctrl.Result{}, ignoreGone(fmt.Errorf("asking for the recovery of a lost execution state: %w", err))
		}
	}
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, runtimev1alpha1.InstanceStateTerminated,
		ReadyFor(inst.Spec.Power, runtimev1alpha1.InstanceStateTerminated))
}
