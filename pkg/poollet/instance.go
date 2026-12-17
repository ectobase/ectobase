// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/redact"
)

// endpointsRetry is how soon an instance is reconciled again while the
// host's endpoints are not ready.
const endpointsRetry = time.Second

// instanceReconciler drives the host's ERI services for the instances bound to it.
type instanceReconciler struct {
	client.Client
	// reader reads from the apiserver, past the cache.
	reader client.Reader
	host   string
	resync time.Duration
	// migrationPoll replaces resync while a source's migration runs (see
	// Migrating).
	migrationPoll time.Duration
	// callTimeout bounds every ERI call (see eriCall).
	callTimeout time.Duration
	eps         *endpoints
	machines    machinev1alpha1.MachineRuntimeClient
	// volumePlugin is nil when the host has no VolumePlugin endpoint: volumes
	// are then consumed natively, and nothing is staged.
	volumePlugin volumepluginv1alpha1.VolumePluginClient
	// terminatedGrace is how long a machine must stay TERMINATED before its
	// instance asks for recovery (see watchTerminated), timed in terminated
	// by now (nil: time.Now).
	terminatedGrace time.Duration
	terminated      terminations
	now             func() time.Time
}

// Reconcile drives one instance (see reconcile). A returned error, which
// controller-runtime logs, is redacted of the credentials of the instance's
// volume connections (see secrets), as every message the reconciler writes
// is (see setStatus and setMigration): a host must not echo them (ERI
// §7.6), so this is a defence in depth.
func (r *instanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	if err == nil {
		return res, nil
	}
	secrets, listErr := r.secrets(ctx, req.Namespace, req.Name)
	if listErr != nil {
		return res, redact.Withhold(err, fmt.Sprintf("an error whose message is withheld, as it may echo a volume credential: %v", listErr))
	}
	return res, secrets.Error(err)
}

// secrets returns the credentials of the volume connections of the grant
// copies of the instance name in namespace, read from the cache, in every
// form a host may echo them (see ConnectionSecrets). A copy whose context
// does not decode has none.
func (r *instanceReconciler) secrets(ctx context.Context, namespace, name string) (redact.Secrets, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("listing the volume grant copies to redact: %w", err)
	}
	var s redact.Secrets
	for i := range list.Items {
		va := &list.Items[i]
		if va.Spec.InstanceName != name || len(va.Status.Context) == 0 {
			continue
		}
		if conn, err := VolumeConnection(va); err == nil {
			ConnectionSecrets(&s, conn)
		}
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
		if !controllerutil.ContainsFinalizer(inst, runtimev1alpha1.FinalizerPoollet) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.release(ctx, inst)
	}
	if Rejected(inst) {
		// Its host cannot fit it: nothing is acquired again, and what was is
		// released, until its host scheduler binds it elsewhere.
		if !controllerutil.ContainsFinalizer(inst, runtimev1alpha1.FinalizerPoollet) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.release(ctx, inst)
	}
	switch inst.Spec.Role {
	case runtimev1alpha1.RoleActive:
	case runtimev1alpha1.RoleMigrationTarget:
		return r.reconcileTarget(ctx, inst)
	default:
		return ctrl.Result{}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonUnsupported,
			Message: fmt.Sprintf("the poollet does not act on %s instances", inst.Spec.Role),
		})
	}
	if NeedsPromote(inst) && !Held(inst) {
		// The promotion goes first: a hot-unplug the target cannot make, or
		// a removed boot volume, would otherwise keep the Machine a target,
		// which only its promotion lets run. A STALE_EPOCH or FENCED Promote
		// is Superseded: recovery handles the Machine (migration spec §7).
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
		err = r.promote(ctx, inst, nets, vols)
		if errors.Is(err, errGone) {
			return ctrl.Result{}, nil
		}
		if err != nil {
			return r.fail(ctx, inst, err)
		}
	}
	if err := r.releaseRemoved(ctx, inst); err != nil {
		return ctrl.Result{}, err
	}
	held, err := r.releaseRemovedVolumes(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	if held != nil {
		// A removed volume the machine may still have plugged keeps its grant
		// copy, and with it the Volume. Look again after the resync interval.
		if Held(inst) {
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, inst.Status.State, *held)
	}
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

	machine, err := r.realize(ctx, inst, nets, vols)
	if errors.Is(err, errGone) {
		return ctrl.Result{}, nil
	}
	if err != nil {
		return r.fail(ctx, inst, err)
	}
	report, migrateErr := r.migrateSource(ctx, inst, machine)
	if res, ok := lagging(migrateErr, r.resync); ok {
		return res, nil
	}
	if migrateErr != nil && report == nil {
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
	if err := r.setMigration(ctx, inst, report, Promoted(inst)); err != nil {
		return ctrl.Result{}, err
	}
	state := State(machine.GetState())
	// The ERI has no watch: observe the machine, and its migration, again
	// after the resync interval, or when a terminated machine's grace ends,
	// or after the migration poll interval while its migration runs.
	again, err := r.watchTerminated(ctx, inst, machine)
	if err != nil {
		return ctrl.Result{}, err
	}
	if Migrating(inst) {
		again = min(again, r.migrationPoll)
	}
	return ctrl.Result{RequeueAfter: again}, r.setStatus(ctx, inst, state, ReadyFor(inst.Spec.Power, state))
}

// watchTerminated asks central to recover inst once its machine has stayed
// Terminated (see Terminated) for longer than the grace period, as the
// local clock times it (terminated-recovery spec §1), and returns when to
// observe the machine again: when the grace period ends, if sooner than the
// resync interval. A machine that leaves the state before starts over. The
// request is applied under RecoveryFieldManager (see RecoveryRequest).
func (r *instanceReconciler) watchTerminated(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine) (time.Duration, error) {
	now := time.Now()
	if r.now != nil {
		now = r.now()
	}
	since := r.terminated.observe(inst.UID, Terminated(inst, machine), now)
	if since.IsZero() {
		return r.resync, nil
	}
	if wait := since.Add(r.terminatedGrace).Sub(now); wait >= 0 {
		// Look again just past the grace period's end.
		return min(r.resync, wait+10*time.Millisecond), nil
	}
	obj := RecoveryRequest(inst, r.host, r.terminatedGrace, metav1.NewTime(now))
	if obj == nil {
		return r.resync, nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(RecoveryFieldManager), client.ForceOwnership); err != nil {
		return 0, ignoreGone(fmt.Errorf("asking for the recovery of a terminated machine: %w", err))
	}
	return r.resync, nil
}

// realize runs the create sequence (spec §6). It builds everything it can
// without calling the host first, so an invalid instance acquires nothing.
// It then attaches every interface through its plugin's socket (see
// pluginFor), stages every volume grant on the host's VolumePlugin when it
// has one, creates the machine, and corrects its power.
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
func (r *instanceReconciler) realize(ctx context.Context, inst *runtimev1alpha1.MachineInstance, nets map[string]*runtimev1alpha1.NetworkAttachment, vols map[string]*runtimev1alpha1.VolumeAttachment) (*machinev1alpha1.Machine, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return nil, err
	}
	volumes, err := Volumes(inst, vols)
	if err != nil {
		return nil, err
	}

	// The machine's interfaces come from the attaches, so they are filled in
	// below; building the request now checks the class.
	create, err := CreateMachineRequest(inst, nil, volumes)
	if err != nil {
		return nil, err
	}
	attaches := make([]*networkpluginv1alpha1.AttachRequest, 0, len(inst.Spec.Interfaces))
	via := make([]pluginConn, 0, len(inst.Spec.Interfaces))
	for _, iface := range inst.Spec.Interfaces {
		na := nets[iface.AttachmentName]
		p, kinds, err := r.pluginFor(iface.Name, na)
		if err != nil {
			return nil, err
		}
		req, err := AttachRequest(inst, iface.Name, na, kinds)
		if err != nil {
			return nil, err
		}
		attaches = append(attaches, req)
		via = append(via, p)
	}
	stages, err := r.stageRequests(inst, vols)
	if err != nil {
		return nil, err
	}
	// The finalizer keeps each grant copy, which carries the attachment id,
	// until Detach has run, and each volume grant copy, and with it the
	// Volume, until the machine no longer uses the disk and it is unstaged.
	// Every copy gets it before the first ERI call, so a copy that is gone
	// stops the sequence with nothing acquired.
	for _, iface := range inst.Spec.Interfaces {
		if err := r.setFinalizer(ctx, nets[iface.AttachmentName], true); err != nil {
			return nil, err
		}
	}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		if err := r.setFinalizer(ctx, vols[vol.AttachmentName], true); err != nil {
			return nil, err
		}
	}

	attachedBy := make(map[string]*networkpluginv1alpha1.AttachResponse, len(inst.Spec.Interfaces))
	for i, iface := range inst.Spec.Interfaces {
		attached, err := eriCall(ctx, r, via[i].eriEndpoint(), via[i].client.Attach, attaches[i])
		if err != nil {
			return nil, fmt.Errorf("attaching interface %s: %w", iface.Name, err)
		}
		attachedBy[iface.AttachmentName] = attached
		create.Spec.Interfaces = append(create.Spec.Interfaces, Interface(iface.Name, attached))
	}
	if len(stages) > 0 {
		staged, err := r.stage(ctx, inst, ref, stages)
		if err != nil {
			return nil, err
		}
		create.Spec.Volumes = StagedVolumes(create.Spec.Volumes, staged)
	}

	created, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.CreateMachine, create)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCreateMachine, err)
	}
	machine := created.GetMachine()
	// A migration target's power follows its promotion, and a source's is
	// held by its migration (see MigrationHolds). A TERMINATED machine is
	// never powered on again: its VM died, a host refuses to start it, and
	// its recovery is central's (see watchTerminated).
	if want := Power(inst.Spec.Power); inst.Spec.Role != runtimev1alpha1.RoleMigrationTarget && !MigrationHolds(inst, machine) &&
		machine.GetState() != machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED && machine.GetPower() != want {
		updated, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.UpdatePower, &machinev1alpha1.UpdatePowerRequest{Ref: ref, Power: want})
		if err != nil {
			return nil, fmt.Errorf("updating power: %w", err)
		}
		machine = updated.GetMachine()
	}
	r.bind(ctx, inst, nets, attachedBy)
	return machine, nil
}

// errPluginUnavailable marks an interface whose grant's plugin this host
// does not serve, or serves with no device kind the grant accepts: the
// instance reports Ready=False/PluginUnavailable, naming the plugin and the
// host, and is retried after the resync interval. Nothing goes through
// another plugin's socket.
var errPluginUnavailable = errors.New("network plugin unavailable")

// pluginFor returns the socket of the plugin na pins and the device kinds
// its Attach accepts (see AcceptedKinds).
func (r *instanceReconciler) pluginFor(iface string, na *runtimev1alpha1.NetworkAttachment) (pluginConn, []corev1alpha1.DeviceKind, error) {
	p, ok := r.eps.Plugin(na.Spec.Plugin)
	if !ok {
		return pluginConn{}, nil, fmt.Errorf("%w: interface %s needs network plugin %q, which host %s does not have", errPluginUnavailable, iface, na.Spec.Plugin, r.host)
	}
	kinds := AcceptedKinds(p.kinds, na.Spec.DeviceKinds)
	if len(kinds) == 0 {
		return pluginConn{}, nil, fmt.Errorf("%w: interface %s: host %s realizes device kinds %v through network plugin %q, and its grant accepts %v",
			errPluginUnavailable, iface, r.host, p.kinds, na.Spec.Plugin, na.Spec.DeviceKinds)
	}
	return p, kinds, nil
}

// bind reports on each network grant copy of inst where its interface was
// plumbed (see BindingStatus), once the machine is created: a host that
// cannot create it, and rejects it to another host at the same epoch, never
// becomes the node its interface is committed with. An Attach that reported
// no node or no mac gives no binding.
//
// A binding the copy shows at the epoch is never overwritten with another
// node or mac (see Rebound): the backend keeps the one it committed. An
// Active instance then asks central to recover it (RebindRequest), which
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
		if resp.GetNode() == "" || resp.GetMac() == "" {
			log.Info("reporting no binding: the NetworkPlugin reported no node or no mac", "interface", iface.Name)
			continue
		}
		if msg := Rebound(na, resp, inst.Spec.Epoch); msg != "" {
			rebound = append(rebound, msg)
			continue
		}
		obj := BindingStatus(na, resp, inst.Spec.Epoch)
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
	if inst.Spec.Role != runtimev1alpha1.RoleActive {
		// A migration target's grants go with its attempt; its source runs on.
		log.Info("a migration target's host reported another binding; leaving it to its attempt", "rebound", msg)
		return
	}
	obj := RebindRequest(inst, msg, metav1.Now())
	if obj == nil {
		return
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(RecoveryFieldManager), client.ForceOwnership); ignoreGone(err) != nil {
		log.Error(err, "asking for the recovery of an instance whose interface was rebound")
	}
}

// volumeStage is the Stage of one instance volume.
type volumeStage struct {
	name string
	req  *volumepluginv1alpha1.StageRequest
}

// stageRequests builds the Stage of every grant volume of inst, or none
// when the host has no VolumePlugin: its volumes are then consumed natively.
// An emptyDisk is host-local scratch, and never staged.
func (r *instanceReconciler) stageRequests(inst *runtimev1alpha1.MachineInstance, vols map[string]*runtimev1alpha1.VolumeAttachment) ([]volumeStage, error) {
	if r.volumePlugin == nil {
		return nil, nil
	}
	var stages []volumeStage
	for _, v := range inst.Spec.Volumes {
		if v.AttachmentName == "" {
			continue
		}
		req, err := StageRequest(inst, vols[v.AttachmentName])
		if err != nil {
			return nil, err
		}
		stages = append(stages, volumeStage{name: v.Name, req: req})
	}
	return stages, nil
}

// stage stages every volume of stages, in order, and returns the staged
// devices by volume name. A source whose machine migrated away stages
// nothing (see MigratedAway), and gets none.
func (r *instanceReconciler) stage(ctx context.Context, inst *runtimev1alpha1.MachineInstance, ref *machinev1alpha1.MachineRef, stages []volumeStage) (map[string]*corev1alpha1.VolumeDevice, error) {
	away, err := r.migratedAway(ctx, inst, ref)
	if err != nil || away {
		return nil, err
	}
	staged := make(map[string]*corev1alpha1.VolumeDevice, len(stages))
	for _, s := range stages {
		resp, err := eriCall(ctx, r, endpointVolumePlugin, r.volumePlugin.Stage, s.req)
		if err != nil {
			return nil, fmt.Errorf("staging volume %s: %w", s.name, err)
		}
		if resp.GetDevice().GetKind() == nil {
			return nil, fmt.Errorf("%w: staging volume %s returned no device", ErrInvalid, s.name)
		}
		staged[s.name] = resp.GetDevice()
	}
	return staged, nil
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

// waitForGrants reports Ready=False/WaitingForGrants. Grant copy changes
// re-enqueue the instance.
func (r *instanceReconciler) waitForGrants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	return r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
		Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonWaitingForGrants,
		Message: "waiting for every grant copy to be Ready at the instance's epoch",
	})
}

// errCreateMachine marks an error of CreateMachine, which realize returns
// wrapped: a host that cannot fit a new machine rejects it (see fail).
var errCreateMachine = errors.New("creating machine")

// fail reacts to an error of realize as its Outcome says (spec §7). A
// CreateMachine answered INSUFFICIENT_CAPACITY (NoFit) for a machine the
// host does not have rejects inst (see reject); any other NoFit is reported
// in place and retried after the resync interval, like a Conflict: a machine
// the host has is never released for want of room.
func (r *instanceReconciler) fail(ctx context.Context, inst *runtimev1alpha1.MachineInstance, err error) (ctrl.Result, error) {
	if errors.Is(err, errPluginUnavailable) {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, inst, inst.Status.State, metav1.Condition{
			Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPluginUnavailable, Message: err.Error(),
		})
	}
	outcome := Classify(err)
	if outcome == Transient {
		return ctrl.Result{}, err // backoff; conditions stay as they are
	}
	if outcome == NoFit && errors.Is(err, errCreateMachine) {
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
// machine (terminated-recovery spec §3; err is CreateMachine's answer):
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
//     poollet's finalizer: an interface removed from the instance after it
//     was attached, whose copy it no longer names (see removed)
//  4. Unstage every volume grant copy of the instance that the poollet
//     holds, on the host's VolumePlugin when it has one (see unstage), and
//     drop its finalizer: with the machine gone, no disk is plugged any more
//  5. drop the instance's own finalizer
//
// Cleanup verbs never fail on staleness, so release runs for a superseded
// instance too, and NotFound counts as done. A release whose ids are missing
// (ErrInvalid) has nothing to release under them, and is logged and skipped.
// Until every other release succeeds the finalizers stay.
func (r *instanceReconciler) release(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	log := ctrl.LoggerFrom(ctx)
	del, err := DeleteMachineRequest(inst)
	switch {
	case errors.Is(err, ErrInvalid):
		// Without its ids, realize never called the host: nothing was
		// acquired under them, so there is nothing to delete.
		log.Info("releasing no machine: the instance has no machine ref", "reason", err.Error())
	case err != nil:
		return err
	default:
		if _, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.DeleteMachine, del); ignoreERINotFound(err) != nil {
			return fmt.Errorf("deleting machine: %w", err)
		}
	}
	// Every grant copy is read past the cache, which can lag behind the
	// finalizer this poollet applied before it attached.
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := r.reader.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if err := r.detach(ctx, inst, iface.Name, na); err != nil {
			return err
		}
	}
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.reader.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return fmt.Errorf("listing grant copies: %w", err)
	}
	for i := range list.Items {
		if na := &list.Items[i]; removed(inst, na) {
			if err := r.detach(ctx, inst, na.Spec.Interface, na); err != nil {
				return err
			}
		}
	}
	// The machine is gone, so no volume grant copy is in use any more: every
	// one the poollet holds for the instance is let go, read past the cache
	// as the network grant copies are.
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.reader.List(ctx, vols, client.InNamespace(inst.Namespace)); err != nil {
		return fmt.Errorf("listing volume grant copies: %w", err)
	}
	for i := range vols.Items {
		if va := &vols.Items[i]; heldVolume(inst, va) {
			if err := r.unstage(ctx, va); err != nil {
				return err
			}
			if err := r.setFinalizer(ctx, va, false); err != nil {
				return err
			}
		}
	}
	r.terminated.forget(inst.UID)
	return r.setFinalizer(ctx, inst, false)
}

// releaseRemovedVolumes hot-unplugs, while the instance lives, every volume
// whose grant copy the poollet holds but that the instance no longer uses:
// the copy is being deleted, or the instance no longer names it (see
// removedVolume). The machine's DetachVolume runs first, then the
// VolumePlugin's Unstage (see unstage), and only once both succeeded (NotFound
// counts as done) is the copy's finalizer dropped: until then the copy, and
// through the broker the central grant and the Volume, stay held, so no
// other machine can take the Volume while this one may still have the disk
// plugged.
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
// of those reasons (BootVolumeInUse, VolumeDetachFailed), or nil once every
// removed volume is released.
func (r *instanceReconciler) releaseRemovedVolumes(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*metav1.Condition, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing volume grant copies: %w", err)
	}
	var gone []*runtimev1alpha1.VolumeAttachment
	for i := range list.Items {
		if va := &list.Items[i]; removedVolume(inst, va) {
			gone = append(gone, va)
		}
	}
	if len(gone) == 0 {
		return nil, nil
	}

	ref, err := MachineRef(inst)
	if errors.Is(err, ErrInvalid) {
		// Without its ids, realize never called the host: no machine has
		// the disk plugged.
		for _, va := range gone {
			if err := r.setFinalizer(ctx, va, false); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	detachFailed := func(err error) *metav1.Condition {
		return &metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonVolumeDetachFailed, Message: err.Error()}
	}
	got, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.GetMachine, &machinev1alpha1.GetMachineRequest{Id: ref.GetId()})
	if ignoreERINotFound(err) != nil {
		return detachFailed(fmt.Errorf("reading the machine to unplug a removed volume: %w", err)), nil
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

	var held *metav1.Condition
	for _, va := range gone {
		name := va.Spec.Volume
		disk, isPlugged := plugged[name]
		if bootVolume(inst, va) || (isPlugged && disk.GetBootOrder() == BootOrder) {
			held = &metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonBootVolumeInUse,
				Message: fmt.Sprintf("volume %s is the machine's boot volume, which is never hot-unplugged; its grant copy %s stays held until the machine is deleted", name, va.Name)}
			continue
		}
		if isPlugged {
			_, err := eriCall(ctx, r, endpointMachineRuntime, r.machines.DetachVolume, &machinev1alpha1.DetachVolumeRequest{Ref: ref, Name: name})
			if ignoreERINotFound(err) != nil {
				if held == nil || held.Reason != runtimev1alpha1.ReasonBootVolumeInUse {
					held = detachFailed(fmt.Errorf("unplugging volume %s: %w", name, err))
				}
				continue
			}
		}
		if err := r.unstage(ctx, va); err != nil {
			if held == nil || held.Reason != runtimev1alpha1.ReasonBootVolumeInUse {
				held = detachFailed(err)
			}
			continue
		}
		if err := r.setFinalizer(ctx, va, false); err != nil {
			return nil, err
		}
	}
	return held, nil
}

// heldVolume reports whether va is a volume grant copy of inst that the
// poollet holds.
func heldVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return va.Spec.InstanceName == inst.Name && controllerutil.ContainsFinalizer(va, runtimev1alpha1.FinalizerPoollet)
}

// removedVolume reports whether va is a volume grant copy of inst that the
// poollet holds but inst no longer uses: it is being deleted, or inst no
// longer names it. The broker deletes such a copy once its central grant is
// being deleted, and only the poollet can release it.
func removedVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	if !heldVolume(inst, va) {
		return false
	}
	return !va.DeletionTimestamp.IsZero() || !slices.ContainsFunc(inst.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool {
		return v.AttachmentName == va.Name
	})
}

// bootVolume reports whether va grants inst's boot volume, its first.
func bootVolume(inst *runtimev1alpha1.MachineInstance, va *runtimev1alpha1.VolumeAttachment) bool {
	return len(inst.Spec.Volumes) > 0 && inst.Spec.Volumes[0].AttachmentName == va.Name
}

// releaseRemoved detaches, while the instance lives, every interface removed
// from it whose grant copy is being deleted (see removed). Without it the
// poollet's finalizer would hold the copy, and the host its attachment,
// forever.
//
// Decision: this is the node-side Detach and the finalizer release only. The
// running machine keeps its interface: hot-unplugging it through
// MachineRuntime.DetachInterface is out of scope for now, so the guest keeps
// a NIC whose device is gone. A copy being deleted that the instance still
// names is not a removed interface: the instance waits for its grants (see
// readyAt), and the finalizer stays until the instance releases.
//
// The cache suffices here: a copy whose finalizer it has not seen yet
// enqueues the instance again once it does, and release reads past it.
func (r *instanceReconciler) releaseRemoved(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return fmt.Errorf("listing grant copies: %w", err)
	}
	for i := range list.Items {
		if na := &list.Items[i]; !na.DeletionTimestamp.IsZero() && removed(inst, na) {
			if err := r.detach(ctx, inst, na.Spec.Interface, na); err != nil {
				return err
			}
		}
	}
	return nil
}

// removed reports whether na is a grant copy of inst that the poollet holds
// but inst no longer names: an interface removed after it was attached. The
// broker deletes such a copy, and only the poollet can release it.
func removed(inst *runtimev1alpha1.MachineInstance, na *runtimev1alpha1.NetworkAttachment) bool {
	if na.Spec.InstanceName != inst.Name || !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerPoollet) {
		return false
	}
	return !slices.ContainsFunc(inst.Spec.Interfaces, func(iface runtimev1alpha1.InstanceInterface) bool {
		return iface.AttachmentName == na.Name
	})
}

// detach releases inst's interface iface, attached through the grant copy
// na, then drops the copy's finalizer.
//
// Detach runs whenever the copy carries an attachment id, and is this
// instance's or carries the finalizer: an extra Detach is safe (NotFound
// counts as done), a missed one leaks the attachment.
func (r *instanceReconciler) detach(ctx context.Context, inst *runtimev1alpha1.MachineInstance, iface string, na *runtimev1alpha1.NetworkAttachment) error {
	held := controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerPoollet)
	if na.Spec.InstanceName != inst.Name && !held {
		return nil // another instance's grant, never attached by this one
	}
	detach, err := DetachRequest(inst, iface, na)
	switch {
	case errors.Is(err, ErrInvalid):
		// The attachment id is gone, so nothing can be detached under it;
		// holding the finalizer would hold it forever.
		ctrl.LoggerFrom(ctx).Info("releasing no attachment: the grant copy has no attachment id", "interface", iface, "reason", err.Error())
	case err != nil:
		return err
	default:
		p, ok := r.eps.Plugin(na.Spec.Plugin)
		switch {
		case !ok && held:
			return fmt.Errorf("interface %s was attached through network plugin %q, which host %s does not have now; it is only ever detached through it", iface, na.Spec.Plugin, r.host)
		case !ok:
			// Not held, and its plugin is not here: nothing was attached under it.
		default:
			if _, err := eriCall(ctx, r, p.eriEndpoint(), p.client.Detach, detach); ignoreERINotFound(err) != nil {
				return fmt.Errorf("detaching interface %s: %w", iface, err)
			}
		}
	}
	return r.setFinalizer(ctx, na, false)
}

// unstage releases the staging of the volume grant copy va on the host's
// VolumePlugin, once the machine no longer uses its disk. NotFound counts as
// done. Without a VolumePlugin nothing was staged; nor was anything under a
// copy whose ids are missing (StageRequest refused it), which is logged and
// skipped, as holding its finalizer would hold it forever.
func (r *instanceReconciler) unstage(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) error {
	if r.volumePlugin == nil {
		return nil
	}
	req, err := UnstageRequest(va)
	switch {
	case errors.Is(err, ErrInvalid):
		ctrl.LoggerFrom(ctx).Info("unstaging nothing: the volume grant copy has no ids", "volume", va.Spec.Volume, "reason", err.Error())
		return nil
	case err != nil:
		return err
	}
	if _, err := eriCall(ctx, r, endpointVolumePlugin, r.volumePlugin.Unstage, req); ignoreERINotFound(err) != nil {
		return fmt.Errorf("unstaging volume %s: %w", va.Spec.Volume, err)
	}
	return nil
}

// grants loads the grant copies inst names, by name. ready is false while
// any is missing, being deleted or not Ready, or is a network copy of another
// epoch or a volume copy of another instance.
func (r *instanceReconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (map[string]*runtimev1alpha1.NetworkAttachment, map[string]*runtimev1alpha1.VolumeAttachment, bool, error) {
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		found, err := r.lookup(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na)
		if err != nil {
			return nil, nil, false, err
		}
		if !found || !readyAt(na, na.Status.Phase, na.Spec.Epoch, inst.Spec.Epoch) {
			return nil, nil, false, nil
		}
		nets[na.Name] = na
	}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		found, err := r.lookup(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va)
		if err != nil {
			return nil, nil, false, err
		}
		if !found || !volumeReadyFor(va, inst) {
			return nil, nil, false, nil
		}
		vols[va.Name] = va
	}
	return nets, vols, true, nil
}

// readyAt reports whether a grant copy is usable for an instance at epoch. A
// copy being deleted is not: nothing is (re-)attached through it. Its
// finalizer stays until the instance releases, since detaching a live
// machine's interface would be a hot-unplug.
func readyAt(grant metav1.Object, phase runtimev1alpha1.GrantPhase, grantEpoch, epoch int64) bool {
	return grant.GetDeletionTimestamp().IsZero() && phase == runtimev1alpha1.GrantPhaseReady && grantEpoch == epoch
}

// volumeReadyFor is readyAt for a volume grant copy. Its epoch is the
// volume's, taken from the Volume's counter in central, not the instance's,
// so the copy is matched to inst by its instanceName instead, which names
// inst at its epoch. A Machine re-created under its name reuses that name,
// so the copy must also be owned by inst (see grantOf).
func volumeReadyFor(va *runtimev1alpha1.VolumeAttachment, inst *runtimev1alpha1.MachineInstance) bool {
	return va.DeletionTimestamp.IsZero() && va.Status.Phase == runtimev1alpha1.GrantPhaseReady &&
		va.Spec.InstanceName == inst.Name && grantOf(va, inst)
}

// grantOf reports whether the grant copy belongs to inst: an owner reference
// carries inst's UID. The broker owns every grant copy it delivers by its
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

// setFinalizer adds (want) or drops the poollet's finalizer on an instance, a
// network grant copy or a volume grant copy. It is added by a server-side
// apply guarded by the object's UID: the finalizer is the only field the
// poollet applies on these objects. It is dropped by
// applyutil.DropFinalizer, which removes that entry alone: an apply of no
// finalizer would also remove the foregroundDeletion or orphan finalizer of
// the object's deletion.
//
// Adding it to an object that is gone returns an error wrapping errGone, so
// the caller acquires nothing. Dropping it from one that is gone is done.
func (r *instanceReconciler) setFinalizer(ctx context.Context, obj client.Object, want bool) error {
	if controllerutil.ContainsFinalizer(obj, runtimev1alpha1.FinalizerPoollet) == want {
		return nil
	}
	if !want {
		if err := applyutil.DropFinalizer(ctx, r.Client, r.reader, obj, runtimev1alpha1.FinalizerPoollet); err != nil {
			return fmt.Errorf("dropping the finalizer of %s: %w", obj.GetName(), err)
		}
		return nil
	}
	finalizer := runtimev1alpha1.FinalizerPoollet
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		apply = runtimeac.MachineInstance(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	case *runtimev1alpha1.NetworkAttachment:
		apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	case *runtimev1alpha1.VolumeAttachment:
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(finalizer)
	default:
		return fmt.Errorf("the poollet puts no finalizer on %T", obj)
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

// setStatus applies the status the poollet owns (see InstanceStatus), with
// Ready's message redacted of the credentials of inst's volume connections
// (see secrets): it often carries a host's error.
func (r *instanceReconciler) setStatus(ctx context.Context, inst *runtimev1alpha1.MachineInstance, state runtimev1alpha1.InstanceState, ready metav1.Condition) error {
	secrets, err := r.secrets(ctx, inst.Namespace, inst.Name)
	if err != nil {
		return err
	}
	ready.Message = secrets.String(ready.Message)
	obj := InstanceStatus(inst, r.host, state, ready, metav1.Now())
	if obj == nil {
		return nil
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("writing instance status: %w", err))
	}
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
// DeadlineExceeded, which is Transient. Each call's end is recorded on the
// endpoints, whose heartbeat reports the host not Ready once calls keep
// timing out (see endpoints.stalled).
func eriCall[Req, Resp any](ctx context.Context, r *instanceReconciler, endpoint string, call func(context.Context, Req, ...grpc.CallOption) (Resp, error), req Req) (Resp, error) {
	ctx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := call(ctx, req)
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		r.eps.called(endpoint, true)
	case ctx.Err() == nil:
		r.eps.called(endpoint, false)
	}
	// A call cancelled with the reconcile's own context says nothing about
	// the endpoint.
	return resp, err
}

// ignoreERINotFound treats an ERI NotFound as done, as releases do.
func ignoreERINotFound(err error) error {
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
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
	return ctrl.NewControllerManagedBy(mgr).
		Named("poollet").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, toInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, toInstance).
		Complete(r)
}
