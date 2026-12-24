// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// The generation of the host (M5 contracts, 13.17). The host works under a name
// that is used once, and what it gets from the providers is given under that
// name, so that a provider can end all of it at once, for good, without touching
// what the host does later. The computelet writes the name on its Host before
// the first renewal of the Lease and before any work, and takes another one after
// every restart of the host. A restart of the computelet changes nothing.

// generationManager is the field manager of a host's generation. It is not
// FieldManager, whose applies leave the generation out and would remove it.
const generationManager = FieldManager + "-generation"

// BootID is the kernel's ID of the present boot.
func BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", fmt.Errorf("reading the boot ID: %w", err)
	}
	id := strings.TrimSpace(string(b))
	if id == "" {
		return "", errors.New("the kernel gives no boot ID")
	}
	return id, nil
}

// ensureGeneration gives the host a generation of the present boot that has not
// ended, unless its Host, as the last apply answered it, shows one, and says which
// loss the host has returned from, if one is new (see learnLoss). Both go in one
// write, which lands only on that version of the Host: if somebody wrote in between,
// the next beat decides anew.
//
// After a restart of the host nothing runs any more, and it takes the next name at
// once. If its generation was ended while it runs, its machines and attachments are
// still there. It keeps the name, and stays lost, until all are let go (see holding).
func (h *heartbeat) ensureGeneration(ctx context.Context, host *runtimeac.HostApplyConfiguration) error {
	if host.UID == nil || host.ResourceVersion == nil {
		return errors.New("the apiserver's answer does not say which Host it is of")
	}
	var shown runtimeac.HostStatusApplyConfiguration
	if host.Status != nil {
		shown = *host.Status
	}
	name := string(uuid.NewUUID())
	returnedFrom := cmp.Or(h.loss, ptr.Deref(shown.ReturnedFrom, ""))
	if g := shown.HostGeneration; g != nil && g.Name != nil && ptr.Deref(g.BootID, "") == h.opts.BootID {
		ended := ptr.Deref(shown.EndedHostGeneration, "") == *g.Name
		h.eps.setGeneration(*g.Name, ended)
		if ended {
			// No pass runs now, and none that begins later starts anything under
			// the old name: each knows that it has ended.
			if !h.eps.pass.TryLock() {
				return nil // the next beat looks again
			}
			defer h.eps.pass.Unlock()
			if held := h.holding(ctx); held != "" {
				ctrl.LoggerFrom(ctx).Info("the host's generation has ended, and it takes another one once it let go of everything",
					"host", h.opts.HostName, "generation", *g.Name, "still has", held)
				return nil
			}
		} else {
			if returnedFrom == ptr.Deref(shown.ReturnedFrom, "") {
				return nil
			}
			name = *g.Name
		}
	}
	status := runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(name).WithBootID(h.opts.BootID))
	if returnedFrom != "" {
		status.WithReturnedFrom(returnedFrom)
	}
	next := runtimeac.Host(h.opts.HostName).WithUID(*host.UID).WithResourceVersion(*host.ResourceVersion).WithStatus(status)
	if err := h.client.Status().Apply(ctx, next, client.FieldOwner(generationManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("writing the host's generation: %w", err)
	}
	ctrl.LoggerFrom(ctx).Info("the host works under its generation", "host", h.opts.HostName, "generation", name, "bootID", h.opts.BootID, "returned from", returnedFrom)
	h.eps.setGeneration(name, false)
	return nil
}

// holding says what the host still has of the generation that ended while it runs,
// "" if nothing: machines its runtime lists, and attachments that the journal holds
// open. A machine or attachment that no instance explains counts too. The
// computelet ends neither: an operator does.
//
// A runtime that does not answer, or a journal that is not verified yet, is no
// failure of the beat: the host counts as one that still has something. The beat goes
// on, as it is what verifies the journal after a restart of the computelet, and what
// gives the instance reconciler the endpoints to let go at.
func (h *heartbeat) holding(ctx context.Context) string {
	if err := h.journal.Err(); err != nil {
		return "what is not known: " + err.Error()
	}
	ctx, cancel := context.WithTimeout(ctx, h.opts.CallTimeout)
	defer cancel()
	resp, err := h.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		return "what is not known, as listing its machines failed: " + err.Error()
	}
	machines, attachments := len(resp.GetMachines()), len(h.journal.OpenAttachments())
	if machines+attachments == 0 {
		return ""
	}
	return fmt.Sprintf("%d machines, %d attachments", machines, attachments)
}

// errGenerationUnknown: what the computelet knows of the host's generation is older
// than the binding it looks at.
var errGenerationUnknown = errors.New("which generation the host works under is not known yet")

// over says why the generation that inst is bound under is over, "" if it is not:
// the host works under another one, or it has ended. Nothing is started for such an
// instance, whatever its spec says, and it has to let go of everything (see
// reconcileOver).
//
// This is not what keeps a start out. The hostwatch may mark the generation at any
// moment, and the heartbeat tells it to this process a beat later. The check before
// every acquiring call reads the Host afresh (see entryOf). What it admitted just
// before the mark is let go of here, before the host has another name.
//
// Its recovery follows without any grace, so what this process remembers of another
// name never decides it: the answer to the write of a new generation may be lost, and
// the cell may be restored, while inst is bound under the name the Host shows by then.
// The Host is read here, after inst was, so it is never older than the binding. If the
// two agree against the process's memory, that is errGenerationUnknown, and the next
// beat learns the name. That a name has ended stays true, so memory is enough for it.
func (r *instanceReconciler) over(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (string, error) {
	bound := inst.Spec.HostRef.Generation
	if bound == r.eps.Generation() {
		if r.eps.Ended() {
			return fmt.Sprintf("generation %s of host %s was ended: what runs there under it ends with it", bound, r.host), nil
		}
		return "", nil
	}
	host := &runtimev1alpha1.Host{}
	if err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("reading the host's generation: %w", err)
	}
	if g := host.Status.HostGeneration; g != nil && g.Name != bound {
		return fmt.Sprintf("host %s works under generation %s now: what ran there under %s ended with it", r.host, g.Name, bound), nil
	}
	return "", errGenerationUnknown
}

// reconcileOver ends what the host has of inst, whose generation is over, as over
// says: its machine, then its volumes and interfaces, each at its plugin. The copies
// stay held until inst is released, as ever. It reports the instance TERMINATED, or
// STOPPED if it is to be off, and asks for its recovery. How a migration of the
// machine ended is read and reported first, as it goes with the machine.
//
// Every step is repeated with every pass, which changes nothing once it was done.
func (r *instanceReconciler) reconcileOver(ctx context.Context, inst *runtimev1alpha1.MachineInstance, over string) (ctrl.Result, error) {
	if err := r.setFinalizer(ctx, inst, true); err != nil {
		return ctrl.Result{}, ignoreErrGone(err)
	}
	machine, err := r.overMachine(ctx, inst)
	if err != nil {
		return r.fail(ctx, inst, err)
	}
	target := inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget
	if !target && !NeedsPromote(inst) && !Held(inst) {
		if err := r.endMigration(ctx, inst, machine, over); err != nil {
			if res, ok := lagging(err, r.resync); ok {
				return res, nil
			}
			return ctrl.Result{}, err
		}
	}
	if _, err := r.deleteMachine(ctx, inst); err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case Held(inst): // its Ready says more
	case NeedsPromote(inst):
		if _, err := r.executionLost(ctx, inst, errors.New(over)); err != nil {
			return ctrl.Result{}, err
		}
	case target:
		machine.ExecutionState = machinev1alpha1.ExecutionState_EXECUTION_STATE_LOST
		if err := r.setTargetReady(ctx, inst, TargetReadyFor(inst, machine)); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.setStatus(ctx, inst, runtimev1alpha1.InstanceStateTerminated, ReadyFor(inst.Spec.Power, runtimev1alpha1.InstanceStateTerminated)); err != nil {
			return ctrl.Result{}, err
		}
	default:
		if _, err := r.watchTerminated(ctx, inst, machine, over); err != nil {
			return ctrl.Result{}, err
		}
		state := State(machine.GetState())
		if err := r.setStatus(ctx, inst, state, ReadyFor(inst.Spec.Power, state)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.letGoOver(ctx, inst); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: r.resync}, nil
}

// letGoOver lets go of all that the host has attached and staged for inst, whose
// machine is gone. The copies of what inst names no more are released.
func (r *instanceReconciler) letGoOver(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	gone, err := r.releaseRemoved(ctx, inst)
	if err != nil {
		return err
	}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := r.reader.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("reading the grant copy of interface %s: %w", iface.Name, err)
		}
		if na.Spec.InstanceName != inst.Name {
			continue
		}
		switch err := r.detachHeld(ctx, inst, iface.Name, na); {
		case errors.Is(err, errPluginGone):
			gone = append(gone, problem(err, errPluginGone))
		case err != nil:
			return err
		}
	}
	if err := r.setPlugins(ctx, inst, gone); err != nil {
		return err
	}
	// The machine is gone, so no volume is held for its sake.
	if _, err := r.releaseRemovedVolumes(ctx, inst); err != nil {
		return err
	}
	if err := r.letGoVolumes(ctx, inst); err != nil {
		return err
	}
	if len(gone) > 0 {
		return fmt.Errorf("%w: %s", errPluginGone, pluginsMessage(gone))
	}
	return nil
}

// endMigration reports how the live migration of inst's machine, whose generation
// is over, as over says, ended. One that still runs is cancelled first, and one that
// was not begun is refused.
func (r *instanceReconciler) endMigration(ctx context.Context, inst *runtimev1alpha1.MachineInstance, machine *machinev1alpha1.Machine, over string) error {
	if mig := machine.GetMigration(); running(mig) {
		st, err := r.cancelMigration(ctx, machine.GetRef(), mig.GetAttemptId(), mig.GetTargetEndpoint())
		if err != nil {
			return fmt.Errorf("cancelling the migration of a machine whose generation is over: %w", err)
		}
		if running(st) {
			return fmt.Errorf("attempt %s to %s still stops (%s)", mig.GetAttemptId(), mig.GetTargetEndpoint(), st.GetPhase())
		}
		machine.Migration = st
	}
	report, err := r.migrateSource(ctx, inst, machine, over)
	if err != nil && report == nil {
		return err
	}
	return r.setMigration(ctx, inst, withDurableWrites(report, inst.Status.Migration, machine), Promoted(inst))
}

// overMachine is the machine of inst, whose generation is over: the one the host
// still has, or none. One that is to run is TERMINATED, as nothing starts it again.
func (r *instanceReconciler) overMachine(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (*machinev1alpha1.Machine, error) {
	ref, err := MachineRef(inst)
	if err != nil {
		return nil, err
	}
	machine, err := r.existingMachine(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !ownMachine(machine, ref) {
		machine = &machinev1alpha1.Machine{Ref: ref, Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			State: machinev1alpha1.MachineState_MACHINE_STATE_STOPPED, Power: machinev1alpha1.Power_POWER_OFF}
	}
	if inst.Spec.Power != runtimev1alpha1.PowerOff {
		machine.State = machinev1alpha1.MachineState_MACHINE_STATE_TERMINATED
	}
	return machine, nil
}
