// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/util/uuid"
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

// ensureGeneration gives the host a generation of the present boot, unless its
// Host, as the last apply answered it, shows one. The write lands only on that
// version of the Host: if somebody wrote in between, the next beat decides anew.
func (h *heartbeat) ensureGeneration(ctx context.Context, host *runtimeac.HostApplyConfiguration) error {
	if host.UID == nil || host.ResourceVersion == nil {
		return errors.New("the apiserver's answer does not say which Host it is of")
	}
	if host.Status != nil && host.Status.HostGeneration != nil {
		if g := host.Status.HostGeneration; g.Name != nil && g.BootID != nil && *g.BootID == h.opts.BootID {
			h.eps.setGeneration(*g.Name)
			return nil
		}
	}
	name := string(uuid.NewUUID())
	next := runtimeac.Host(h.opts.HostName).WithUID(*host.UID).WithResourceVersion(*host.ResourceVersion).
		WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(name).WithBootID(h.opts.BootID)))
	if err := h.client.Status().Apply(ctx, next, client.FieldOwner(generationManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("taking a generation for the present boot: %w", err)
	}
	ctrl.LoggerFrom(ctx).Info("the host has a new generation", "host", h.opts.HostName, "generation", name, "bootID", h.opts.BootID)
	h.eps.setGeneration(name)
	return nil
}

// errGenerationUnknown: what the computelet knows of the host's generation is older
// than the binding it looks at.
var errGenerationUnknown = errors.New("which generation the host works under is not known yet")

// over is the generation the host works under now, if inst is bound under another
// one, and "" if inst's is the present one. Nothing is started for an instance whose
// generation is over, whatever its spec says, and what it left on the host is let go
// once it is deleted: the host works under a generation that inst's providers gave
// nothing to.
//
// Its recovery follows without any grace, so what this process remembers never
// decides it: the answer to the write of a new generation may be lost, and the cell
// may be restored, while inst is bound under the name the Host shows by then. The Host
// is read here, after inst was, so it is never older than the binding. If the two
// agree against the process's memory, that is errGenerationUnknown, and the next beat
// learns the name.
func (r *instanceReconciler) over(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (string, error) {
	if inst.Spec.HostRef.Generation == r.eps.Generation() {
		return "", nil
	}
	host := &runtimev1alpha1.Host{}
	if err := r.reader.Get(ctx, client.ObjectKey{Name: r.host}, host); client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("reading the host's generation: %w", err)
	}
	if g := host.Status.HostGeneration; g != nil && g.Name != inst.Spec.HostRef.Generation {
		return g.Name, nil
	}
	return "", errGenerationUnknown
}

// overMachine is the machine of inst, whose generation is over: the one the host
// still shows, or none. One that is to run is TERMINATED, as nothing starts it
// again.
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

// errGenerationOver: the target of a live migration that was to be promoted here
// is gone with the generation it was bound under.
var errGenerationOver = errors.New("the host works under another generation than the one the instance is bound under")
