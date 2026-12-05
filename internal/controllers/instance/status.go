// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// ProjectStatus returns the Machine status the instance controller owns, as
// the current-epoch instance (nil while it does not exist) shows it:
// - its state, Pending until the instance reports one
// - its host
// - the epoch
//
// It returns nil when m already shows exactly that. The apply carries m's
// resourceVersion, so a stale read of the Machine never overwrites a newer
// epoch. Every field is written, empty ones included: a status apply removes
// nothing it leaves out, so a host the instance no longer reports would
// otherwise stay on the Machine.
func ProjectStatus(m *computev1alpha1.Machine, epoch int64, inst *runtimev1alpha1.MachineInstance) *computeac.MachineApplyConfiguration {
	state, host := computev1alpha1.MachineStatePending, ""
	if inst != nil {
		if inst.Status.State != "" {
			state = computev1alpha1.MachineState(inst.Status.State)
		}
		host = inst.Status.Host
	}
	if m.Status.Epoch == epoch && m.Status.State == state && m.Status.Host == host {
		return nil
	}
	status := computeac.MachineStatus().WithState(state).WithHost(host).WithEpoch(epoch)
	return computeac.Machine(m.Name, m.Namespace).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}
