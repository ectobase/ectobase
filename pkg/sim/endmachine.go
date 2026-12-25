//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"

	"k8s.io/apimachinery/pkg/types"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

// EndMachine ends the running copy of a Machine on the host, as the death of its
// VM's process does: the runtime reports it as terminated and never starts it
// again. The host, its computelet and its other machines run on. machine is the
// Machine's UID; it is an error if it does not run there.
func (h *Host) EndMachine(ctx context.Context, machine types.UID) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostEndMachine, Name: h.name, Machine: string(machine)})
}
