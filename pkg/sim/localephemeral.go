//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"

	"github.com/ectobase/ectobase/internal/sim/wire"
)

const (
	// LocalEphemeralVolumeClass is of Volumes whose disk is on the VM's own host, and
	// lasts as long as the VM runs there: each run of the VM has a new one.
	LocalEphemeralVolumeClass = wire.LocalEphemeralVolumeClass
	// LocalEphemeralVolumePool is the VolumePool, and so the Provider, of that class.
	LocalEphemeralVolumePool = wire.LocalEphemeralVolumePool
)

// EphemeralDisk is a local ephemeral disk that is on a host.
type EphemeralDisk struct {
	// Attachment is the name that its attachment has at the provider.
	Attachment string
	// Path is its device. No other disk ever has the same, so the disk that has the path
	// of an earlier one is that one, with all that was written to it.
	Path string
}

// EphemeralDisks are the local ephemeral disks that the host has now.
func (h *Host) EphemeralDisks(ctx context.Context) ([]EphemeralDisk, error) {
	answer, err := h.env.query(ctx, wire.Request{Do: wire.HostEphemeralDisks, Name: h.name})
	if err != nil {
		return nil, err
	}
	disks := make([]EphemeralDisk, 0, len(answer.EphemeralDisks))
	for _, d := range answer.EphemeralDisks {
		disks = append(disks, EphemeralDisk(d))
	}
	return disks, nil
}

// FullOfDisks says whether the host has no room for local ephemeral disks but those that it
// has now. It takes any number otherwise.
func (h *Host) FullOfDisks(ctx context.Context, full bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostFullOfDisks, Name: h.name, On: full})
}
