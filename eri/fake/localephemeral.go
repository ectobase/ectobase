// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"crypto/rand"
	"maps"
	"slices"
	"strings"

	"github.com/ectobase/ectobase/eri/eristatus"
)

// LocalEphemeralDriver is the driver of the connections that NewLocalEphemeralRuntime
// publishes, and of the plugins of NewLocalEphemeralPlugin.
const LocalEphemeralDriver = "fake-local-ephemeral"

// localEphemeralProvider is their name, as a host has one plugin of a name.
const localEphemeralProvider = "local-ephemeral." + provider

// NewLocalEphemeralRuntime returns a VolumeRuntime of local ephemeral disks: each
// attachment has a disk of its own on its host, which its VolumePlugin makes. So an
// exclusion is in effect once it is recorded (VolumeRuntime.Fence): the backend needs no
// address of a lost host and no word of one that let go. It cannot hand a writer over,
// so its volumes do not migrate live.
func NewLocalEphemeralRuntime() *VolumeRuntime {
	f := NewVolumeRuntime()
	f.Provider = localEphemeralProvider
	f.driver, f.excludes = LocalEphemeralDriver, true
	f.Capabilities["eri.ectobase.dev/volume-drivers"] = LocalEphemeralDriver
	return f
}

// NewLocalEphemeralPlugin returns a VolumePlugin that makes a disk for each attachment
// at its first Stage, and deletes it at the Unstage. A reboot of the host deletes all.
func NewLocalEphemeralPlugin() *VolumePlugin {
	f := NewVolumePlugin()
	f.Provider = localEphemeralProvider
	f.Capabilities["eri.ectobase.dev/volume-drivers"] = LocalEphemeralDriver
	f.disks = &localDisks{room: -1, of: map[string]LocalDisk{}}
	return f
}

// LocalDisk is a disk that a plugin of NewLocalEphemeralPlugin made.
type LocalDisk struct {
	Attachment string
	// Path is the disk's device, and no other disk ever has the same.
	Path string
}

// localDisks are the disks of a plugin, which guards them.
type localDisks struct {
	// room is how many disks fit, below 0 any number.
	room int
	of   map[string]LocalDisk
}

// device makes the disk of attachment id, which has none, and returns its path.
func (d *localDisks) device(id string) string {
	if d == nil {
		return "/dev/fake/" + id
	}
	d.of[id] = LocalDisk{Attachment: id, Path: "/var/lib/fake-local-ephemeral/" + id + "/" + rand.Text()}
	return d.of[id].Path
}

// fits is INSUFFICIENT_CAPACITY if there is no room for one more disk.
func (d *localDisks) fits(id string) error {
	if d == nil || d.room < 0 || len(d.of) < d.room {
		return nil
	}
	return eristatus.InsufficientCapacity("the host has %d local ephemeral disks, and no room for that of attachment %s", len(d.of), id)
}

func (d *localDisks) remove(id string) {
	if d != nil {
		delete(d.of, id)
	}
}

func (d *localDisks) removeAll() {
	if d != nil {
		clear(d.of)
	}
}

// SetRoom says how many disks fit on the host of a NewLocalEphemeralPlugin, those that
// it has included; below 0 any number, as at first.
func (f *VolumePlugin) SetRoom(disks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disks.room = disks
}

// Disks returns the disks that a NewLocalEphemeralPlugin has now, by attachment.
func (f *VolumePlugin) Disks() []LocalDisk {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.SortedFunc(maps.Values(f.disks.of), func(a, b LocalDisk) int { return strings.Compare(a.Attachment, b.Attachment) })
}
