// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl

import (
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// words are what a condition means, and what the reader can do about it.
type words struct{ means, do string }

const (
	nothing    = "nothing, it goes on by itself."
	operator   = "tell your operator."
	checkDrain = "check the drain and the VM's current placement with its controller."

	otherVolume   = "a Volume that it names is another one than it expects (volumeUID)"
	correctVolume = "take the disk out of spec.volumes, or correct its volumeUID. If it is the boot disk, make the Machine anew."
)

var unconfirmedDrain = words{means: "the last drain request is unconfirmed"}

// meanings has the words for Type/Reason, and for Type/* any other reason of the type.
// A condition of a Machine comes before one of the same name elsewhere.
var meanings = map[string]words{
	// Of a Machine.
	"VolumesReady/VolumeNotFound":      {"a disk that it names does not exist, or is being deleted", "create the Volume, or take it out of spec.volumes."},
	"VolumesReady/VolumeUIDMismatch":   {otherVolume, correctVolume},
	"VolumesReady/VolumeInUse":         {"another VM has one of its disks", "delete that VM, or take the disk out of its spec.volumes. Each Volume is for one VM."},
	"VolumesReady/VolumeReleasing":     {"a disk is still being taken from where it was", nothing},
	"VolumesReady/NoProvider":          {"the storage provider of a disk does not run", operator},
	"VolumesReady/ProviderUnavailable": {"the storage of a disk is not ready", "wait. If it stays, " + operator},
	"VolumesReady/*":                   {"a disk is not ready for it yet", "see its disks above. If it stays, " + operator},

	"NetworkReady/ClassNotFound":       {"the network class of an interface does not exist", "correct attachment.className in spec.interfaces, or ask your operator for the class."},
	"NetworkReady/NoProvider":          {"the network provider of an interface does not run", operator},
	"NetworkReady/ProviderUnavailable": {"the network of an interface is not ready", "wait. If it stays, " + operator},
	"NetworkReady/DelegationEnded":     {"an interface was removed and added again under the same name, and has no network until the VM gets a new place", "give the interface another name, or move the VM."},
	"NetworkReady/BindingConflict":     {"the network has an interface of it on record in another way", "wait, it is tried again. If it stays, " + operator},
	"NetworkReady/*":                   {"an interface has no network yet", "wait. If it stays, " + operator},
	"NetworkChangePending/*":           {"it was given another network, and runs on with the one that it had", "move it offline (ectoctl move), also to its own cell. A restart or a live move is not enough."},

	"HostScheduled/Unschedulable":         {"no cell takes it. The message says what each lacks", "let it run in more cells (spec.cellSelector), take a smaller class, or ask your operator for room."},
	"HostScheduled/NoFit":                 {"no host of its cell has room for it", "wait: central looks for another cell. A wider spec.cellSelector or a smaller class helps."},
	"HostScheduled/Rejected":              {"the hosts of its cell refused it for want of room", "wait: central looks for another cell. A wider spec.cellSelector or a smaller class helps."},
	"HostScheduled/ProviderIneligible":    {"a host has room, but a provider that the VM needs cannot serve that host", operator},
	"HostScheduled/NoProvider":            {"a provider that it needs does not serve the cell", operator},
	"HostScheduled/IntegrityIncident":     {"the storage refuses a disk, as it is not sure that it can keep an old writer out", operator},
	"HostScheduled/AllocationQuarantined": {"its cell comes back from a backup, and starts nothing until that is over", operator},
	"HostScheduled/*":                     {"it has no host yet", "wait. If it stays, " + operator},

	"InstanceReady/Pending":                 {"its host is about to do what it should", nothing},
	"InstanceReady/Paused":                  {"its guest stands still since a live move failed. The host keeps trying to resume it", "wait. If it stays, " + operator},
	"InstanceReady/WaitingForGrants":        {"its host waits for a disk or a network", "wait. If it stays, the message names what is missing."},
	"InstanceReady/WaitingForAuthorization": {"the storage has not let its host at a disk yet", "wait. If it stays, " + operator},
	"InstanceReady/InsufficientCapacity":    {"its host has no room for one of its devices at the moment", nothing},
	"InstanceReady/NoFit":                   {"its host had no room for it after all, and it gets another one", nothing},
	"InstanceReady/Invalid":                 {"its host cannot make this VM: something in it is invalid or not supported", "read the message, and correct the Machine."},
	"InstanceReady/PluginUnavailable":       {"its host lacks the network of an interface", operator},
	"InstanceReady/EndpointsUnavailable":    {"a part of its host does not answer", operator},
	"InstanceReady/GenerationEnded":         {"its host starts nothing new until it has let go of its earlier VMs", "wait. If it stays, " + operator},
	"InstanceReady/VolumeDetachFailed":      {"a disk that was removed is not off its host yet, and the VM starts only after that", "wait. If it stays, " + operator},
	"InstanceReady/BootVolumeInUse":         {"the boot disk was removed. It stays until the VM is off", "stop the VM, or put the disk back."},
	"InstanceReady/Superseded":              {"this run of it is over, and a later one takes its place", nothing},
	"InstanceReady/Releasing":               {"this run of it ends", nothing},
	"InstanceReady/*":                       {"its host cannot do what it should yet", "wait. If it stays, " + operator},

	"VolumesAuthorized/*": {"the storage does not let its host at a disk", "wait. If it stays, " + operator},

	"LiveMigratable/*":            {"if its host is to be emptied, the VM starts anew elsewhere: it cannot move live", "read the message. A disk or an interface that you take away no longer stands in the way."},
	"EvictionRequested/HostDrain": {"its host waits for this VM's controller to replace it (evictionStrategy: External)", checkDrain},
	"EvictionRequested/CellDrain": {"its cell waits for this VM's controller to replace it (evictionStrategy: External)", checkDrain},
	"EvictionRequested/*":         unconfirmedDrain,

	"DelegationReady/DelegationPreparing": {"its storage or network has not agreed yet that its cell may run it", "wait. If it stays, " + operator},
	"DelegationReady/DelegationRevoking":  {"it is being taken from its cell, and its storage or network has not confirmed that yet", nothing},
	"DelegationReady/VolumeUIDMismatch":   {otherVolume, correctVolume},
	"DelegationReady/NoProvider":          {"no storage or network provider has taken it on. The message names what is missing", "correct what the message names, or " + operator},
	"DelegationReady/ProviderUnavailable": {"its storage or network is not ready", "wait. If it stays, " + operator},
	"DelegationReady/IntegrityIncident":   {"the storage refuses a disk, as it is not sure that it can keep an old writer out", operator},
	"DelegationReady/EpochsExhausted":     {"it was started too often: it or a disk of it has no numbers left for another run", operator},
	"DelegationReady/*":                   {"its cell may not run it yet", "wait. If it stays, " + operator},

	"LocalEpochsAvailable/*": {"its cell can neither recover nor move it any more, as it used up the runs that it was given", "move it: at its next place it gets new ones."},

	"Migration/Queued":        {"it is to move, and waits for its turn", nothing},
	"Migration/Preparing":     {"it moves: a new place is looked for and made ready", nothing},
	"Migration/Migrating":     {"it moves live: its memory is on the way", nothing},
	"Migration/Stopping":      {"it moves: its guest shuts down at the old place", nothing},
	"Migration/SwitchingOver": {"it moves: the new place takes over", nothing},
	"Migration/RollingBack":   {"its move is given up, and what was prepared is taken back", nothing},
	"Migration/RolledBack":    {"its last move did not happen, or not live. It is no longer under way", ""},
	"Migration/Blocked":       {"it is asked to move, and cannot. The message says why", "correct what the message names, or take the order back: remove the annotation compute.ectobase.dev/migrate."},
	"Migration/*":             {"it is to move", nothing},

	"Recovery/Fencing":           {"its old run is being cut off from its disks and networks, so that it can start anew safely", "nothing, unless the message asks an operator whether a host is off (ectoctl confirm-off)."},
	"Recovery/FenceFailed":       {"its old run could not be cut off yet, and that is tried again", "if it stays, " + operator},
	"Recovery/AwaitingOperator":  {"nothing goes on by itself. The message says what an operator has to do", operator},
	"Recovery/AwaitingExclusion": {"central has not heard from its cell for long, and does not know whether it still runs there. What you see of it is old", "wait for the cell, or tell your operator: they take the cell back, or confirm that nothing runs there."},
	"Recovery/HostsLost":         {"its host is away together with most of its cell. That looks like a fault of the network, so it is not started elsewhere: it may still run", "wait. If it stays, " + operator},
	"Recovery/VolumeUIDMismatch": {"it cannot start anew: " + otherVolume, correctVolume},
	"Recovery/Releasing":         {"its old run is over, and its host has not let go of everything yet", "nothing: a host that does not answer is cut off after a while."},
	"Recovery/Advancing":         {"it starts anew", nothing},
	"Recovery/BackingOff":        {"it was started anew a moment ago, and waits before the next attempt", nothing},
	"Recovery/*":                 {"it is being recovered", "wait. If it stays, " + operator},

	// Of its assignment.
	"LocalRecovery/ReleaseUnsure":      {"it was started again from its disks, and the last writes from before may be missing", "check its data."},
	"LocalRecovery/MemoryDropped":      {"it moved live, but was started again without its memory, and the last writes from before may be missing", "check its data."},
	"LocalRecovery/HostsLost":          {"its host is away together with most of its cell, so its cell starts it nowhere else: it may still run", operator},
	"LocalRecovery/AwaitingOperator":   {"it is to leave its host, and cannot by itself. The message says why", operator},
	"LocalRecovery/WaitingForFence":    {"its cell cuts its old run off from its disks and networks, so that it can start anew safely", "nothing, unless the message asks an operator whether a host is off (ectoctl confirm-off, at the cell)."},
	"LocalRecovery/Stopping":           {"it is to leave its host, and its guest has not shut down yet", nothing},
	"LocalRecovery/NoPlaceInCell":      {"it is to leave its host, and no other host of its cell takes it. It runs on", "wait, or ask your operator for room."},
	"LocalRecovery/CentralUnavailable": {"it does not run: its cell has no room for it, and cannot ask central for another cell", operator},
	"LocalRecovery/Releasing":          {"its old run is over, and its host has not let go of everything yet", "nothing: a host that does not answer is cut off after a while."},
	"LocalRecovery/WaitingForGrants":   {"a disk or an interface is not ready for its next run", "wait. If it stays, the message names it."},
	"LocalRecovery/InUse":              {"its storage or network still has an earlier run of it on record", "wait. If it stays, " + operator},
	"LocalRecovery/DelegationEnded":    {"its storage or network no longer lets its cell run it", "move it, or tell your operator: it needs a new place."},
	"LocalRecovery/*":                  {"its cell has not restarted or moved it yet", "wait. If it stays, " + operator},
	"StopOverdue/*":                    {"its host was told to stop it long ago, and has not", "tell your operator: they look at that host."},
	"Delivered/*":                      {"its cell does not have it yet", "wait. If it stays, " + operator},
	"Ready/VolumeNotPlugged":           {"it runs without a disk that was added", "if the message says that the disk arrives with the next power cycle, restart it. If not, wait, or take the disk out again: a VM that is off does not start without it."},
	"Ready/VolumeDetachFailed":         {"it runs, and a disk that was removed is not out of it yet", "wait. If the message says for long that it waits for the guest, restart the VM."},

	"InterfacesPlugged/InterfaceNotPlugged":   {"it runs without an interface that was added, and does not move live", "if the message says that the interface arrives with the next power cycle, restart it. If not, wait, or take the interface out again: a VM that is off does not start without it."},
	"InterfacesPlugged/InterfaceStillPlugged": {"its guest has not let go of the card of an interface that was removed, so it does not move live", "wait. If it stays, switch the VM off and on."},

	// Of its volumes.
	"Scheduled/NoFit":            {"no storage has room for this disk, or none is of its class", "take a smaller size, or " + operator},
	"Scheduled/*":                {"this disk has no storage yet", "wait. If it stays, " + operator},
	"Ready/Provisioning":         {"this disk is being created", nothing},
	"Ready/Importing":            {"the image is being copied to this disk", nothing},
	"Ready/ClassNotFound":        {"the class of this disk does not exist", "correct spec.volumeClassRef, or ask your operator for the class."},
	"Ready/SourceTooLarge":       {"the image is larger than this disk", "create a larger Volume."},
	"Ready/SourceInvalid":        {"the image of this disk is no disk image that ectobase can read", "correct spec.source, or the image."},
	"Ready/SourceRejected":       {"the image of this disk is refused", "read the message, and correct spec.source."},
	"Ready/SourcePullFailed":     {"the image of this disk cannot be fetched. It is tried again", "check its reference and pullSecretRef in spec.source."},
	"Ready/EndpointsUnavailable": {"the storage of this disk does not answer", "wait. If it stays, " + operator},
	"Ready/InUse":                {"this disk is still in use", "wait. If it stays, the message says by whom."},
	"Ready/Invalid":              {"the storage refuses this disk as invalid", "read the message, and correct the Volume."},
	"Ready/*":                    {"this disk is not ready yet", "wait. If it stays, " + operator},
	"FenceIntegrity/*":           {"the storage is not sure that it can keep an old writer out of this disk", operator},
	"LastWritesMissing/*":        {"the last writes to this disk may be missing", "check the data. The message says how to acknowledge that."},
}

// explain is the condition c of object in plain words. A reason without words is shown as it is.
func explain(object string, c metav1.Condition) finding {
	w, ok := meanings[c.Type+"/"+c.Reason]
	if !ok {
		w, ok = meanings[c.Type+"/*"]
	}
	if !ok {
		w = words{means: "it reports " + c.Type, do: "read the message. If it stays, " + operator}
	}
	return finding{Object: object, Condition: c.Type, Status: string(c.Status), Reason: c.Reason,
		Message: strings.TrimSpace(c.Message), Means: w.means, Do: w.do}
}
