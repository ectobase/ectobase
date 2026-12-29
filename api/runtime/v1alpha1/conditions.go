// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionScheduled reports whether central's scheduler placed the instance on a
	// cell.
	ConditionScheduled = "Scheduled"

	// ReasonScheduled: the instance was placed on a cell.
	ReasonScheduled = "Scheduled"
	// ReasonUnschedulable: no cell satisfies the instance's constraints.
	ReasonUnschedulable = "Unschedulable"

	// ConditionDelivered reports whether the agent of the cell copied the instance into
	// its cell.
	ConditionDelivered = "Delivered"
	// ReasonDelivered: the instance and its grants are in the cell.
	ReasonDelivered = "Delivered"

	// ConditionHostScheduled reports whether the cell's host scheduler bound the instance
	// to a host.
	ConditionHostScheduled = "HostScheduled"
	// ReasonHostScheduled: the instance is bound to a host.
	ReasonHostScheduled = "HostScheduled"
	// ReasonNoFit: no live host of the cell has room for the instance. The cell then gives
	// the Machine back to central, which looks for another cell. It does the same for
	// Rejected and ProviderIneligible.
	//
	// On Ready: the host had no room for the VM after all, and released everything it had
	// acquired for it. The host scheduler binds the instance to another host.
	ReasonNoFit = "NoFit"
	// ReasonRejected (HostScheduled False): no live host of the cell takes the instance,
	// and some of its hosts rejected it for want of room. They are listed in the
	// annotation runtime.ectobase.dev/rejected-hosts, and never take it again at this
	// epoch.
	ReasonRejected = "Rejected"

	// ConditionReady means something else for each kind:
	//
	//   - MachineInstance: the VM has the power state that it should have.
	//   - Host: the runtimes and plugins that the host needs passed their check.
	//   - VolumeAttachment: the storage provider has published the volume.
	//   - NetworkAttachment: the network provider has prepared the interface and, once it
	//     is bound to a host, committed it.
	ConditionReady = "Ready"
	// ReasonReady: the condition holds, and there is nothing more to say.
	ReasonReady = "Ready"
	// ReasonVolumeNotPlugged (True): the VM runs, but its guest lacks a volume that was
	// added. The message says what the volume waits for, or that it arrives with the next
	// power cycle, as the machine runtime cannot plug it. Until then the VM does not
	// migrate live: a move waits up to a minute for the volume.
	ReasonVolumeNotPlugged = "VolumeNotPlugged"
	// ReasonAttachmentNotPrepared (NetworkAttachment): the network provider cannot prepare
	// the attachment yet. The message says what is in the way. It goes on by itself once
	// that is gone.
	ReasonAttachmentNotPrepared = "AttachmentNotPrepared"
	// ReasonPending: the VM does not have the power state yet that it should have, or the
	// grant waits to be placed.
	ReasonPending = "Pending"
	// ReasonPaused: the guest stands still since a live migration away from its host
	// failed. The host keeps trying to resume it.
	ReasonPaused = "Paused"
	// ReasonWaitingForGrants: a grant that the instance needs is missing, not Ready, or of
	// another epoch.
	ReasonWaitingForGrants = "WaitingForGrants"
	// ReasonSuperseded: the epoch is stale or fenced. The host, or a backend, knows a
	// later one.
	ReasonSuperseded = "Superseded"
	// ReasonConflict: the host already has a machine or an attachment that contradicts
	// this one.
	ReasonConflict = "Conflict"
	// ReasonBindingConflict: the network backend refused the binding of the grant, because
	// the attachment is committed with another one. It is tried again.
	ReasonBindingConflict = "BindingConflict"
	// ReasonInsufficientCapacity: the host has no room for a device of the VM at the
	// moment. It is tried again. If the host cannot create the VM or prepare a disk at
	// all, the reason is NoFit.
	ReasonInsufficientCapacity = "InsufficientCapacity"
	// ReasonInvalid: a request was invalid or is not supported, or could not be built from
	// what the grant contains.
	ReasonInvalid = "Invalid"
	// ReasonUnsupported: the host does nothing for an instance of this role.
	ReasonUnsupported = "Unsupported"
	// ReasonEndpointsUnavailable: one of the host's runtimes does not answer, or failed
	// its check.
	ReasonEndpointsUnavailable = "EndpointsUnavailable"
	// ReasonTrustBehind: for live migrations the hosts of a cell trust a common set of
	// CAs, and this host does not have all of them yet. Nothing new starts on it until it
	// does.
	ReasonTrustBehind = "TrustBehind"
	// ReasonHostGenerationEnded: the host's present generation has ended. Nothing new
	// starts on the host until it has let go of everything and has a new generation.
	ReasonHostGenerationEnded = "GenerationEnded"
	// ReasonVolumeDetachFailed: a volume was removed from the Machine, and its host has not
	// let go of it yet. Its grant, and with it the Volume, stays held until it has. True
	// while the VM runs: the message says whether that waits for the guest. False while it
	// does not: it starts only after that.
	ReasonVolumeDetachFailed = "VolumeDetachFailed"
	// ReasonBootVolumeInUse: the boot volume was removed, or is being released, while the
	// VM runs. A boot volume is never unplugged from a running VM, so its grant stays held
	// until the VM is gone.
	ReasonBootVolumeInUse = "BootVolumeInUse"

	// ConditionLost reports whether a Host is lost: it has not renewed its Lease for
	// longer than the grace period. The cell controller manager sets it.
	//
	// It becomes False once the host says that it has returned (status.returnedFrom). If
	// its generation was ended meanwhile, the host needs a new one first.
	ConditionLost = "Lost"
	// ReasonLeaseExpired: the host did not renew its Lease in time.
	ReasonLeaseExpired = "LeaseExpired"
	// A Host that is deleted by force is Lost with the reason ReasonHostDeleted until it is
	// gone. The message says what it still waits for.

	// ReasonHostReturned (False): the host was lost, and has returned.
	ReasonHostReturned = "HostReturned"

	// ConditionRecoveryRequested reports, on an instance in a cell, that it cannot go on
	// at its epoch: its host is lost, or its VM ended.
	//
	// The cell recovers an execution by itself. For an instance that only holds a place,
	// the cell agent reports the condition to central, which gives the place up.
	//
	// It is False with HostsLost while too many hosts of the cell are lost at once: then
	// no recovery is asked for.
	ConditionRecoveryRequested = "RecoveryRequested"
	// ReasonHostLost: the host that the instance is bound to is lost.
	ReasonHostLost = "HostLost"
	// ReasonTerminated: the VM ended although it should run, on a host that is alive.
	ReasonTerminated = "Terminated"
	// ReasonBindingChanged: the host changed the binding of an interface that it had
	// already reported at this epoch. The network backend keeps the first one, so the
	// Machine moves to a new epoch with new grants.
	ReasonBindingChanged = "BindingChanged"
	// ReasonMemoryDropped: a live migration arrived, but the guest does not go on with its
	// memory. Its source ended without the certainty that every completed write is in the
	// volumes. The Machine starts anew from its volumes.
	ReasonMemoryDropped = "MemoryDropped"

	// ReasonAllocationMissing (Ready False): the host's allocation record has no entry for
	// the instance, or no slot for one of its interfaces, or there is no record for this
	// Host. The host does not start or attach anything without it.
	ReasonAllocationMissing = "AllocationMissing"
	// ReasonAllocationQuarantined (Ready False): the host starts nothing new while its
	// allocation record is quarantined or waits for the end of a restore.
	//
	// On HostScheduled: the cell's etcd was restored from a backup. Until that restore is
	// over no host takes the instance, and the cell does not give the Machine back.
	ReasonAllocationQuarantined = "AllocationQuarantined"
	// (Ready False for a gated operation that would add consumption on an
	// Overcommitted record is ReasonOvercommitted.)

	// ReasonAwaitingMigration: the instance is ready to receive a live migration, and
	// waits for it.
	ReasonAwaitingMigration = "AwaitingMigration"
	// ReasonMigrationTarget (True): the grant is ready for the host that receives a live
	// migration.
	ReasonMigrationTarget = "MigrationTarget"

	// ConditionMigrationTargetReady reports whether the host that is to receive a live
	// migration can do so. It is True once the host has prepared everything for the
	// attempt.
	//
	// It becomes False if the host can no longer complete the attempt. The migration is
	// then given up, unless the guest has already left its source.
	ConditionMigrationTargetReady = "MigrationTargetReady"
	// ReasonTargetPrepared (True): the host is prepared to receive the guest.
	ReasonTargetPrepared = "TargetPrepared"
	// ReasonGuestReceived (True): the whole guest has arrived. It stands still until this
	// host is told to run it. In a migration between two cells this lets the receiving
	// cell take the Machine over.
	ReasonGuestReceived = "GuestReceived"
	// ReasonExecutionStateLost (False): the guest had arrived, and the process that held
	// it ended. It never runs from there.
	ReasonExecutionStateLost = "ExecutionStateLost"
	// ReasonLiveMigrationUnsupported (False): the host's machine runtime cannot take part
	// in a live migration.
	ReasonLiveMigrationUnsupported = "LiveMigrationUnsupported"

	// ConditionMigrationRequested reports that the instance is to leave its host.
	//
	// On an execution: the host is drained, and the cell moves the Machine by itself.
	//
	// On an assignment, with the reason NoPlaceInCell: the cell has no other host for the
	// Machine, and central is to find a place in another cell.
	ConditionMigrationRequested = "MigrationRequested"
	// ReasonDrain: the host that the instance is bound to is drained.
	ReasonDrain = "Drain"

	// ConditionPromoted reports, on an instance that received a live migration, that its
	// host has taken over: the VM runs there, with its interfaces.
	ConditionPromoted = "Promoted"
	// ReasonPromoted: the host has taken over completely.
	ReasonPromoted = "Promoted"

	// ConditionDrained reports whether a Host with spec.drain is empty. It is there only
	// while spec.drain is set.
	ConditionDrained = "Drained"
	// ReasonDrained (True): no instance is bound to the host.
	ReasonDrained = "Drained"
	// ReasonDraining (False): instances are still bound to the host.
	ReasonDraining = "Draining"

	// ConditionInterfacesPlugged is there only while it is False, on an instance whose VM
	// has other interfaces than its Machine. The VM stays Ready, and it does not migrate
	// live meanwhile, as the target would have the interfaces of the Machine. It can
	// still move offline.
	ConditionInterfacesPlugged = "InterfacesPlugged"
	// ReasonInterfaceNotPlugged: an interface was added, and the VM does not have it yet.
	// The message says what it waits for.
	ReasonInterfaceNotPlugged = "InterfaceNotPlugged"
	// ReasonInterfaceStillPlugged: an interface was removed, and the guest has not let go
	// of its card yet. After about 10 seconds the interface is taken off the network all
	// the same, unless the host does not know whether the VM has the card. The card is
	// out once the guest lets go of it, or the VM is off.
	ReasonInterfaceStillPlugged = "InterfaceStillPlugged"

	// ConditionNetworkPluginsReady reports, on a Host, whether every network plugin that
	// the host is configured with passed its check.
	//
	// On an instance it is there only while it is False: the host has an interface through
	// a plugin that it no longer serves. A running VM keeps the interface and stays Ready.
	// An interface that is being released stays held until the plugin is back.
	ConditionNetworkPluginsReady = "NetworkPluginsReady"
	// ReasonNetworkPluginsReady: every network plugin passed its check.
	ReasonNetworkPluginsReady = "NetworkPluginsReady"
	// ReasonPluginUnavailable: on a Host, a plugin failed its check. Its entry stays in
	// the status, not ready.
	//
	// On an instance: its host does not have the network plugin of an interface, or the
	// plugin and the VM have no kind of device in common. No other plugin is used instead.
	ReasonPluginUnavailable = "PluginUnavailable"
	// ReasonDuplicatePlugin: two plugins of the host report the same name. Neither is
	// used.
	ReasonDuplicatePlugin = "DuplicatePlugin"
	// ReasonPluginStateLost: a plugin no longer knows an attachment that it made since the
	// host last booted. The attachment stays held until an operator acts, because the host
	// may still have the device.
	ReasonPluginStateLost = "PluginStateLost"
	// ConditionProviderAvailable is there only while it is False, on a grant that is still
	// Pending: no provider serves its network plugin or its VolumePool.
	ConditionProviderAvailable = "ProviderAvailable"
	// ReasonNoProvider: no running provider serves the plugin or the VolumePool of the
	// grant.
	//
	// On Ready of a NetworkAttachment: the plugin was registered anew, and the grant
	// belongs to the earlier registration.
	//
	// On HostScheduled: the instance waits for such a grant.
	ReasonNoProvider = "NoProvider"

	// ConditionVolumePluginsReady reports, on a Host, whether every volume plugin passed
	// its check, and every volume driver belongs to one plugin only. It does not affect
	// the Host's Ready.
	//
	// The reasons for False are PluginUnavailable, DuplicatePlugin, AmbiguousDriver and
	// PluginStateLost.
	ConditionVolumePluginsReady = "VolumePluginsReady"
	// ReasonVolumePluginsReady: every volume plugin passed its check, and no driver is
	// claimed twice.
	ReasonVolumePluginsReady = "VolumePluginsReady"
	// ReasonAmbiguousDriver: two volume plugins claim the same driver. No volume of that
	// driver is attached.
	ReasonAmbiguousDriver = "AmbiguousDriver"

	// ReasonProviderIneligible (HostScheduled False): a host would fit, but a provider
	// that the instance needs reports that it cannot serve that host. The message names
	// the provider. If hosts rejected the instance as well, the reason is Rejected.
	ReasonProviderIneligible = "ProviderIneligible"

	// ReasonWaitingForAuthorization (Ready False): the VM is not started yet, because the
	// storage provider has not authorized this host for one of the volumes.
	ReasonWaitingForAuthorization = "WaitingForAuthorization"
)

// ConditionAuthorized reports, on a VolumeAttachment with a status.hostBinding, whether
// the storage provider allows that host to use the volume. It is absent until the provider
// has answered. The volume provider writes it.
//
// It is independent of Ready: a grant that is refused here stays published. While it is
// False there is no status.authorization. A call without a clear answer changes neither.
//
// Besides the reasons below it is False with Superseded (the volume's epoch is stale or
// fenced), Conflict (the provider has the grant on record in another mode) and Invalid.
const (
	ConditionAuthorized = "Authorized"
	// ReasonAuthorized (True): status.authorization belongs to the current binding.
	ReasonAuthorized = "Authorized"
	// ReasonHostNotAuthorized: the host is cut off from the storage as a whole.
	ReasonHostNotAuthorized = "HostNotAuthorized"
	// ReasonStaleHostIncarnation: the provider knows a later Host of the same name.
	ReasonStaleHostIncarnation = "StaleHostIncarnation"
	// ReasonProviderNotReady: the provider is not ready to serve this host.
	ReasonProviderNotReady = "ProviderNotReady"
	// ReasonIntegrityIncident: an open integrity incident covers the volume, the host or
	// the provider: the provider is not sure that it can keep an old writer out.
	//
	// On Ready of a VolumeAttachment that was not Ready before: the provider refuses to
	// publish it for that. On HostScheduled: the instance waits for such a grant.
	ReasonIntegrityIncident = "IntegrityIncident"
	// ReasonStaleBindingRevision: the provider has a newer binding of the grant on record.
	ReasonStaleBindingRevision = "StaleBindingRevision"
	// ReasonBindingRevisionConflict: the provider has the same revision on record with
	// other contents.
	ReasonBindingRevisionConflict = "BindingRevisionConflict"
	// ReasonPreviousBindingNotRevoked: the credential of the previous binding still works,
	// or its sessions are not cut off yet. It is tried again.
	ReasonPreviousBindingNotRevoked = "PreviousBindingNotRevoked"
	// ReasonReleaseRequired: a host that had the volume before has not let go of it yet.
	// The message names it. This ends once that host lets go, or its epoch is fenced.
	//
	// It is also a reason of Ready=False, on a grant that is being deleted.
	ReasonReleaseRequired = "ReleaseRequired"
	// ReasonDelegationTakenOver: central wanted to take back what it had prepared for a
	// live migration, and the backend refused, because the other cell has the Machine by
	// now. Central then goes on with the Machine there.
	ReasonDelegationTakenOver = "DelegationTakenOver"
	// ReasonReleaseUnsure: the host let go of the volume, but does not know whether every
	// write that the guest was told is done has arrived. Only a Fence of the epoch ends
	// this. Whoever moves the Machine makes it.
	//
	// It is also a reason of Ready=False, and of LocalRecovery=True: there it says that
	// the cell has fenced such an epoch.
	ReasonReleaseUnsure = "ReleaseUnsure"
)

// ConditionDelegated reports, on every grant of an assignment, whether the backend has the
// delegation on record. The provider writes it, before Ready.
//
// The assignment becomes Active once all of its grants show True. From then on the phase
// of the assignment counts, and this condition is only a report.
//
// Besides the reasons below it is False with ProviderNotReady, Superseded (the backend
// already has this epoch or a later one on record), Conflict and Invalid.
//
// On the grant of an execution the same reasons appear on Ready.
const (
	ConditionDelegated = "Delegated"
	// ReasonDelegated (True): the backend has the delegation on record.
	ReasonDelegated = "Delegated"
	// ReasonDelegationEnded: the delegation has ended for good. It is not tried again.
	ReasonDelegationEnded = "DelegationEnded"
	// ReasonNotDelegated: the backend has no record of a delegation. It is tried again.
	ReasonNotDelegated = "NotDelegated"
	// ReasonDelegatedToAnother: another delegation is in force at the backend. It is tried
	// again, as that one may still end.
	ReasonDelegatedToAnother = "DelegatedToAnother"
	// ReasonInUse: an earlier holder of the volume or interface is neither released nor
	// fenced. It is tried again, as that one may still let go. The cell stays at its epoch
	// meanwhile, since the next one would meet the same holder.
	//
	// It is also a reason of LocalRecovery.
	ReasonInUse = "InUse"
	// ReasonDelegatedRangeExceeded: the epoch is above the delegated range. It is not
	// tried again.
	ReasonDelegatedRangeExceeded = "DelegatedRangeExceeded"
	// ReasonDelegatedRangeNotCovered: a Fence of central ends below the end of the range
	// that the backend has on record. The message of the Fence's failed enforcer begins
	// with this word, and names the end of the range.
	ReasonDelegatedRangeNotCovered = "DelegatedRangeNotCovered"
)

// ConditionLocalEpochsAvailable reports, on an assignment, whether the cell still has
// epochs of its range left, and so can still move the Machine by itself. The cell writes
// it. It is shown on the assignment in central and on the Machine too.
const (
	ConditionLocalEpochsAvailable = "LocalEpochsAvailable"
	// ReasonLocalEpochsAvailable (True): fewer than 900 of the 1000 epochs are used.
	ReasonLocalEpochsAvailable = "LocalEpochsAvailable"
	// ReasonLocalEpochsLow (True): 900 epochs or more are used. The Machine gets a new
	// range with its next assignment, for example when somebody reschedules it.
	ReasonLocalEpochsLow = "LocalEpochsLow"
	// ReasonLocalEpochsUsedUp (False): the last epoch runs. The cell can neither recover
	// nor move the Machine any more, and central has to give it a new assignment.
	ReasonLocalEpochsUsedUp = "LocalEpochsUsedUp"
)

// ConditionVolumesAuthorized is there, on an assignment, only while it is False: the
// storage provider refuses the host that the VM is bound to, for one of its volumes. The
// Machine shows the same condition with the same reason and message. Nothing is decided by
// it.
const ConditionVolumesAuthorized = "VolumesAuthorized"

// ConditionEvictionRequested is there, on an assignment whose evictionStrategy is
// External, only while it is True: the host that runs the VM is drained. The cell does not
// move the VM, and the drain waits for the Machine's own controller. The Machine shows the
// condition too.
const (
	ConditionEvictionRequested = "EvictionRequested"
	// ReasonHostDrain: the host that runs the VM is drained.
	ReasonHostDrain = "HostDrain"
)

// ConditionStopOverdue is there, on an assignment, only while it is True: the host was
// told to stop the VM, the time for that has passed (--release-timeout of the cell
// controller manager), and the VM is still not off.
//
// If the VM is to stop for an offline move to another cell, central then ends the epoch,
// and the cell fences it. If its user powered it off, nothing follows.
const (
	ConditionStopOverdue = "StopOverdue"
	// ReasonStopOverdue: the only reason. The message names the host.
	ReasonStopOverdue = "StopOverdue"
)

// ConditionLocalRecovery says, on an assignment, why the cell has not moved or restarted
// the VM yet although it should. It is absent while there is nothing to say, and goes once
// the next execution exists. The cell writes it. The Machine's condition Recovery shows
// what matters of it to a user.
//
// True: the cell has started the VM again from its volumes, although some completed writes
// may be missing in them. The reason is ReleaseUnsure or MemoryDropped, and it stays until
// the next epoch.
//
// False: the VM still waits. Besides the reasons below there are three that other
// conditions have too:
//
//   - WaitingForGrants: a volume or an interface that the Machine had has no Ready grant
//     of the assignment. The message names it.
//   - InUse: a backend has an earlier holder of a volume or an interface on record. The
//     message names it, and what an operator can do.
//   - DelegationEnded: a backend has ended the delegation, and central has not. An
//     operator has to reschedule the Machine, which gives it a new range.
const (
	ConditionLocalRecovery = "LocalRecovery"
	// ReasonHostsLost (False): the host is lost, and with it more than half of the cell's
	// hosts. That looks more like a fault of the network than like the loss of so many
	// hosts, so the cell starts no new recovery.
	//
	// It is also a reason of RecoveryRequested=False.
	ReasonHostsLost = "HostsLost"
	// ReasonAwaitingOperator (False): the VM is to leave a drained host and cannot do so
	// by itself. Either it may only move live and that is refused, or its guest stands
	// still. The message says which.
	ReasonAwaitingOperator = "AwaitingOperator"
	// ReasonWaitingForFence (False): the epoch is being fenced, and not every enforcer has
	// confirmed it. The message names them.
	ReasonWaitingForFence = "WaitingForFence"
	// ReasonStopping (False): the VM is to leave a drained host, or its assignment ends,
	// and its guest has not stopped yet. The message says when the cell stops waiting and
	// fences the epoch.
	ReasonStopping = "Stopping"
	// ReasonNoPlaceInCell (False): the VM is to leave a drained host, and no other host of
	// the cell takes it. The message says why. The VM runs on, and the cell tries again.
	ReasonNoPlaceInCell = "NoPlaceInCell"
	// ReasonWaitingForOfflineMove (False): no host could receive the running guest.
	// The cell looks for a place for an offline move. The VM runs on meanwhile.
	ReasonWaitingForOfflineMove = "WaitingForOfflineMove"
	// ReasonCentralUnavailable (False): the VM does not run, no healthy host of the cell
	// has room for it, and the cell cannot reach central, which would look for another
	// cell. The cell keeps the Machine, and starts it once a host has room.
	ReasonCentralUnavailable = "CentralUnavailable"
	// ReasonReleasing (False): the epoch has ended, and its host has not let go of
	// everything yet. The message says what is left, and what an operator can do.
	//
	// On Ready of an instance: the instance is being deleted or is already gone, and
	// nothing is started for it any more.
	ReasonReleasing = "Releasing"
	// ReasonWaitingForGrants (above, False): a volume or an interface the
	// Machine had has no Ready grant of the assignment. The message names it.
	// ReasonInUse (above, False): a backend has another holder of a volume or an
	// interface at an earlier epoch. The message names it, and the operator's way
	// out.
	// ReasonDelegationEnded (above, False): a backend has ended what it gave the
	// cell for the Machine, and central did not. An operator has the Machine start
	// anew, with a new range.
)

// ConditionIdentityConflict reports, on a CellIdentity, that central's record of the cell,
// or central itself, is not the one that this cell joined. The cell agent has then stopped.
const ConditionIdentityConflict = "IdentityConflict"

const (
	// ReasonIdentityConflict (True): the message says what differs.
	ReasonIdentityConflict = "IdentityConflict"
	// ReasonRegistered (False): central has this cell on record.
	ReasonRegistered = "Registered"
)

// CellAgentReflectedConditions are the conditions that the cell agent reports to central for an
// instance that holds a place (role Reservation), besides Delivered: whether it found a
// host, and whether that host is lost since.
var CellAgentReflectedConditions = []string{
	ConditionHostScheduled,
	ConditionRecoveryRequested,
}

// The conditions of a Host's inventory: the list of the VMs that its machine runtime has.
// The computelet writes them.
const (
	// ConditionInventoryComplete reports whether the inventory is current and complete.
	//
	// The reasons for False are RuntimeUnavailable (the machine runtime does not answer),
	// TooManyForeign (it has more foreign machines than the status can list), and the four
	// about the operation journal below.
	ConditionInventoryComplete = "InventoryComplete"
	// ConditionForeignMachines reports whether the machine runtime has a VM that ectobase
	// cannot explain: no entry of the host's allocation record belongs to it.
	ConditionForeignMachines = "ForeignMachines"
)

// The reasons why the operation journal of a host cannot be used. The journal is a file in
// which the host notes each call to its runtime before it makes it. Without it nobody
// knows what the host was doing when it stopped. So the host's allocation record is
// quarantined (JournalMissing) while one of these is reported.
const (
	// ReasonJournalUnreadable: the journal cannot be read, is damaged, or is an older
	// copy.
	ReasonJournalUnreadable = "JournalUnreadable"
	// ReasonJournalMissing: there is no journal, although the host should have one.
	ReasonJournalMissing = "JournalMissing"
	// ReasonJournalMismatch: the journal is not the one that belongs to this host.
	ReasonJournalMismatch = "JournalMismatch"
	// ReasonJournalUnwritable: the journal cannot be written.
	ReasonJournalUnwritable = "JournalUnwritable"
)

// JournalReasons are the InventoryComplete reasons a journal gives.
var JournalReasons = []string{ReasonJournalUnreadable, ReasonJournalMissing, ReasonJournalMismatch, ReasonJournalUnwritable}

// ConditionInterfacesReserved reports, on an instance with a host, whether each of its
// interfaces has a slot in the host's allocation record. It appears only once a slot was
// missing, and is then False with NoFit until one is free.
const ConditionInterfacesReserved = "InterfacesReserved"

// ReasonReservationVoided (HostScheduled False): the instance had a place on a Host that
// is gone. It is placed again.
const ReasonReservationVoided = "ReservationVoided"
