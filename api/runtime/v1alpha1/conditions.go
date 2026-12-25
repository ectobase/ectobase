// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

const (
	// ConditionScheduled reports whether the scheduler placed the instance on a cell.
	ConditionScheduled = "Scheduled"

	// ReasonScheduled: the instance was placed on a cell.
	ReasonScheduled = "Scheduled"
	// ReasonUnschedulable: no cell satisfies the instance's constraints.
	ReasonUnschedulable = "Unschedulable"

	// ConditionDelivered reports whether a broker delivered the instance to its cell.
	ConditionDelivered = "Delivered"
	// ReasonDelivered: the instance and its grants are in the cell.
	ReasonDelivered = "Delivered"

	// ConditionHostScheduled reports whether the host scheduler bound the
	// instance to a host of its cell.
	ConditionHostScheduled = "HostScheduled"
	// ReasonHostScheduled: the instance is bound to a host.
	ReasonHostScheduled = "HostScheduled"
	// ReasonNoFit: no live host of the instance's cell has room for its class.
	// For this, ReasonRejected and ReasonProviderIneligible its cell gives a delegated
	// Machine back to central, which places it anew.
	// On Ready, the computelet's: its host cannot fit the machine, and it released
	// everything it acquired for it; the host scheduler binds it elsewhere.
	ReasonNoFit = "NoFit"
	// ReasonRejected (HostScheduled False): no live host of the cell takes
	// the instance, and hosts of it rejected it for want of room
	// (runtime.ectobase.dev/rejected-hosts), which never take it at this
	// epoch: its Machine waits for capacity or the operator's recover.
	ReasonRejected = "Rejected"

	// ConditionReady reports, on an instance, whether its machine has reached
	// the desired power state; on a Host, whether its ERI endpoints passed
	// their probe and contract check; on a VolumeAttachment, whether its
	// volumeprovider published it; and on a NetworkAttachment, whether its
	// network provider prepared it, and committed it once it was bound.
	ConditionReady = "Ready"
	// ReasonReady: the machine's state matches its desired power, the host's
	// endpoints passed their checks, or the grant is published.
	ReasonReady = "Ready"
	// ReasonVolumeNotPlugged: the machine runs, and its guest lacks a volume
	// the instance names, which arrives with the next power cycle. Ready is
	// True; the machine does not migrate live meanwhile.
	ReasonVolumeNotPlugged = "VolumeNotPlugged"
	// ReasonPending: the machine has not reached its desired power state yet,
	// or the grant waits to be placed.
	ReasonPending = "Pending"
	// ReasonPaused: the machine's guest stands still since a live migration
	// from its host failed, until its host gets it to run again.
	ReasonPaused = "Paused"
	// ReasonWaitingForGrants: a grant copy the instance names is missing, not
	// Ready, or of another epoch.
	ReasonWaitingForGrants = "WaitingForGrants"
	// ReasonSuperseded: the host rejected the instance's epoch as stale or fenced.
	ReasonSuperseded = "Superseded"
	// ReasonConflict: the host holds a conflicting machine or attachment.
	ReasonConflict = "Conflict"
	// ReasonBindingConflict: the network backend refused to commit the grant
	// with its binding, as CONFLICT: the attachment is committed with another
	// one. Retried after the resync interval.
	ReasonBindingConflict = "BindingConflict"
	// ReasonInsufficientCapacity: the host cannot fit a device of the
	// instance's machine now; retried after the resync interval. A machine
	// the host cannot create, or stage a disk for, is rejected instead (NoFit).
	ReasonInsufficientCapacity = "InsufficientCapacity"
	// ReasonInvalid: the host rejected a request as invalid or unsupported, or
	// the computelet could not build one (e.g. a volume context that does not decode).
	ReasonInvalid = "Invalid"
	// ReasonUnsupported: the computelet does not act on instances of this role.
	ReasonUnsupported = "Unsupported"
	// ReasonEndpointsUnavailable: one of a host's ERI endpoints failed its
	// probe or contract check.
	ReasonEndpointsUnavailable = "EndpointsUnavailable"
	// ReasonTrustBehind: a host's live migrations do not have the CAs yet that the
	// other hosts of its cell have. Nothing new starts on it until they do.
	ReasonTrustBehind = "TrustBehind"
	// ReasonHostGenerationEnded: a host's present generation has ended. Nothing new
	// starts on the host until it has let go of everything, and has another one.
	ReasonHostGenerationEnded = "GenerationEnded"
	// ReasonVolumeDetachFailed: a volume removed from the instance could not be
	// hot-unplugged from its machine yet. Its grant copy, and with it the
	// Volume, stays held until it is.
	ReasonVolumeDetachFailed = "VolumeDetachFailed"
	// ReasonBootVolumeInUse: the instance's boot volume was removed or is being
	// released while its machine runs. A boot volume is never hot-unplugged:
	// its grant copy stays held until the machine is deleted.
	ReasonBootVolumeInUse = "BootVolumeInUse"

	// ConditionLost reports, on a Host, that the hostwatch declared it lost:
	// its Lease stayed expired longer than the host grace period. The hostwatch
	// clears it once the host said that it has returned (status.returnedFrom),
	// and once it has another generation if the lost one has ended.
	ConditionLost = "Lost"
	// ReasonLeaseExpired: the Lease was not renewed in time.
	ReasonLeaseExpired = "LeaseExpired"
	// ReasonHostReturned: the host was lost, and has returned (Lost=False).
	ReasonHostReturned = "HostReturned"

	// ConditionRecoveryRequested reports, on an instance, that its cell asks
	// central to recover it away from its epoch. The hostwatch sets it on a
	// cell copy whose host is lost, its computelet on one whose machine
	// terminated; the broker reflects it to central. While too many hosts of the
	// cell are lost, the hostwatch asks for nothing, and says so: False with
	// ReasonHostsLost.
	ConditionRecoveryRequested = "RecoveryRequested"
	// ReasonHostLost: the host the instance is bound to is lost.
	ReasonHostLost = "HostLost"
	// ReasonTerminated: the instance's machine terminated (its VM died) while
	// it should run, on a host that is alive. Its computelet sets it.
	ReasonTerminated = "Terminated"
	// ReasonBindingChanged: the host that runs the instance answered another
	// binding for one of its interfaces than the one it wrote at the epoch
	// (other bytes, NetworkPlugin.Attach); the network backend keeps the
	// first, so the Machine moves to a new epoch with new grants. Its
	// computelet sets it.
	ReasonBindingChanged = "BindingChanged"
	// ReasonMemoryDropped: a live migration's target does not go on with the
	// guest's memory, as its source ended without every write that the guest
	// was told is done in the volumes. The Machine starts again from them. Its
	// computelet sets it.
	ReasonMemoryDropped = "MemoryDropped"

	// ReasonAllocationMissing (Ready False): a gated operation is not made
	// (cell allocation and fencing design §4.8): the host's record of its
	// current incarnation holds no matching entry for the instance, or (for
	// an interface) no slot on its grant's plugin; or the record is missing
	// or another incarnation's.
	ReasonAllocationMissing = "AllocationMissing"
	// ReasonAllocationQuarantined (Ready False): a gated operation is not
	// made while the host's record is under an inventory quarantine or
	// restorePending. (HostScheduled False on an execution: no host takes it,
	// and the cell does not give its Machine back, until the restore of the
	// cell's etcd is over.)
	ReasonAllocationQuarantined = "AllocationQuarantined"
	// ReasonAuthorityUnavailable (Ready False on an instance copy,
	// HostScheduled False): a gated operation, or a reservation or binding,
	// is not made because the cell holds no valid execution authority
	// (CellIdentity status.authority: expired, never granted, or revoked
	// by central's loss of the cell). Nothing is rejected or released; it
	// is tried again.
	ReasonAuthorityUnavailable = "AuthorityUnavailable"
	// (Ready False for a gated operation that would add consumption on an
	// Overcommitted record is ReasonOvercommitted.)

	// ReasonAwaitingMigration: a migration target's machine waits to receive
	// its live migration.
	ReasonAwaitingMigration = "AwaitingMigration"
	// ReasonMigrationTarget (True): the grant is published as a live
	// migration's target.
	ReasonMigrationTarget = "MigrationTarget"

	// ConditionMigrationTargetReady reports, on a live migration's target,
	// whether its computelet holds it ready to receive and be promoted. The
	// computelet sets it True once PrepareMigration of the attempt the target
	// receives succeeded, and False when the target can no longer complete the
	// attempt ([af] §4.22.2): before central commits the epoch, the lifecycle
	// controller then rolls back on the source's outcome.
	ConditionMigrationTargetReady = "MigrationTargetReady"
	// ReasonTargetPrepared (True): the target is prepared to receive its
	// attempt.
	ReasonTargetPrepared = "TargetPrepared"
	// ReasonGuestReceived (True): the target's host has the whole guest of its
	// attempt, which stands still until it is promoted. Between two cells that move a
	// delegated Machine it is what lets the target's cell ask for the Machine.
	ReasonGuestReceived = "GuestReceived"
	// ReasonExecutionStateLost (False): the target's host reports the received
	// execution state lost (its VMM ended): it is never promoted.
	ReasonExecutionStateLost = "ExecutionStateLost"
	// ReasonLiveMigrationUnsupported (False): the target's host's
	// MachineRuntime lacks a capability the live-migration protocol needs
	// (design §4.24): its computelet refuses to prepare it, whatever its
	// Host's label said when it was placed.
	ReasonLiveMigrationUnsupported = "LiveMigrationUnsupported"

	// ConditionMigrationRequested reports, on an instance, that its cell asks
	// central to migrate it away from its host. The hostwatch sets it on a
	// cell copy while the host drains; the broker reflects it to central. On the
	// assignment of a delegated Machine the cell controller manager sets it, with
	// the reason NoPlaceInCell: central is to find it a place in another cell.
	ConditionMigrationRequested = "MigrationRequested"
	// ReasonDrain: the host the instance is bound to drains.
	ReasonDrain = "Drain"

	// ConditionPromoted reports, on a migration target turned Active, that its
	// computelet promoted its machine and interfaces.
	ConditionPromoted = "Promoted"
	// ReasonPromoted: every promote succeeded.
	ReasonPromoted = "Promoted"

	// ConditionDrained reports, on a draining Host, whether an instance is
	// still bound to it. The hostwatch sets it while spec.drain is set.
	ConditionDrained = "Drained"
	// ReasonDrained: no instance is bound to the host.
	ReasonDrained = "Drained"
	// ReasonDraining: instances are still bound to the host.
	ReasonDraining = "Draining"

	// ConditionNetworkPluginsReady reports, on a Host, whether every
	// configured network plugin socket passed its check. On an instance it
	// is set, False, only while the host holds an interface through a
	// network plugin it no longer serves: a running machine keeps such an
	// interface and stays Ready, and an interface being released stays held
	// until the plugin is back. It never flips the instance's Ready.
	ConditionNetworkPluginsReady = "NetworkPluginsReady"
	// ReasonNetworkPluginsReady: every socket passed.
	ReasonNetworkPluginsReady = "NetworkPluginsReady"
	// ReasonPluginUnavailable: on a Host, a plugin failed its check: its
	// entry stays, not ready; on an instance, a NIC's plugin is not on its host
	// (or shares no device kind with it), and nothing falls back to another.
	ReasonPluginUnavailable = "PluginUnavailable"
	// ReasonDuplicatePlugin: two sockets report one plugin name; both are
	// left out.
	ReasonDuplicatePlugin = "DuplicatePlugin"
	// ReasonPluginStateLost: on a Host, a plugin says that it has no such
	// attachment as one that it made since the host's last start. It stays held, as
	// the host may still have the device, until an operator acts.
	ReasonPluginStateLost = "PluginStateLost"
	// ConditionProviderAvailable reports, on a Pending NetworkAttachment or
	// VolumeAttachment while it is False, that no provider serves its plugin
	// or pool.
	ConditionProviderAvailable = "ProviderAvailable"
	// ReasonNoProvider: no live provider Lease names the grant's plugin or
	// pool (ProviderAvailable), or the plugin is not the registration a
	// NetworkAttachment pins in spec.pluginRef.uid (Ready). On HostScheduled: an
	// execution waits for such a grant in its cell (ProviderAvailable).
	ReasonNoProvider = "NoProvider"

	// ConditionVolumePluginsReady reports, on a Host, whether every volume
	// plugin socket passed its check and every volume driver is claimed by
	// one plugin. It never flips the Host's Ready. False with
	// PluginUnavailable, DuplicatePlugin, AmbiguousDriver or PluginStateLost.
	ConditionVolumePluginsReady = "VolumePluginsReady"
	// ReasonVolumePluginsReady: every socket passed, and no driver is
	// ambiguous.
	ReasonVolumePluginsReady = "VolumePluginsReady"
	// ReasonAmbiguousDriver: two plugins claim one volume driver, and no
	// volume is dispatched by it.
	ReasonAmbiguousDriver = "AmbiguousDriver"

	// ReasonProviderIneligible (HostScheduled False): no host takes the
	// instance, and a host that otherwise fits it is refused for a provider
	// the instance needs, by the provider's readiness report. The message
	// names the provider. ReasonRejected goes before it.
	ReasonProviderIneligible = "ProviderIneligible"

	// ReasonWaitingForAuthorization (Ready False, on an instance): its
	// machine is not started, because a volume grant copy carries no
	// authorization for its host incarnation yet.
	ReasonWaitingForAuthorization = "WaitingForAuthorization"
)

// ConditionAuthorized reports, on a VolumeAttachment with a
// status.hostBinding, whether its provider permits that binding (the ERI
// VolumeRuntime.AuthorizeHost); absent before the first answer. The
// volumeprovider writes it. It says nothing of Ready, and Ready nothing of
// it: a grant refused here stays published, and a live migration's handoff
// reads Ready only, so none of the reasons below is ever one of Ready's True
// reasons (Ready, MigrationTarget).
//
// While it is False, status.authorization is absent. A call without a
// definitive answer changes neither. Besides the reasons below, it is False
// with Superseded (the volume epoch is stale or fenced), Conflict (the
// provider holds the grant in another mode) and Invalid.
const (
	ConditionAuthorized = "Authorized"
	// ReasonAuthorized (True): status.authorization is the current
	// binding's.
	ReasonAuthorized = "Authorized"
	// ReasonHostNotAuthorized: a host-wide fence excludes the host
	// (HOST_NOT_AUTHORIZED).
	ReasonHostNotAuthorized = "HostNotAuthorized"
	// ReasonStaleHostIncarnation: the provider knows a later incarnation of
	// the host (STALE_HOST_INCARNATION).
	ReasonStaleHostIncarnation = "StaleHostIncarnation"
	// ReasonProviderNotReady: the refusal's cause is the provider's
	// readiness for the host (PROVIDER_NOT_READY).
	ReasonProviderNotReady = "ProviderNotReady"
	// ReasonIntegrityIncident: an open integrity incident covers the volume,
	// the host or the provider (INTEGRITY_INCIDENT). On Ready, of a
	// VolumeAttachment that was not Ready before: its provider refuses to
	// publish it for one. On HostScheduled: an execution waits for such a grant.
	ReasonIntegrityIncident = "IntegrityIncident"
	// ReasonStaleBindingRevision: the provider has a newer binding of the
	// grant on record (STALE_BINDING_REVISION).
	ReasonStaleBindingRevision = "StaleBindingRevision"
	// ReasonBindingRevisionConflict: the provider has the revision on record
	// for another host or intent (BINDING_REVISION_CONFLICT).
	ReasonBindingRevisionConflict = "BindingRevisionConflict"
	// ReasonPreviousBindingNotRevoked: the previous binding's credential is
	// not revoked, or its sessions are not excluded, yet
	// (PREVIOUS_BINDING_NOT_REVOKED); it is tried again.
	ReasonPreviousBindingNotRevoked = "PreviousBindingNotRevoked"
	// ReasonReleaseRequired: a host that had the volume before has not let go
	// of it yet (RELEASE_REQUIRED); the message says which. It goes once that
	// host's release statement came, or its holder is fenced. Also a reason of
	// Ready=False, of a grant being deleted.
	ReasonReleaseRequired = "ReleaseRequired"
	// ReasonReleaseUnsure: that host let go, but writes its guest was told are
	// done may be missing (RELEASE_UNSURE). Nothing lifts it but a Fence: whoever moves
	// the Machine makes it (FenceReasonReleaseUnsure), else an operator decides. Also a
	// reason of Ready=False, and of LocalRecovery=True: the cell cut such an epoch off.
	ReasonReleaseUnsure = "ReleaseUnsure"
)

// ConditionDelegated reports, on every grant of an assignment, whether its
// backend holds the delegation (the ERI Delegate). The provider library
// writes it: True once Delegate was answered, before Ready. The assignment becomes Active only once every one of its
// grants shows True. After that it is a report, and the assignment's phase is
// what counts.
//
// False with one of the reasons below, with ProviderNotReady, or with
// Superseded (an epoch at or below one the backend held or fenced), Conflict
// or Invalid. On an execution's grant the reasons of the ERI's refusals are
// Ready's.
const (
	ConditionDelegated = "Delegated"
	// ReasonDelegated (True): the backend holds the delegation.
	ReasonDelegated = "Delegated"
	// ReasonDelegationUnsupported: the provider's backend does not advertise
	// eri.ectobase.dev/delegation. Central creates no such grant; one seen
	// anyway was created before the backend changed.
	ReasonDelegationUnsupported = "ProviderDoesNotSupportDelegation"
	// ReasonDelegationEnded: the delegation was ended, for good
	// (DELEGATION_ENDED); never retried.
	ReasonDelegationEnded = "DelegationEnded"
	// ReasonNotDelegated: the backend has no record of a delegation
	// (NOT_DELEGATED); retried.
	ReasonNotDelegated = "NotDelegated"
	// ReasonDelegatedToAnother: another delegation is active at the backend
	// (DELEGATED_TO_ANOTHER); retried, as it may be revoked yet.
	ReasonDelegatedToAnother = "DelegatedToAnother"
	// ReasonInUse: an earlier holder of the subject is neither released nor
	// fenced (IN_USE); retried, as it may let go yet. A cell stays at its epoch
	// meanwhile, since the next one would meet the same holder. Also a reason of
	// LocalRecovery.
	ReasonInUse = "InUse"
	// ReasonDelegatedRangeExceeded: the epoch is above the range
	// (DELEGATED_RANGE_EXCEEDED); never retried.
	ReasonDelegatedRangeExceeded = "DelegatedRangeExceeded"
	// ReasonDelegatedRangeNotCovered: a Fence of central ends below the
	// delegation the backend holds (DELEGATED_RANGE_NOT_COVERED). It is the
	// start of the message of the Fence's Failed enforcer, which names the
	// range's end.
	ReasonDelegatedRangeNotCovered = "DelegatedRangeNotCovered"
)

// ConditionLocalEpochsAvailable reports, on an assignment, whether its cell
// can still move the Machine: epochs of the range are left. The cell's
// controller manager writes it with status.execution, the broker reflects it
// to central, and the instance controller to the Machine.
const (
	ConditionLocalEpochsAvailable = "LocalEpochsAvailable"
	// ReasonLocalEpochsAvailable (True): fewer than DelegatedEpochsLow epochs
	// of the range are used.
	ReasonLocalEpochsAvailable = "LocalEpochsAvailable"
	// ReasonLocalEpochsLow (True): DelegatedEpochsLow epochs are used. A move
	// central makes gives the Machine a new range.
	ReasonLocalEpochsLow = "LocalEpochsLow"
	// ReasonLocalEpochsUsedUp (False): the last epoch runs. The cell neither
	// recovers nor drains the Machine any more; central has to move it.
	ReasonLocalEpochsUsedUp = "LocalEpochsUsedUp"
)

// ConditionVolumesAuthorized reports, on an assignment and while it is False, that the
// provider of a volume of the epoch that runs refuses its host; it is absent otherwise.
// Reason and message are those of the Machine's condition of that name, which shows it:
// the grants of that epoch are the cell's, and central has none of them. The cell's
// controller manager writes it and the broker reflects it. Nothing is decided by it.
const ConditionVolumesAuthorized = "VolumesAuthorized"

// ConditionLocalRecovery says, on an assignment, why its cell has not moved
// the Machine yet although something asks for it. It is absent while there is
// nothing to say, and goes once the next execution exists. While the assignment ends,
// it is said only of a guest that is to stop first (ReasonStopping), and of a lost host
// that nobody cuts off: the brake holds, or the Machine's network cannot do it. It is True once the cell started the Machine again from its
// volumes although not every write may have arrived in them (ReasonReleaseUnsure,
// ReasonMemoryDropped), and stays so until the next epoch. The cell's controller manager
// writes it and the broker reflects it to central's assignment. Central tells by the reason what an operator's reschedule
// means, and whether the cell moves the Machine itself.
const (
	ConditionLocalRecovery = "LocalRecovery"
	// ReasonHostsLost (False): the Machine's host is lost, and with it more than
	// half of the cell's hosts, so the cell starts no new recovery: that looks more
	// like a fault of the cell's network than like the loss of so many hosts. Also a
	// reason of RecoveryRequested=False.
	ReasonHostsLost = "HostsLost"
	// ReasonHostFencingUnavailable (False): the Machine's host is lost, and a network of
	// it cannot cut off a lost host, which the class requires (hostFencing). So the
	// epoch goes on once the host is back, or on an operator's order in central.
	ReasonHostFencingUnavailable = "HostFencingUnavailable"
	// ReasonAwaitingOperator (False): the Machine is to leave a host that is drained,
	// and cannot go there by itself: it may only move live, which is refused, or its
	// guest stands still. The message says which.
	ReasonAwaitingOperator = "AwaitingOperator"
	// ReasonWaitingForFence (False): enforcers of the epoch's Fence have not
	// reported Enforced. The message names them.
	ReasonWaitingForFence = "WaitingForFence"
	// ReasonStopping (False): the Machine is to leave a host that is drained, or its
	// assignment ends, and its guest has not stopped yet. No time ends that wait.
	ReasonStopping = "Stopping"
	// ReasonNoPlaceInCell (False): the Machine is to leave a host that is drained,
	// and no other host of the cell takes it, for what the message says. Its guest
	// was not touched and runs on, and the cell tries again.
	ReasonNoPlaceInCell = "NoPlaceInCell"
	// ReasonReleasing (False): the epoch has ended for good, and its host has
	// not let go of everything yet. The message names what is left, and the
	// operator's way out.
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

// ConditionIdentityConflict reports, on a CellIdentity, that the broker
// found central's record of the cell, or the central endpoint, disagreeing
// with this identity and stopped synchronizing (cell-controllers spec §3.5).
const ConditionIdentityConflict = "IdentityConflict"

const (
	// ReasonIdentityConflict: IdentityConflict True; the message says what
	// differs.
	ReasonIdentityConflict = "IdentityConflict"
	// ReasonRegistered: IdentityConflict False; central records this cell.
	ReasonRegistered = "Registered"
)

// BrokerReflectedConditions are the cell copy's conditions the broker
// reflects to central: its host scheduler's and computelet's (Ready,
// Promoted, a migration target's MigrationTargetReady), and the
// hostwatch's requests to recover the instance from a lost host and to
// migrate it away from a draining one. A cell principal
// writes these (and Delivered) of a central instance, no other (the
// CellPrincipalWrites admission plugin).
var BrokerReflectedConditions = []string{
	ConditionHostScheduled,
	ConditionReady,
	ConditionRecoveryRequested,
	ConditionMigrationRequested,
	ConditionPromoted,
	ConditionMigrationTargetReady,
}

// The conditions of a Host's runtime inventory (cell allocation and fencing
// design §4.19), written by its computelet.
const (
	// ConditionInventoryComplete is True iff the session's inventory is
	// current and complete; False with RuntimeUnavailable, ListFailed,
	// JournalUnreadable, JournalMissing, JournalMismatch, JournalUnwritable,
	// Quiescing or TooManyForeign.
	ConditionInventoryComplete = "InventoryComplete"
	// ConditionForeignMachines is True iff the inventory lists a machine no
	// entry of the incarnation explains.
	ConditionForeignMachines = "ForeignMachines"
)

// The InventoryComplete reasons of a journal that is not verified and
// usable (design §4.19): what it would hold uncertain is unknown, so the
// host's record is quarantined JournalMissing while one is reported.
const (
	ReasonJournalUnreadable = "JournalUnreadable"
	ReasonJournalMissing    = "JournalMissing"
	ReasonJournalMismatch   = "JournalMismatch"
	ReasonJournalUnwritable = "JournalUnwritable"
)

// JournalReasons are the InventoryComplete reasons a journal gives.
var JournalReasons = []string{ReasonJournalUnreadable, ReasonJournalMissing, ReasonJournalMismatch, ReasonJournalUnwritable}

// ConditionInterfacesReserved reports, on a bound instance copy, whether
// every interface holds a NIC slot in its host's allocation record (cell
// allocation and fencing design §4.16); the cell scheduler writes it.
// False with NoFit while a slot is wanted and none is free.
const ConditionInterfacesReserved = "InterfacesReserved"

// ReasonReservationVoided (HostScheduled False): the instance's
// reservation on a host was voided, because that host's incarnation is
// gone (cell allocation and fencing design §4.14); it is placed again.
const ReasonReservationVoided = "ReservationVoided"
