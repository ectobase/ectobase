// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "time"

const (
	// ConditionVolumesReady reports whether every volume of the Machine has its
	// VolumeAttachment at the current epoch.
	//
	// It is also False while the storage provider of a volume that is not Ready yet does
	// not run (NoProvider) or is not ready (ProviderUnavailable). If a volume has no
	// attachment at all, the reason says why, and that comes first.
	ConditionVolumesReady = "VolumesReady"
	// ReasonVolumesReady: every volume has its attachment.
	ReasonVolumesReady = "VolumesReady"
	// ReasonVolumeNotFound: a Volume the Machine names does not exist, or is being deleted
	// and the Machine does not have it.
	ReasonVolumeNotFound = "VolumeNotFound"
	// ReasonVolumeUIDMismatch: a Volume of the name that the Machine names exists, but has
	// another UID than the Machine expects (volumeUID). It is not attached. The message has
	// both UIDs. On DelegationReady and Recovery it keeps the Machine from its next epoch.
	ReasonVolumeUIDMismatch = "VolumeUIDMismatch"
	// ReasonVolumeInUse: another Machine holds a Volume the Machine names.
	ReasonVolumeInUse = "VolumeInUse"
	// ReasonVolumeReleasing: an earlier attachment under the same name is
	// still being released.
	ReasonVolumeReleasing = "VolumeReleasing"
	// ConditionNetworkReady is there only while it is False: an interface of the Machine's
	// current epoch has no usable network grant. The reason is the first that holds of
	// ClassNotFound, NoProvider, ProviderUnavailable, DelegationEnded, BindingConflict and
	// AttachmentNotPrepared.
	//
	// DelegationEnded: the network backend has ended the epochs that the interface has, for
	// example because central was restored from an old backup. The interface gets higher ones
	// if it is removed and added again, or with the next assignment, which an offline move
	// brings.
	ConditionNetworkReady = "NetworkReady"
	// ReasonClassNotFound: the NetworkAttachmentClass of an interface does not exist, and
	// the interface has no earlier grant to go by. No grant of the epoch is created or
	// changed until the class exists.
	ReasonClassNotFound = "ClassNotFound"
	// ReasonBindingConflict: the network backend refused the binding of a grant, because
	// the attachment is committed with another one.
	ReasonBindingConflict = "BindingConflict"
	// ReasonAttachmentNotPrepared: the network provider cannot prepare the attachment of an
	// interface yet. The message says what is in the way, such as another Machine that
	// still has the interface, or a migration of this one that was under way when the
	// interface was added. It goes on by itself once that is gone.
	ReasonAttachmentNotPrepared = "AttachmentNotPrepared"
	// ReasonNoProvider: a provider that the Machine needs does not run.
	//
	// On NetworkReady: nothing serves the plugin of an interface, or the interface's grant
	// belongs to an earlier registration of the plugin, or no NetworkPlugin of that name
	// is registered. In the last case no grant of the epoch is created until one is.
	//
	// On VolumesReady: nothing serves the VolumePool of a volume.
	ReasonNoProvider = "NoProvider"
	// ReasonProviderUnavailable (NetworkReady, VolumesReady): the provider of a grant
	// runs, but its backend is not ready, and the grant was not Ready before. A grant that
	// was Ready before is not affected.
	ReasonProviderUnavailable = "ProviderUnavailable"

	// ConditionHostScheduled is there only while it is False: the Machine's current epoch
	// has no host. Either no cell takes it, or no host of its cell does. Reason and
	// message are those of the assignment.
	//
	// Unschedulable: no cell takes it. The message says how many cells central looked at,
	// and what each lacks.
	//
	// ProviderIneligible: a provider is not ready, and the message names it. NoProvider: a
	// provider does not serve the cell. IntegrityIncident: a storage provider refuses a
	// volume because of an open integrity incident.
	ConditionHostScheduled = "HostScheduled"
	// ConditionInstanceReady is there only while it is not True: the VM of the Machine's
	// current epoch has not reached what it should do. Status, reason and message are
	// those of Ready on the assignment, which the host or the cell writes. The message
	// begins with the epoch that runs.
	ConditionInstanceReady = "InstanceReady"
	// ConditionVolumesAuthorized is there only while it is False: the provider of a volume
	// refuses the host that the VM is bound to. The reason is that of the volume's grant
	// (Authorized=False), and the message names the volume. VolumesReady does not change
	// with it.
	ConditionVolumesAuthorized = "VolumesAuthorized"
	// ConditionEvictionRequested is there only while it is True: a Machine whose
	// evictionStrategy is External is to leave its host or its cell, because an operator
	// drains it.
	//
	// Nothing happens to the Machine by itself. Its controller makes a replacement and
	// deletes it. The condition goes once the drain is taken back or the Machine runs
	// elsewhere.
	ConditionEvictionRequested = "EvictionRequested"
	// ReasonHostDrain: the host that runs the Machine is drained.
	ReasonHostDrain = "HostDrain"
	// ReasonCellDrain: the Machine's cell is drained (spec.lifecycle of the ComputeCell).
	ReasonCellDrain = "CellDrain"
	// ConditionNetworkChangePending is there only while it is True: an interface of the
	// Machine names another network or class than the one that the VM has. A VM keeps the
	// network that it started with: in its cell, whatever happens to its host, and when it
	// moves live to another cell.
	//
	// The new one comes with the next offline move, to its own cell too, or with a
	// recovery by central. If nothing of the Machine could run yet, it starts anew with the
	// new network by itself.
	ConditionNetworkChangePending = "NetworkChangePending"
	// ReasonOfflineMoveNeeded: the message names each interface, the network that the VM has
	// and the one that waits.
	ReasonOfflineMoveNeeded = "OfflineMoveNeeded"
	// ConditionLiveMigratable is there only while it is False: the VM cannot move live, and
	// the message says why: its class, a network, a volume or its host does not allow it,
	// or it has more volumes than the operator lets move live. If its host is drained, it
	// moves without its memory, if its class allows that.
	//
	// It is judged while the VM is Ready with all its volumes and interfaces, and stays as it
	// is meanwhile. A Machine whose evictionStrategy is External does not have it.
	ConditionLiveMigratable = "LiveMigratable"
	// ReasonLiveRefused (False): something does not allow a live move.
	ReasonLiveRefused = "LiveRefused"
)

const (
	// ConditionDelegationReady reports whether the Machine's current range of epochs is
	// delegated to its cell. While it is False, the Machine does not start, or central is
	// ending the delegation. The message names the volume or interface, and its provider.
	//
	// A volume or interface that is added later and cannot be delegated does not change
	// this condition. It is not added, and VolumesReady or NetworkReady says why.
	ConditionDelegationReady = "DelegationReady"
	// ReasonDelegated (True): every backend has the delegation on record.
	ReasonDelegated = "Delegated"
	// ReasonDelegationPreparing: a backend has not accepted the delegation yet. The
	// message says why, in the words of the grant's Delegated condition.
	ReasonDelegationPreparing = "DelegationPreparing"
	// ReasonDelegationRevoking: central ends the delegation, to move the Machine away from
	// its cell or to delete it, and a backend has not confirmed that yet.
	ReasonDelegationRevoking = "DelegationRevoking"
	// ReasonIntegrityIncident: a provider reports an open integrity incident: it is not
	// sure that it can keep an old writer out.
	ReasonIntegrityIncident = "IntegrityIncident"
	// ReasonEpochsExhausted: the epochs of the Machine or of a Volume leave no room for
	// another range of 1000.
	ReasonEpochsExhausted = "EpochsExhausted"

	// ConditionLocalEpochsAvailable is the condition of the same name on the current
	// assignment, unchanged: whether the cell still has epochs left in its range. It is
	// absent while the assignment does not show it.
	ConditionLocalEpochsAvailable = "LocalEpochsAvailable"
)

const (
	// FinalizerCellProtection holds a ComputeCell until its lifecycle is Retired and
	// nothing is left on it.
	FinalizerCellProtection = "compute.ectobase.dev/cell-protection"
	// CellNamespace holds the cells' heartbeat Leases.
	CellNamespace = "ectobase-cells"

	// ConditionRegistered reports whether a cell has joined under this ComputeCell: its
	// agent recorded the UID of its CellIdentity in status.registration. Central writes
	// it.
	ConditionRegistered = "Registered"
	// ConditionConnected reports whether the cell's agent renews the cell's heartbeat
	// Lease. Central writes it. A cell that is not Connected gets no new Machine, and its
	// VMs run on.
	ConditionConnected = "Connected"
	// ConditionHealthReported reports whether the cell's agent still sends new health
	// reports (status.health). Central writes it.
	ConditionHealthReported = "HealthReported"
	// ConditionSchedulingReady reports whether the cell can place a VM now: its scheduler
	// works, and at least one host is eligible. The cell's agent writes it. Central gives
	// a Machine only to a cell where it is True.
	ConditionSchedulingReady = "SchedulingReady"
	// ConditionExecutionHealthy reports whether every host in service is live and Ready. A
	// host that is lost or draining is not in service. The cell's agent writes it.
	ConditionExecutionHealthy = "ExecutionHealthy"
	// ConditionRecoveryControllerReady reports whether the cell's controller manager
	// works, which recovers and moves the VMs of the cell. The cell's agent writes it.
	ConditionRecoveryControllerReady = "RecoveryControllerReady"
	// ConditionDeliveryHealthy reports whether the cell takes everything that central
	// delivers. It is False while the cell refuses a delivery, because that would change
	// what is fixed once an instance has a host. The cell's agent writes it.
	ConditionDeliveryHealthy = "DeliveryHealthy"
	// ConditionRetired reports whether a cell with the lifecycle Retired is empty: no
	// instance and no grant names it, and no Fence still needs its word. Central writes
	// it. It is absent while the lifecycle is another one, unless the cell is being
	// deleted.
	ConditionRetired = "Retired"
	// ConditionTrusted reports whether every other connected cell has the CA of this cell,
	// and this cell has theirs. Live migrations between cells need that, and a cell gets
	// no Machine before. Central writes it.
	ConditionTrusted = "Trusted"

	// ReasonRegistered (Registered True): a cell has joined.
	ReasonRegistered = "Registered"
	// ReasonNotRegistered (Registered False): no cell has joined under this name yet.
	ReasonNotRegistered = "NotRegistered"
	// ReasonRevoked (Registered False): the cell is shut out by spec.revoked.
	ReasonRevoked = "Revoked"
	// ReasonHeartbeatFresh (Connected True): the cell's agent renews the heartbeat Lease.
	ReasonHeartbeatFresh = "HeartbeatFresh"
	// ReasonHeartbeatStale (Connected False): the heartbeat Lease has expired, or the
	// registered cell never renewed it.
	ReasonHeartbeatStale = "HeartbeatStale"
	// ReasonReporting (HealthReported True): new health reports arrive in time.
	ReasonReporting = "Reporting"
	// ReasonReportStale (HealthReported False): no new health report arrived within 100
	// seconds (--cell-health-deadline).
	ReasonReportStale = "ReportStale"
	// ReasonObserving (Connected, HealthReported Unknown): central's controller started a
	// moment ago, and has not seen the heartbeat or the health report change yet.
	ReasonObserving = "Observing"
	// ReasonNoReport (HealthReported False): the cell has never sent a health report.
	ReasonNoReport = "NoReport"
	// ReasonEmpty (Retired True): nothing is on the cell any more.
	ReasonEmpty = "Empty"
	// ReasonNotEmpty (Retired False): something is still on the cell. The message names
	// it.
	ReasonNotEmpty = "NotEmpty"
	// ReasonDeletionWaits (Retired False): the ComputeCell is being deleted, and that
	// waits until its lifecycle is Retired and it is empty.
	ReasonDeletionWaits = "DeletionWaits"
	// ReasonHeartbeatLost (Lost True): the cell's heartbeat Lease stayed expired for
	// longer than the grace period.
	ReasonHeartbeatLost = "HeartbeatLost"
	// ReasonTrusted (Trusted True): the CAs are where they have to be.
	ReasonTrusted = "Trusted"
	// ReasonNoEndpoint (Trusted False): the cell has not published its address and CA yet
	// (status.endpoint).
	ReasonNoEndpoint = "NoEndpoint"
	// ReasonTrustPending (Trusted False): other cells do not have the cell's CA yet, or it
	// does not have theirs. The message names who is behind.
	ReasonTrustPending = "TrustPending"

	// ReasonReady (SchedulingReady, RecoveryControllerReady True): the process has a
	// leader that makes progress. For SchedulingReady, at least one host is eligible too.
	ReasonReady = "Ready"
	// ReasonSchedulerUnavailable (SchedulingReady False): no cell scheduler is running as
	// the leader.
	ReasonSchedulerUnavailable = "SchedulerUnavailable"
	// ReasonSchedulerStalled (SchedulingReady False): a cell scheduler leads, but makes no
	// progress: its caches are not filled, or one of its passes hangs.
	ReasonSchedulerStalled = "SchedulerStalled"
	// ReasonNoEligibleHosts (SchedulingReady False): no host is eligible.
	ReasonNoEligibleHosts = "NoEligibleHosts"
	// ReasonControllerManagerUnavailable (RecoveryControllerReady False): no cell
	// controller manager is running as the leader.
	ReasonControllerManagerUnavailable = "ControllerManagerUnavailable"
	// ReasonControllerManagerStalled (RecoveryControllerReady False): a cell controller
	// manager leads, but makes no progress.
	ReasonControllerManagerStalled = "ControllerManagerStalled"
	// ReasonCellConfigurationMissing (SchedulingReady False, ExecutionHealthy Unknown):
	// the cell has no CellConfiguration. Without one it places nothing, and declares no
	// host lost.
	ReasonCellConfigurationMissing = "CellConfigurationMissing"
	// ReasonHostsHealthy (ExecutionHealthy True): every host in service is live and Ready.
	ReasonHostsHealthy = "HostsHealthy"
	// ReasonHostsUnhealthy (ExecutionHealthy False): a host in service is not live or not
	// Ready.
	ReasonHostsUnhealthy = "HostsUnhealthy"
	// ReasonNoHostInService (ExecutionHealthy False): no host is in service.
	ReasonNoHostInService = "NoHostInService"
	// ReasonInsufficientObservation (ExecutionHealthy, SchedulingReady,
	// RecoveryControllerReady Unknown): the cell's agent started a moment ago, and has
	// not watched the Leases of the hosts or processes for long enough yet.
	ReasonInsufficientObservation = "InsufficientObservation"
	// ReasonFrozenFieldChange (DeliveryHealthy False): central changed a field of an
	// instance that is fixed once the instance has a host, and the cell refuses that.
	ReasonFrozenFieldChange = "FrozenFieldChange"
	// ReasonDelivering (DeliveryHealthy True): the cell refuses nothing.
	ReasonDelivering = "Delivering"
	// ReasonRecomputing (DeliveryHealthy Unknown): the cell agent started a moment ago, and
	// does not know yet which deliveries the cell refuses.
	ReasonRecomputing = "Recomputing"

	// ConditionCredentialRenewal reports whether the cell agent renews its certificate for
	// central in time. It is for the operator and has no effect on placement.
	//
	// A cell agent whose certificate has expired cannot write any more. So the condition then
	// keeps the value it had last, and Connected turns False.
	ConditionCredentialRenewal = "CredentialRenewal"
	// ReasonRenewing (True): the certificate is valid, and the cell agent renews
	// it in time.
	ReasonRenewing = "Renewing"
	// ReasonRenewalFailing (False): the last attempt at a new certificate
	// failed.
	ReasonRenewalFailing = "RenewalFailing"
	// ReasonCredentialExpiring (False): under a tenth of the certificate's
	// lifetime is left. It should have been renewed before.
	ReasonCredentialExpiring = "CredentialExpiring"
	// ReasonCredentialExpired (False): the certificate has expired. The cell
	// has to join again.
	ReasonCredentialExpired = "CredentialExpired"
)

// CellLeaseName is a cell's heartbeat Lease in CellNamespace.
func CellLeaseName(cell string) string { return "cell-" + cell }

const (
	// CellLeaseDurationMax is the longest heartbeat Lease duration central
	// trusts by default (the controller manager's --cell-lease-duration-max):
	// a cell agent's --heartbeat-duration stays within it.
	CellLeaseDurationMax = 2 * time.Minute
	// CellHealthDeadline is how long a cell's health sequence may stand
	// still before HealthReported turns False, by default (the controller
	// manager's --cell-health-deadline): three report intervals of 30 s
	// plus the cell agent's 10 s of jitter. A cell agent's --health-interval plus
	// its --health-jitter stays below it.
	CellHealthDeadline = 100 * time.Second
)

// CellOwnedConditions are the ComputeCell conditions that the cell's agent writes. Every
// other condition is central's, and admission refuses a cell that writes one.
var CellOwnedConditions = []string{ConditionSchedulingReady, ConditionExecutionHealthy, ConditionRecoveryControllerReady, ConditionCredentialRenewal,
	ConditionDeliveryHealthy}
