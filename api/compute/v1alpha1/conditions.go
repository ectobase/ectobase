// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "time"

const (
	// ConditionVolumesReady reports whether every volumeRef volume of the
	// Machine has its VolumeAttachment at the current epoch. It is also False
	// while the storage provider of one that is not Ready yet does not run
	// (NoProvider) or is not ready (ProviderUnavailable); the reasons that a
	// volume has no attachment come first.
	ConditionVolumesReady = "VolumesReady"
	// ReasonVolumesReady: every volume has its attachment.
	ReasonVolumesReady = "VolumesReady"
	// ReasonVolumeNotFound: a Volume the Machine names does not exist, or is being deleted.
	ReasonVolumeNotFound = "VolumeNotFound"
	// ReasonVolumeInUse: another Machine holds a Volume the Machine names.
	ReasonVolumeInUse = "VolumeInUse"
	// ReasonVolumeReleasing: an earlier attachment under the same name is
	// still being released.
	ReasonVolumeReleasing = "VolumeReleasing"
	// ConditionNetworkReady reports, while it is False, that an interface of
	// the Machine's current epoch has no usable network grant; it is absent
	// otherwise. Its reasons, the first that holds wins: ClassNotFound,
	// NoProvider, ProviderUnavailable, BindingConflict.
	ConditionNetworkReady = "NetworkReady"
	// ReasonClassNotFound: an interface has no grant to copy (its first, or
	// its class changed) and its NetworkAttachmentClass does not exist. No
	// grant of the epoch is created or changed until the class exists.
	ReasonClassNotFound = "ClassNotFound"
	// ReasonBindingConflict: the network backend refused a grant's binding:
	// its attachment is committed with another one.
	ReasonBindingConflict = "BindingConflict"
	// ReasonNoProvider: a network grant of the Machine's current epoch has
	// no networkprovider serving its plugin, or belongs to an earlier
	// registration of it, or the plugin of an interface's class is not
	// registered (no NetworkPlugin of its name) and no grant of the epoch is
	// created until it is. On VolumesReady: a volume grant has no
	// volumeprovider serving its VolumePool.
	ReasonNoProvider = "NoProvider"
	// ReasonProviderUnavailable (NetworkReady, VolumesReady): the provider of
	// a grant of the current epoch runs, but its backend is not ready, and the
	// grant was not Ready before. One that was is not affected.
	ReasonProviderUnavailable = "ProviderUnavailable"

	// ConditionHostScheduled reports, while it is False, that no host takes the
	// Machine's current epoch: none of its cell, or there is no cell for it. It is
	// absent otherwise. Its reason and message are those of the epoch's instance,
	// unchanged. Before it has a cell they are of Scheduled=False: Unschedulable
	// says how many cells central looked at and what each lacks. In its cell they
	// are of HostScheduled=False: ProviderIneligible names the provider whose
	// readiness blocks it, and NoProvider, of a delegated Machine, the one that
	// does not serve its cell.
	ConditionHostScheduled = "HostScheduled"
	// ConditionInstanceReady reports, while it is not True, why the machine of
	// the Machine's current epoch has not reached what it should do; it is
	// absent otherwise, and while the epoch's instance says nothing of it. Its
	// status, reason and message are those of the instance (Ready), which its
	// host or cell writes; the message begins with the epoch that runs.
	ConditionInstanceReady = "InstanceReady"
	// ConditionVolumesAuthorized reports, while it is False, that the
	// provider of a volume of the Machine's current epoch refuses the host
	// it is bound to; it is absent otherwise. Its reason is that of the
	// grant (Authorized=False), and its message names the volume. It is
	// apart from VolumesReady, which a refusal does not change.
	ConditionVolumesAuthorized = "VolumesAuthorized"
)

const (
	// ConditionDelegationReady reports, on a Machine whose class asks for
	// local recovery (spec.recovery.delegated), whether its current epoch is
	// delegated to its cell; it is absent otherwise. While it is False the
	// Machine does not start, or a delegation is being ended; it never falls
	// back to recovery by central. The message names the volume or interface
	// and its provider.
	//
	// A volume or interface added later that cannot be delegated is not
	// added, and does not change this condition: VolumesReady or NetworkReady
	// is False with ReasonProviderDoesNotSupportDelegation.
	ConditionDelegationReady = "DelegationReady"
	// ReasonDelegated (True): every backend holds the delegation, and the
	// assignment is Active.
	ReasonDelegated = "Delegated"
	// ReasonDelegationPreparing: the assignment exists, and a backend has not
	// accepted its delegation yet; the message gives the grant's reason
	// (its Delegated condition).
	ReasonDelegationPreparing = "DelegationPreparing"
	// ReasonDelegationRevoking: central ends the delegation, to move the
	// Machine away from its cell or to delete it, and a backend has not
	// confirmed it yet.
	ReasonDelegationRevoking = "DelegationRevoking"
	// ReasonProviderDoesNotSupportDelegation: the provider of a persistent
	// volume or an interface does not advertise the delegation capability.
	// No instance is created until it does, or the Machine or its class
	// changes.
	ReasonProviderDoesNotSupportDelegation = "ProviderDoesNotSupportDelegation"
	// ReasonNoPersistentVolume: the Machine has no persistent volume, so
	// nothing would keep two executions of it apart.
	ReasonNoPersistentVolume = "NoPersistentVolume"
	// ReasonIntegrityIncident: a provider reports an open integrity incident.
	// (One that is not ready is ReasonProviderUnavailable, one that does not
	// run ReasonNoProvider.)
	ReasonIntegrityIncident = "IntegrityIncident"
	// ReasonEpochsExhausted: the Machine's or a Volume's epochs leave no room
	// for another range (MaxDelegatedMachineEpoch, MaxDelegatedVolumeEpoch).
	ReasonEpochsExhausted = "EpochsExhausted"

	// ConditionLocalEpochsAvailable is that of the current assignment (the
	// runtime API's), with its reason and message, unchanged; absent while
	// the current epoch is not delegated.
	ConditionLocalEpochsAvailable = "LocalEpochsAvailable"
)

const (
	// FinalizerCellProtection holds a ComputeCell until it is Retired and
	// empty (cell-controllers spec §3.6).
	FinalizerCellProtection = "compute.ectobase.dev/cell-protection"
	// CellNamespace holds the cells' principals and heartbeat Leases;
	// CellAgentNamespace the credential agents' ServiceAccounts.
	CellNamespace      = "ectobase-cells"
	CellAgentNamespace = "ectobase-cell-agents"

	// Conditions of a ComputeCell (spec §4), one writer each.
	ConditionRegistered              = "Registered"
	ConditionConnected               = "Connected"
	ConditionHealthReported          = "HealthReported"
	ConditionSchedulingReady         = "SchedulingReady"
	ConditionExecutionHealthy        = "ExecutionHealthy"
	ConditionRecoveryControllerReady = "RecoveryControllerReady"
	// ConditionDeliveryHealthy is False while the broker has a delivery the
	// cell refused outstanding: one that changes a bound copy's frozen
	// fields (cell allocation and fencing design §4.16, N5).
	ConditionDeliveryHealthy = "DeliveryHealthy"
	ConditionRetired         = "Retired"
	// ConditionTrusted: the cell's CA is with every other connected cell, and
	// it has theirs. Central's.
	ConditionTrusted = "Trusted"

	ReasonRegistered        = "Registered"
	ReasonNotRegistered     = "NotRegistered"
	ReasonPrincipalMismatch = "PrincipalMismatch"
	ReasonRevoked           = "Revoked"
	ReasonHeartbeatFresh    = "HeartbeatFresh"
	ReasonHeartbeatStale    = "HeartbeatStale"
	ReasonReporting         = "Reporting"
	ReasonReportStale       = "ReportStale"
	// ReasonObserving: since this controller started observing (a restart,
	// a leadership change) the heartbeat or health report has not been
	// seen to progress yet (Connected, HealthReported Unknown).
	ReasonObserving = "Observing"
	ReasonNoReport  = "NoReport"
	ReasonEmpty     = "Empty"
	ReasonNotEmpty  = "NotEmpty"
	// ReasonDeletionWaits (Retired False): the cell is being deleted, and
	// its deletion waits for lifecycle Retired and an empty cell.
	ReasonDeletionWaits = "DeletionWaits"
	// ReasonHeartbeatLost: a ComputeCell is Lost because its heartbeat
	// Lease stayed expired for the cell grace (plan A interim,
	// replaced by execution authority).
	ReasonHeartbeatLost = "HeartbeatLost"
	// Reasons of Trusted: ReasonTrusted (True); ReasonNoEndpoint (False), the cell
	// published no address and CA; ReasonTrustPending (False), other cells do not
	// have its CA yet, or it does not have theirs.
	ReasonTrusted      = "Trusted"
	ReasonNoEndpoint   = "NoEndpoint"
	ReasonTrustPending = "TrustPending"

	// Reasons of the broker-owned conditions (plan A D-A15, plan B D-B7).
	// ReasonReady (SchedulingReady, RecoveryControllerReady True): the
	// cell process is operational (its election and progress Leases are
	// live by the broker's observation) and, for SchedulingReady, at least
	// one host is eligible.
	ReasonReady = "Ready"
	// ReasonSchedulerUnavailable (SchedulingReady False): no cell scheduler
	// holds its election Lease live.
	ReasonSchedulerUnavailable = "SchedulerUnavailable"
	// ReasonSchedulerStalled (SchedulingReady False): a cell scheduler
	// leads, but its progress Lease is not renewed (caches unsynced, or a
	// reconcile in flight past its bound).
	ReasonSchedulerStalled = "SchedulerStalled"
	// ReasonNoEligibleHosts (SchedulingReady False): no host is eligible.
	ReasonNoEligibleHosts = "NoEligibleHosts"
	// ReasonControllerManagerUnavailable (RecoveryControllerReady False):
	// no cell controller manager holds its election Lease live.
	ReasonControllerManagerUnavailable = "ControllerManagerUnavailable"
	// ReasonControllerManagerStalled (RecoveryControllerReady False): a
	// cell controller manager leads, but its progress Lease is not renewed.
	ReasonControllerManagerStalled = "ControllerManagerStalled"
	// ReasonCellConfigurationMissing (SchedulingReady False,
	// ExecutionHealthy Unknown): the cell has no CellConfiguration, so it
	// binds nothing and declares no host Lost.
	ReasonCellConfigurationMissing = "CellConfigurationMissing"
	// ReasonHostsHealthy (ExecutionHealthy True): every in-service host is
	// live and Ready.
	ReasonHostsHealthy = "HostsHealthy"
	// ReasonHostsUnhealthy (ExecutionHealthy False): an in-service host is
	// not live or not Ready.
	ReasonHostsUnhealthy = "HostsUnhealthy"
	// ReasonNoHostInService (ExecutionHealthy False): no host is in service.
	ReasonNoHostInService = "NoHostInService"
	// ReasonInsufficientObservation (ExecutionHealthy, SchedulingReady,
	// RecoveryControllerReady Unknown): the broker has not observed its
	// hosts' Leases, or the cell process's Leases, for long enough yet.
	ReasonInsufficientObservation = "InsufficientObservation"
	// ReasonFrozenFieldChange (DeliveryHealthy False): central changed a
	// bound copy's allocation fields; the cell refuses the delivery.
	ReasonFrozenFieldChange = "FrozenFieldChange"
	// ReasonDelivering (DeliveryHealthy True): no refused delivery remains.
	ReasonDelivering = "Delivering"
	// ReasonRecomputing (DeliveryHealthy Unknown): a broker that started
	// leading has not reconciled every copy yet, so it does not know which
	// deliveries the cell refuses.
	ReasonRecomputing = "Recomputing"

	// ConditionCredentialRenewal is the broker's report of its central
	// credential (spec §12): informational, not a placement input. Once
	// the credential has expired the broker cannot write, so the last
	// RenewalFailing or CredentialExpiring stays (and Connected turns
	// False).
	ConditionCredentialRenewal = "CredentialRenewal"
	// ReasonRenewing (True): the credential agent renews the token.
	ReasonRenewing = "Renewing"
	// ReasonRenewalFailing (False): the agent's last attempt failed after
	// its last success.
	ReasonRenewalFailing = "RenewalFailing"
	// ReasonCredentialExpiring (False): under a quarter of the token's
	// lifetime is left.
	ReasonCredentialExpiring = "CredentialExpiring"
	// ReasonCredentialExpired (False): the token has expired.
	ReasonCredentialExpired = "CredentialExpired"
	// ReasonNoCredentialStatus (Unknown): the broker reads no status from
	// a credential agent.
	ReasonNoCredentialStatus = "NoCredentialStatus"
)

// CellLeaseName is a cell's heartbeat Lease in CellNamespace.
func CellLeaseName(cell string) string { return "cell-" + cell }

const (
	// CellLeaseDurationMax is the longest heartbeat Lease duration central
	// trusts by default (the controller manager's --cell-lease-duration-max):
	// a broker's --heartbeat-duration stays within it.
	CellLeaseDurationMax = 2 * time.Minute
	// CellHealthDeadline is how long a cell's health sequence may stand
	// still before HealthReported turns False, by default (the controller
	// manager's --cell-health-deadline): three report intervals of 30 s
	// plus the broker's 10 s of jitter. A broker's --health-interval plus
	// its --health-jitter stays below it.
	CellHealthDeadline = 100 * time.Second
)

// CellOwnedConditions are the ComputeCell conditions its cell's broker
// writes (spec §5.4: cell-owned conditions); every other condition has a
// central writer (the CellReconciler), and a cell principal may not touch
// it (the CellPrincipalWrites admission plugin).
var CellOwnedConditions = []string{ConditionSchedulingReady, ConditionExecutionHealthy, ConditionRecoveryControllerReady, ConditionCredentialRenewal,
	ConditionDeliveryHealthy}
