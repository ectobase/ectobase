// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/controllers/instance"
)

// Request is what asks a Machine to migrate away from its current epoch.
type Request struct {
	Trigger computev1alpha1.MigrationTrigger
	// Mode is the mode asked for: Live, Offline or Auto, or an unknown value,
	// which ChooseMode blocks.
	Mode computev1alpha1.MigrationMode
	// Blocked, when set, says why the request cannot start: a manual
	// request whose annotations the apiserver would reject. The Machine is
	// Blocked with it; Mode is then unset.
	Blocked string
}

// Requested returns what asks m, at epoch N whose instance is inst (nil if
// none), to migrate, or nil (migration spec §2):
//  1. the annotation compute.ectobase.dev/migrate naming N: Manual, in the
//     mode compute.ectobase.dev/migrate-mode names (Auto without it)
//  2. the annotation compute.ectobase.dev/reschedule, as it was recorded for what
//     runs now (RescheduleAsked): Manual, Auto
//  3. inst's MigrationRequested, which its cell sets while its host drains:
//     Drain, Auto
//
// The apiserver rejects malformed migrate annotations; one met anyway is
// never ignored. A migrate annotation that names no epoch, or one naming N
// with an invalid mode, is a Manual request Blocked with the reason,
// which keeps a drain from starting under it too. An annotation naming
// another epoch means nothing, its mode included.
func Requested(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) *Request {
	if v, ok := m.Annotations[computev1alpha1.AnnotationMigrate]; ok {
		if err := computev1alpha1.InvalidAnnotations(map[string]string{computev1alpha1.AnnotationMigrate: v}); err != nil {
			return blockedRequest(err)
		}
	}
	if manualRequest(m) {
		if err := computev1alpha1.InvalidAnnotations(migrateAnnotations(m)); err != nil {
			return blockedRequest(err)
		}
		mode := computev1alpha1.MigrationMode(m.Annotations[computev1alpha1.AnnotationMigrateMode])
		if mode == "" {
			mode = computev1alpha1.MigrationModeAuto
		}
		return &Request{
			Trigger: computev1alpha1.MigrationTriggerManual,
			Mode:    mode,
		}
	}
	if RescheduleAsked(m, inst) {
		return &Request{Trigger: computev1alpha1.MigrationTriggerManual, Mode: computev1alpha1.MigrationModeAuto}
	}
	if drainRequest(m, inst) {
		return &Request{Trigger: computev1alpha1.MigrationTriggerDrain, Mode: computev1alpha1.MigrationModeAuto}
	}
	return nil
}

// blockedRequest is a Manual request whose annotations err rejects.
func blockedRequest(err error) *Request {
	return &Request{Trigger: computev1alpha1.MigrationTriggerManual, Blocked: "invalid migrate annotations: " + err.Error()}
}

// migrateAnnotations returns m's migrate annotations, leaving out the rest,
// recover's included: they do not ask for a migration.
func migrateAnnotations(m *computev1alpha1.Machine) map[string]string {
	out := map[string]string{}
	for _, key := range []string{computev1alpha1.AnnotationMigrate, computev1alpha1.AnnotationMigrateMode} {
		if v, ok := m.Annotations[key]; ok {
			out[key] = v
		}
	}
	return out
}

// StillRequested reports whether what started an attempt, trigger, still
// asks m, at its epoch whose instance is inst, to migrate. Its removal before
// the switchover cancels the attempt.
func StillRequested(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, trigger computev1alpha1.MigrationTrigger) bool {
	switch trigger {
	case computev1alpha1.MigrationTriggerManual:
		return manualRequest(m) || RescheduleAsked(m, inst)
	case computev1alpha1.MigrationTriggerDrain:
		return drainRequest(m, inst)
	default:
		return false
	}
}

// manualRequest reports whether m's migrate annotation names its epoch.
func manualRequest(m *computev1alpha1.Machine) bool {
	v, ok := m.Annotations[computev1alpha1.AnnotationMigrate]
	return ok && m.Status.Epoch > 0 && v == strconv.FormatInt(m.Status.Epoch, 10)
}

// drainRequest reports whether the cell of m's assignment inst asks for its migration. It
// does so only if it has no place itself: it moves the Machine off a host on its own. It
// asks for none with the evictionStrategy External, and what it said before that counts no more.
func drainRequest(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	if inst == nil || m.Spec.EvictionStrategy == computev1alpha1.EvictionStrategyExternal {
		return false
	}
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationRequested)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == runtimev1alpha1.ReasonNoPlaceInCell
}

// ModeAllowed reports whether inst's class allows mode: a class without a
// migration stanza allows Live and Offline, one with it the modes it lists.
func ModeAllowed(inst *runtimev1alpha1.MachineInstance, mode computev1alpha1.MigrationMode) bool {
	mig := inst.Spec.Class.Migration
	if mig == nil {
		return mode == computev1alpha1.MigrationModeLive || mode == computev1alpha1.MigrationModeOffline
	}
	return slices.Contains(mig.Modes, runtimev1alpha1.MigrationMode(mode))
}

// LiveEligibility lists every level that refuses a live migration from
// inst, whose grants at its epoch are nets and vols, in a fixed order, or
// none when Live is possible (cell allocation and fencing design §4.24;
// migration spec §2a). Policy and provider facts are both levels: each can
// only take live migration away.
//   - the class (ModeAllowed)
//   - each network grant: its pinned class policy (spec.liveMigration) and
//     its provider's fact (status.liveMigration) (network-plugins spec §4.4)
//   - each volume grant: status.liveMigration, which its provider sets to
//     the VolumeClass's policy AND the pool's writer handoff, with
//     status.liveMigrationRefusal saying which failed
//   - the number of its volumes, if maxVolumes, above 0, is less: each makes the guest
//     stand still longer. Those on their way in or out count
//   - the disks of the guest, as its host compares them with the instance's
//     (Ready with reason VolumeNotPlugged)
//   - its interfaces, in the same way (InterfacesPlugged False)
//   - the source host's live-migration capability, as the cell agent reflects
//     its label, which its computelet sets only for a runtime with the whole
//     protocol (live migration, durable cancellation, paused receive)
//   - the source host's migration group
func LiveEligibility(inst *runtimev1alpha1.MachineInstance, nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment, maxVolumes int) []string {
	var refused []string
	if !ModeAllowed(inst, computev1alpha1.MigrationModeLive) {
		refused = append(refused, fmt.Sprintf("class %s does not allow Live", inst.Spec.Class.Name))
	}
	for i := range nets {
		if !nets[i].Spec.LiveMigration {
			refused = append(refused, fmt.Sprintf("network attachment %s is of network class %s, which does not allow live migration", nets[i].Name, nets[i].Spec.ClassName))
		}
		if !nets[i].Status.LiveMigration {
			refused = append(refused, fmt.Sprintf("network attachment %s cannot be held from two hosts: its network provider does not support the transfer", nets[i].Name))
		}
	}
	for i := range vols {
		if !vols[i].Status.LiveMigration {
			refused = append(refused, volumeRefusal(&vols[i]))
		}
	}
	if maxVolumes > 0 && len(vols) > maxVolumes {
		refused = append(refused, fmt.Sprintf("the VM has %d volumes, and at most %d move live", len(vols), maxVolumes))
	}
	if lacks := lacksVolume(inst); lacks != nil {
		refused = append(refused, "the target would have a disk the guest lacks: "+lacks.Message)
	}
	if differ := interfacesDiffer(inst); differ != nil {
		refused = append(refused, "the target would not have the interfaces of the guest: "+differ.Message)
	}
	if !slices.Contains(inst.Status.HostCapabilities, runtimev1alpha1.HostCapabilityLiveMigration) {
		refused = append(refused, fmt.Sprintf("host %s does not support live migration: its MachineRuntime lacks %s, %s or %s, or the newest CAs of its cell",
			inst.Status.Host, capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive))
	}
	if inst.Status.HostMigrationGroup == "" {
		refused = append(refused, fmt.Sprintf("host %s reports no migration group", inst.Status.Host))
	}
	return refused
}

// volumeRefusal says why the volume grant va, which shows no liveMigration,
// cannot be held from two hosts, by its liveMigrationRefusal.
func volumeRefusal(va *runtimev1alpha1.VolumeAttachment) string {
	switch va.Status.LiveMigrationRefusal {
	case runtimev1alpha1.LiveMigrationRefusalProviderLacksWriterHandoff:
		return fmt.Sprintf("volume attachment %s: the storage provider of volume pool %s does not support writer handoff (%s); request Offline",
			va.Name, va.Labels[storagev1alpha1.LabelVolumePool], capability.VolumeWriterHandoff)
	case runtimev1alpha1.LiveMigrationRefusalClassDisallows:
		return fmt.Sprintf("volume attachment %s: its VolumeClass does not allow live migration", va.Name)
	case runtimev1alpha1.LiveMigrationRefusalPoolUnknown:
		return fmt.Sprintf("volume attachment %s: its volume pool is unknown, and so is its writer handoff (%s)", va.Name, capability.VolumeWriterHandoff)
	}
	return fmt.Sprintf("volume attachment %s cannot be held from two hosts", va.Name)
}

// LiveRefusal is LiveEligibility's levels, joined, or "" when Live is
// possible: what ChooseMode takes. A volume or an interface that came a moment ago may be on its
// way to the guest: its host says so, or has not answered inst's spec yet. A live move waits for
// it, wait from now at most (PlugLeft), and it refuses nothing until then. So it does for a guest
// that is to let go of an interface that was removed (DetachTime).
func LiveRefusal(inst *runtimev1alpha1.MachineInstance, nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment, maxVolumes int, now time.Time) (refusal string, wait time.Duration) {
	refused := LiveEligibility(inst, nets, vols, maxVolumes)
	ready := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
	unanswered := ready == nil || ready.ObservedGeneration != inst.Generation
	var passing []time.Duration // how long each refusal that may pass by itself is given
	if len(refused) == 0 && unanswered {
		passing = append(passing, PlugLeft(nets, vols, now))
	}
	if lacksVolume(inst) != nil {
		passing = append(passing, PlugLeft(nil, vols, now))
	}
	if differ := interfacesDiffer(inst); differ != nil && differ.Reason == runtimev1alpha1.ReasonInterfaceStillPlugged {
		passing = append(passing, detachLeft(nets, now))
	} else if differ != nil {
		passing = append(passing, PlugLeft(nets, nil, now))
	}
	if len(passing) > 0 && len(refused) <= len(passing) && slices.Min(passing) > 0 {
		return "", slices.Min(passing)
	}
	return strings.Join(refused, "; "), 0
}

// interfacesDiffer is the word of inst's host, or of its cell, that the guest has other
// interfaces than inst, nil if there is none.
func interfacesDiffer(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionInterfacesPlugged); c != nil && c.Status != metav1.ConditionTrue {
		return c
	}
	return nil
}

// detachLeft is how long from now the guest may take to let go of those of nets that its
// Machine gave up: until DetachTime after the last one was.
func detachLeft(nets []runtimev1alpha1.NetworkAttachment, now time.Time) time.Duration {
	var left time.Duration
	for i := range nets {
		if at := nets[i].DeletionTimestamp; !at.IsZero() {
			left = max(left, at.Add(DetachTime).Sub(now))
		}
	}
	return left
}

// LiveMigratable is the condition of the Machine m that says why its VM, of the assignment a
// with grants, cannot move live: nil if it can, or if nobody would move it.
//
// Only a VM that has all it was given is judged: until then the facts are not all there, and
// m keeps what it says. So a Volume that comes or goes does not make it change twice. The
// Machine's status.volumes says it if the guest lacks one.
func LiveMigratable(m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, grants []client.Object, maxVolumes int) *metav1.Condition {
	if m.Spec.EvictionStrategy == computev1alpha1.EvictionStrategyExternal {
		return nil
	}
	var nets []runtimev1alpha1.NetworkAttachment
	var vols []runtimev1alpha1.VolumeAttachment
	settled := meta.IsStatusConditionTrue(a.Status.Conditions, runtimev1alpha1.ConditionReady) && lacksVolume(a) == nil && instance.Undelegated(a, grants) == ""
	for _, g := range grants {
		settled = settled && g.GetDeletionTimestamp().IsZero() && meta.IsStatusConditionTrue(instance.GrantConditions(g), runtimev1alpha1.ConditionReady)
		switch g := g.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			nets = append(nets, *g)
		case *runtimev1alpha1.VolumeAttachment:
			vols = append(vols, *g)
		}
	}
	if !settled {
		return meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionLiveMigratable).DeepCopy()
	}
	refused := LiveEligibility(a, nets, vols, maxVolumes)
	if len(refused) == 0 {
		return nil
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionLiveMigratable, Status: metav1.ConditionFalse,
		Reason: computev1alpha1.ReasonLiveRefused, Message: strings.Join(refused, "; ")}
}

// PlugTime is within what a guest that runs gets a volume or an interface, from when its VM got
// it. A live move waits no longer, and the Machine then moves without the guest's memory: that only
// takes longer.
const PlugTime = time.Minute

// PlugLeft is how much of PlugTime is left at now for the newest of the grants nets and vols, 0
// for none.
func PlugLeft(nets []runtimev1alpha1.NetworkAttachment, vols []runtimev1alpha1.VolumeAttachment, now time.Time) time.Duration {
	left := time.Duration(0)
	add := func(m *metav1.ObjectMeta) {
		if m.DeletionTimestamp.IsZero() {
			left = max(left, m.CreationTimestamp.Add(PlugTime).Sub(now))
		}
	}
	for i := range nets {
		add(&nets[i].ObjectMeta)
	}
	for i := range vols {
		add(&vols[i].ObjectMeta)
	}
	return min(left, PlugTime)
}

// lacksVolume is the word of inst's host that the guest does not have every volume, nil if it
// has.
func lacksVolume(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady); c != nil && c.Reason == runtimev1alpha1.ReasonVolumeNotPlugged {
		return c
	}
	return nil
}

// StoppedMessage is why a stopped Machine is Blocked when Live is asked for.
const StoppedMessage = "the machine is stopped; live migration needs a running machine"

// PausedMessage is why nothing but Offline, asked for by the operator, starts
// for a Machine whose guest stands still.
const PausedMessage = "the machine's guest stands still since a live migration failed: it can migrate again once its host got it to run; migrate-mode Offline powers it off and moves it"

// Stopped reports whether m, whose current epoch's instance is inst, is
// stopped (terminated-recovery spec §4): the Machine or its instance is
// powered off, or the instance reports Stopped, or Terminated (its VM died:
// it never runs again on its host). A stopped Machine has nothing
// to migrate live: Auto moves it offline, and Live is Blocked.
func Stopped(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) bool {
	return m.Spec.Power == computev1alpha1.PowerOff || inst.Spec.Power == runtimev1alpha1.PowerOff ||
		inst.Status.State == runtimev1alpha1.InstanceStateStopped || inst.Status.State == runtimev1alpha1.InstanceStateTerminated
}

// ChooseMode is the mode table (migration spec §2a): the mode an attempt
// requested in requested starts in, and, when Auto goes Offline, why
// (offlineReason, see MachineMigrationStatus.OfflineReason); or "" and why it
// is Blocked. liveRefusal is LiveRefusal's answer, offline whether the class
// allows Offline, fallBack why earlier live attempts from this epoch make
// Auto go Offline, "" if they do not (see FallsBack), and stopped whether the
// Machine is stopped (see Stopped): Live is then Blocked with StoppedMessage,
// and Auto goes Offline up front (terminated-recovery spec §4).
func ChooseMode(requested computev1alpha1.MigrationMode, liveRefusal string, offline bool, fallBack string, stopped bool) (mode computev1alpha1.MigrationMode, offlineReason, blocked string) {
	if stopped {
		liveRefusal = StoppedMessage
	}
	switch requested {
	case computev1alpha1.MigrationModeLive:
		if stopped {
			return "", "", StoppedMessage
		}
		if liveRefusal != "" {
			return "", "", "Live was asked for, but " + liveRefusal
		}
		return computev1alpha1.MigrationModeLive, "", ""
	case computev1alpha1.MigrationModeOffline:
		if !offline {
			return "", "", "Offline was asked for, but the class does not allow Offline"
		}
		return computev1alpha1.MigrationModeOffline, "", ""
	case computev1alpha1.MigrationModeAuto:
		if liveRefusal == "" && fallBack == "" {
			return computev1alpha1.MigrationModeLive, "", ""
		}
		why := cmp.Or(liveRefusal, fallBack)
		if !offline {
			return "", "", why + ", and the class does not allow Offline"
		}
		if !stopped && liveRefusal != "" {
			why = "live refused: " + liveRefusal
		}
		return computev1alpha1.MigrationModeOffline, why, ""
	default:
		return "", "", fmt.Sprintf("unknown migration mode %q", requested)
	}
}

// FallsBack says why an Auto attempt of a Machine at epoch goes Offline
// after its earlier live attempts from that epoch, or "" if it does not. It
// does if one was rolled back as no compatible target became Ready in time, or
// if Migrate failed on two.
// If the class does not allow Offline (offline), the want of a target never ends the search: a
// host that fits may still come (see retryAt).
func FallsBack(st *computev1alpha1.MachineMigrationStatus, epoch int64, offline bool) string {
	if st == nil || st.SourceEpoch != epoch || st.LiveAttempts < 2 && (!offline || !st.TargetTimedOut) {
		return ""
	}
	return EarlierFailed(st.Message)
}

// EarlierFailed is why a Machine does not move live again. answer is why the last attempt failed,
// often in the words of the source's machine runtime, or "" if that is not known any more.
func EarlierFailed(answer string) string {
	const failed = "an earlier live attempt from this epoch failed"
	if answer == "" {
		return failed
	}
	return fmt.Sprintf("%s: %.1000s", failed, answer)
}

// NextEpoch is the epoch m moves to next, by a migration or by recovery:
// above its epoch, above every epoch an attempt ever took, so a burned target
// epoch, which its hosts tombstoned, is never handed out again, and above the
// last range delegated to a cell.
func NextEpoch(m *computev1alpha1.Machine) int64 { return instance.NextEpoch(m) }

// epochRange is the status.delegatedUpToEpoch that goes with m's status.epoch
// being epoch, 0 to leave it out. Validation has the last word on the limit, which eligibility checked.
func epochRange(m *computev1alpha1.Machine, epoch int64) int64 {
	if epoch != m.Status.Epoch {
		return epoch + runtimev1alpha1.DelegatedEpochs
	}
	return m.Status.DelegatedUpToEpoch
}

// Start returns the status.migration of an attempt that starts at now from
// m's epoch, in sourceCell on sourceHost, in mode (Auto went Offline for offlineReason, if
// set), for req: it targets NextEpoch, which becomes its last attempt, and
// starts Preparing, as a place for the target comes first, whatever the mode. A
// Live one has a freshly minted attempt id. The counters of earlier attempts carry over while they count from the same epoch.
func Start(m *computev1alpha1.Machine, req Request, mode computev1alpha1.MigrationMode, offlineReason, sourceCell, sourceHost string, now metav1.Time) *computev1alpha1.MachineMigrationStatus {
	target := NextEpoch(m)
	st := &computev1alpha1.MachineMigrationStatus{
		TargetEpoch:      target,
		LastAttemptEpoch: target,
		Phase:            computev1alpha1.MigrationPhasePreparing,
		Mode:             mode,
		OfflineReason:    offlineReason,
		Trigger:          req.Trigger,
		SourceCell:       sourceCell,
		SourceHost:       sourceHost,
		StartTime:        &now,
		SourceEpoch:      m.Status.Epoch,
	}
	if mode == computev1alpha1.MigrationModeLive {
		// The range that it prepares for the other cell (instance.PreparedEpoch) is
		// never used again either, whatever becomes of the attempt.
		st.LastAttemptEpoch = target + 1 + runtimev1alpha1.DelegatedEpochs
		// The attempt's id, never reused ([af] §4.22.1).
		st.AttemptID = string(uuid.NewUUID())
	}
	if prev := m.Status.Migration; prev != nil && prev.SourceEpoch == m.Status.Epoch {
		st.LiveAttempts, st.TargetTimedOut, st.Unplaced = prev.LiveAttempts, prev.TargetTimedOut, prev.Unplaced.DeepCopy()
	}
	return st
}

// End returns st ended at now: the attempt's own fields cleared, what later
// attempts need kept. After a live attempt that failed that is also why (FallsBack).
func End(st *computev1alpha1.MachineMigrationStatus, now metav1.Time) *computev1alpha1.MachineMigrationStatus {
	message := ""
	if st.Mode == computev1alpha1.MigrationModeLive && (st.LiveAttempts > 0 || st.TargetTimedOut) {
		message = st.Message
	}
	return &computev1alpha1.MachineMigrationStatus{
		Message:          message,
		LastAttemptEpoch: st.LastAttemptEpoch,
		SourceEpoch:      st.SourceEpoch,
		LiveAttempts:     st.LiveAttempts,
		TargetTimedOut:   st.TargetTimedOut,
		Unplaced:         st.Unplaced.DeepCopy(),
		EndTime:          &now,
	}
}

// Cause is why an attempt rolls back.
type Cause struct {
	Message string
	// MigrateFailed counts the attempt in liveAttempts: Migrate reported
	// Failed, or the attempt timed out while migrating.
	MigrateFailed bool
	// TargetTimedOut: no target became Ready within the prepare timeout, the
	// attempts before that found no place for one included (see Unplaced).
	TargetTimedOut bool
	// Unplaced: a scheduler found no place for the target.
	Unplaced bool
	// Cell is the target's cell, "" while it has none.
	Cell string
}

// Attempt is what the lifecycle controller knows of an attempt in progress that
// has neither switched over nor released its source. An offline one hands
// nothing over: it has no endpoint, no attempt id and no report of the source.
type Attempt struct {
	Phase computev1alpha1.MigrationPhase
	Mode  computev1alpha1.MigrationMode
	// Requested: what started the attempt still asks for it.
	Requested bool
	// SourceRecovery is the source epoch's recovery trigger, "" if none.
	SourceRecovery Ending
	// TargetLost says why the target is lost (see TargetLost), "" if it is not.
	TargetLost string
	// TargetAway says that the cell which holds a place for an offline attempt cannot
	// be reached, "" if it can. Its word that the place is there may be old, so the
	// source is not given up for it.
	TargetAway string
	// TargetRefused says why the target refuses the attempt (see
	// TargetRefusal), "" if it does not: its computelet reports
	// MigrationTargetReady=False ([af] §4.8, §4.22.2).
	TargetRefused string
	// TargetUnplaced is the target's HostScheduled=False message (see
	// TargetUnplaced), "" while it is placed or has none: a prepare timeout
	// says why no target became Ready.
	TargetUnplaced string
	// TargetNoFit is why nothing takes the target, as a scheduler says it (see
	// TargetNoFit), "" while none does.
	TargetNoFit string
	// UnplacedSince is when the first of the attempts that found no place
	// started, zero without one before this.
	UnplacedSince time.Time
	// Endpoint is the endpoint the target reports now, "" until it is
	// prepared (or once its report is gone).
	Endpoint string
	// HandedOff is the endpoint the source was handed (its
	// spec.migration.targetEndpoint), "" before the hand-off.
	HandedOff string
	// AttemptID is the attempt's id: the source's reports count only for it.
	AttemptID string
	// Source is the migration the source reports, nil if none.
	Source *runtimev1alpha1.InstanceMigrationStatus
	// Started is the attempt's startTime, Now the time of the pass.
	Started, Now                                   time.Time
	NoFitTimeout, PrepareTimeout, MigrationTimeout time.Duration
}

// SourceSucceeded reports whether the source reports its migration to a's
// endpoint Succeeded (see migratesTo).
func (a Attempt) SourceSucceeded() bool {
	return a.sourceReports(runtimev1alpha1.InstanceMigrationSucceeded)
}

// migratesTo is the endpoint the source's report must name to be about a:
// once a is past Preparing, the endpoint it was handed, which the target
// may no longer report; before, or while the cache does not show the
// hand-off yet, the target's.
func (a Attempt) migratesTo() string {
	if a.Phase != computev1alpha1.MigrationPhasePreparing && a.HandedOff != "" {
		return a.HandedOff
	}
	return a.Endpoint
}

// sourceReports reports whether the source reports phase for a: for its
// attempt id and endpoint (see migratesTo). A report of another attempt says
// nothing about a.
func (a Attempt) sourceReports(phase runtimev1alpha1.InstanceMigrationPhase) bool {
	to := a.migratesTo()
	return to != "" && a.AttemptID != "" && a.Source != nil && a.Source.AttemptID == a.AttemptID &&
		a.Source.TargetEndpoint == to && a.Source.Phase == phase
}

// NeverHandedOver reports whether the source's report r is positive evidence
// that its attempt never handed the Machine over, and never will ([af]
// §4.22.1): a durable Cancelled, or a durable Failed before the transfer
// started. A Failed whose transfer may have started, or a Cancelled the host
// does not hold durably, is no evidence.
func NeverHandedOver(r *runtimev1alpha1.InstanceMigrationStatus) bool {
	switch {
	case r == nil || !r.Durable:
		return false
	case r.Phase == runtimev1alpha1.InstanceMigrationCancelled:
		return true
	case r.Phase == runtimev1alpha1.InstanceMigrationFailed:
		return !r.TransferStarted
	}
	return false
}

// preparing reports whether a waits for its target: Preparing, and no
// endpoint reported, which only a live one gets. Only then does the prepare timeout apply; a target
// whose report goes later leaves a to the migration timeout.
func (a Attempt) preparing() bool {
	return a.Phase == computev1alpha1.MigrationPhasePreparing && a.Endpoint == ""
}

// Deadline is when a's next timeout falls: while it waits for its target, the
// one that ends the wait for a place, as long as that has not passed, then the
// prepare timeout (or the migration timeout, should it be shorter); the
// migration timeout otherwise.
func (a Attempt) Deadline() time.Time {
	if a.preparing() {
		if at := a.Started.Add(a.NoFitTimeout); a.NoFitTimeout < a.PrepareTimeout && a.Now.Before(at) {
			return at
		}
		return a.Started.Add(min(a.PrepareTimeout, a.MigrationTimeout))
	}
	return a.Started.Add(a.MigrationTimeout)
}

// RollbackCause returns why a rolls back (migration spec §3.8), or false
// while it goes on. In order: the source epoch's recovery,
// the target lost, or its cell out of reach (offline), the target refusing the attempt (TargetRefused: no
// hand-off while it holds), the trigger gone (cancel), a cell hint that names no
// cell, Migrate Failed or Cancelled
// (only on positive evidence, see NeverHandedOver), no place for the target, the
// prepare timeout, the migration timeout. That last one is a live attempt's: an
// offline one whose guest does not stop in time goes on (StopOverdue). A source that reports its
// transfer Succeeded is never rolled back: the switchover follows.
func RollbackCause(a Attempt) (Cause, bool) {
	if a.SourceSucceeded() {
		return Cause{}, false
	}
	switch {
	case a.SourceRecovery != "":
		return Cause{Message: fmt.Sprintf("the source epoch is being recovered (%s)", a.SourceRecovery)}, true
	case a.TargetLost != "":
		return Cause{Message: a.TargetLost}, true
	case a.TargetAway != "":
		return Cause{Message: a.TargetAway}, true
	case a.TargetRefused != "":
		return Cause{Message: a.TargetRefused}, true
	case !a.Requested:
		return Cause{Message: "cancelled: nothing asks for the migration any more"}, true
	case a.sourceReports(runtimev1alpha1.InstanceMigrationFailed) && NeverHandedOver(a.Source):
		return Cause{Message: "Migrate failed: " + a.Source.Message, MigrateFailed: true}, true
	case a.sourceReports(runtimev1alpha1.InstanceMigrationCancelled) && NeverHandedOver(a.Source):
		return Cause{Message: "Migrate was cancelled: " + a.Source.Message}, true
	}
	elapsed := a.Now.Sub(a.Started)
	if a.preparing() && a.TargetNoFit != "" && elapsed >= a.NoFitTimeout {
		since := a.UnplacedSince
		if since.IsZero() {
			since = a.Started
		}
		return Cause{Message: "no place for the target: " + a.TargetNoFit, Unplaced: true,
			TargetTimedOut: a.Now.Sub(since) >= a.PrepareTimeout}, true
	}
	if a.preparing() && elapsed >= a.PrepareTimeout {
		msg := fmt.Sprintf("no compatible target became Ready within %s", a.PrepareTimeout)
		if a.TargetUnplaced != "" {
			msg += ": " + a.TargetUnplaced
		}
		return Cause{Message: msg, TargetTimedOut: true}, true
	}
	if a.Mode != computev1alpha1.MigrationModeOffline && elapsed >= a.MigrationTimeout {
		return Cause{Message: fmt.Sprintf("the migration did not finish within %s", a.MigrationTimeout),
			MigrateFailed: a.Phase == computev1alpha1.MigrationPhaseMigrating}, true
	}
	return Cause{}, false
}

// TargetLost says why a target, whose ComputeCell is cell (nil if
// unplaced or unknown), is lost, or returns "": its cell says that its
// host is lost (HostLost), or its cell is Lost.
func TargetLost(target *runtimev1alpha1.MachineInstance, cell *computev1alpha1.ComputeCell) string {
	if target == nil {
		return ""
	}
	if HostLost(target) {
		return fmt.Sprintf("the target's host %s is lost", target.Status.Host)
	}
	if cell != nil && meta.IsStatusConditionTrue(cell.Status.Conditions, computev1alpha1.ConditionLost) {
		return fmt.Sprintf("the target's cell %s is lost", cell.Name)
	}
	return ""
}

// TargetAway says that the cell of an offline attempt's target, cell, is
// disconnected, or returns "".
func TargetAway(cell *computev1alpha1.ComputeCell) string {
	if cell == nil || !meta.IsStatusConditionFalse(cell.Status.Conditions, computev1alpha1.ConditionConnected) {
		return ""
	}
	return fmt.Sprintf("the target's cell %s is disconnected", cell.Name)
}

// SourceNotTrusted says why no guest leaves the cell live now: it is not connected, or not
// Trusted, so the hosts of the other cells may not have its CA yet, or its hosts not
// theirs. "" if one may, or if the cell is gone, which other checks see. It is a reason to
// wait and none to refuse: Auto would then stop a guest that could move live soon.
func SourceNotTrusted(cell *computev1alpha1.ComputeCell) string {
	if cell == nil {
		return ""
	}
	for _, t := range []string{computev1alpha1.ConditionConnected, computev1alpha1.ConditionTrusted} {
		if c := meta.FindStatusCondition(cell.Status.Conditions, t); c == nil || c.Status != metav1.ConditionTrue {
			why := fmt.Sprintf("its cell %s is not %s", cell.Name, t)
			if c != nil && c.Message != "" {
				why += ": " + c.Message
			}
			return why
		}
	}
	return ""
}

// Endpoint returns the endpoint a live target reports, "" until it is
// prepared.
func Endpoint(target *runtimev1alpha1.MachineInstance) string {
	if target == nil || target.Status.Migration == nil {
		return ""
	}
	return target.Status.Migration.Endpoint
}

// DrainBusy counts the Machines among machines, self left out, that leave a
// draining host of cell in an attempt in progress. Hosts of a cell that drain at
// once share its limit.
func DrainBusy(machines []computev1alpha1.Machine, cell string, self types.UID) int {
	busy := 0
	for i := range machines {
		st := machines[i].Status.Migration
		if machines[i].UID != self && computev1alpha1.MigrationActive(st) && st.Trigger == computev1alpha1.MigrationTriggerDrain && st.SourceCell == cell {
			busy++
		}
	}
	return busy
}

// drainStartTTL bounds how long a drain start the cache does not show is
// counted: the cache shows a status write long before.
const drainStartTTL = time.Minute

// lookedBefore reports whether another one of machines asks for a turn to leave a
// draining host of cell too, and looked for a place longer ago than m, or never: its last
// attempt ended before m's. The order is that of status.migration.endTime, so it outlives
// the controller, and no two let each other go first. Who asks is not in the objects: a
// Queued condition stays on a Machine that something else keeps now. asks says it, and
// what asked more than asksFor ago is dropped.
func lookedBefore(asks map[types.UID]drainStart, machines []computev1alpha1.Machine, cell string, m *computev1alpha1.Machine, now time.Time) bool {
	for uid, a := range asks {
		if now.Sub(a.at) > asksFor {
			delete(asks, uid)
		}
	}
	return slices.ContainsFunc(machines, func(o computev1alpha1.Machine) bool {
		a, ok := asks[o.UID]
		return ok && a.cell == cell && o.DeletionTimestamp.IsZero() && lastLooked(&o).Before(lastLooked(m))
	})
}

// lastLooked is when m's last attempt to move ended, the zero time if it made none.
func lastLooked(m *computev1alpha1.Machine) time.Time {
	if st := m.Status.Migration; st != nil && st.EndTime != nil {
		return st.EndTime.Time
	}
	return time.Time{}
}

// drainStart is a drain attempt the lifecycle controller started, or that a Machine
// asked for: from a host of cell, at at.
type drainStart struct {
	cell string
	at   time.Time
}

// pendingDrains counts the drain attempts from cell among starts, self
// left out, that machines (the cache) do not show yet, and drops from
// starts every entry no longer needed: the cache shows its attempt, its
// Machine is gone, or it is older than drainStartTTL. Without the last two,
// an entry of a Machine deleted before the cache showed its attempt would
// hold a slot of its cell for good.
func pendingDrains(starts map[types.UID]drainStart, machines []computev1alpha1.Machine, cell string, self types.UID, now time.Time) int {
	shown := map[types.UID]bool{}
	for i := range machines {
		shown[machines[i].UID] = computev1alpha1.MigrationActive(machines[i].Status.Migration)
	}
	pending := 0
	for uid, s := range starts {
		active, exists := shown[uid]
		if active || !exists || now.Sub(s.at) > drainStartTTL {
			delete(starts, uid)
			continue
		}
		if uid != self && s.cell == cell {
			pending++
		}
	}
	return pending
}

// Outcome is what a rollback after the hand-off knows of the source's
// outcome for the attempt it handed off (see HandOffOutcome).
type Outcome int

const (
	// OutcomeUnknown: the source may still finish the transfer, or may have
	// finished it; the target is kept, nothing promotes it, and nothing
	// resumes the source.
	OutcomeUnknown Outcome = iota
	// OutcomeSucceeded: the source handed the Machine over; the attempt rolls
	// forward, whatever its rollback cause.
	OutcomeSucceeded
	// OutcomeNone: positive evidence that the attempt never handed the
	// Machine over (see NeverHandedOver); the target never ran it, and goes.
	OutcomeNone
	// OutcomeCancelling: the source asked its transfer to stop, which has
	// not stopped yet; the target is kept until it ends Cancelled, or
	// Succeeded if the transfer won.
	OutcomeCancelling
)

func (o Outcome) String() string {
	switch o {
	case OutcomeSucceeded:
		return "Succeeded"
	case OutcomeNone:
		return "None"
	case OutcomeCancelling:
		return "Cancelling"
	default:
		return "Unknown"
	}
}

// HandOffOutcome returns what a rollback after the hand-off knows of the
// source's answer for the attempt attemptID it handed off to handedOff, the
// source being source (nil once it is gone; migration spec §3.8, [af]
// §4.22.1). Only positive evidence counts, and only a report of the attempt
// itself (its attempt id and endpoint):
//   - Succeeded: Succeeded
//   - a durable Cancelled, or a durable Failed before the transfer started
//     (see NeverHandedOver): None. The source's computelet answers a
//     withdrawn endpoint with what CancelMigration of the attempt returns,
//     which leaves a tombstone where the attempt never started
//   - CancelRequested: Cancelling
//   - anything else is Unknown: a Running migration, no report for the
//     attempt yet, however long, a Failed whose transfer may have started, a
//     Cancelled the host does not hold durably, or a source gone, whose
//     report could have told
func HandOffOutcome(handedOff, attemptID string, source *runtimev1alpha1.MachineInstance) Outcome {
	if source == nil || attemptID == "" {
		return OutcomeUnknown
	}
	r := source.Status.Migration
	if r == nil || r.AttemptID != attemptID || r.TargetEndpoint != handedOff {
		return OutcomeUnknown
	}
	switch {
	case r.Phase == runtimev1alpha1.InstanceMigrationSucceeded:
		return OutcomeSucceeded
	case NeverHandedOver(r):
		return OutcomeNone
	case r.Phase == runtimev1alpha1.InstanceMigrationCancelRequested:
		return OutcomeCancelling
	}
	return OutcomeUnknown
}

// TargetRefusal says why the live target refuses its attempt, or returns
// "": its computelet reports MigrationTargetReady=False, as the cell agent
// reflects it ([af] §4.8, §4.22.2): the destination turned ineligible before
// it was prepared, or its received execution state is lost. The attempt then
// rolls back on the source's positive evidence, unless the source's transfer
// succeeded, which rolls it forward.
func TargetRefusal(target *runtimev1alpha1.MachineInstance) string {
	if target == nil {
		return ""
	}
	c := meta.FindStatusCondition(target.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
	if c == nil || c.Status != metav1.ConditionFalse {
		return ""
	}
	return fmt.Sprintf("the target refuses the attempt (%s): %s", c.Reason, c.Message)
}

// TargetUnplaced is the message of the target's HostScheduled=False,
// or "": its cell's scheduler names the hosts that cannot receive it and
// what they lack (design §4.24). An explicit Live reports it when it rolls
// back, and never turns into Offline.
func TargetUnplaced(target *runtimev1alpha1.MachineInstance) string {
	if target == nil || target.Status.Host != "" {
		return ""
	}
	c := meta.FindStatusCondition(target.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	if c == nil || c.Status != metav1.ConditionFalse {
		return ""
	}
	return c.Message
}

// TargetNoFit is why nothing takes the target, or "": central's scheduler
// found no cell for it, or its cell's scheduler no host. What only holds a
// placement up, such as the restore of a cell, is none.
func TargetNoFit(target *runtimev1alpha1.MachineInstance) string {
	if target == nil || target.Status.Host != "" {
		return ""
	}
	kind, reasons := runtimev1alpha1.ConditionScheduled, []string{runtimev1alpha1.ReasonUnschedulable}
	if target.Spec.CellRef != nil {
		kind, reasons = runtimev1alpha1.ConditionHostScheduled,
			[]string{runtimev1alpha1.ReasonNoFit, runtimev1alpha1.ReasonRejected, runtimev1alpha1.ReasonProviderIneligible}
	}
	c := meta.FindStatusCondition(target.Status.Conditions, kind)
	if c == nil || c.Status != metav1.ConditionFalse || !slices.Contains(reasons, c.Reason) {
		return ""
	}
	return c.Message
}

// Unplaced is what the attempt st, which found no place on cell ("" if on
// none at all), leaves for the next one.
func Unplaced(st *computev1alpha1.MachineMigrationStatus, cell string) *computev1alpha1.MigrationUnplaced {
	u := st.Unplaced.DeepCopy()
	if u == nil {
		u = &computev1alpha1.MigrationUnplaced{Since: *st.StartTime}
	}
	switch {
	case cell == "":
	case slices.Contains(u.AvoidCells, cell):
		u.AvoidCells = []string{cell} // no other cell fitted: each gets its turn again
	default:
		u.AvoidCells = append(u.AvoidCells, cell)
	}
	return u
}
