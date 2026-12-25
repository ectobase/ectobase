// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// reflectedConditions are the pool copy's conditions the broker reflects to
// central (runtimev1alpha1.BrokerReflectedConditions, which central's
// admission lets a cell principal write).
var reflectedConditions = runtimev1alpha1.BrokerReflectedConditions

// withdrawn reports whether c, which central shows and copied no longer has, goes from
// central too, as the cell took it back: a drain that ends stops asking for a migration,
// and a lost host that returns takes with it what the hostwatch said of the recovery
// (HostLost, HostsLost). An unbound copy says nothing of a host: it was made anew. Every
// other condition keeps central's last reflection.
func withdrawn(c *metav1.Condition, copied *runtimev1alpha1.MachineInstance) bool {
	if c == nil {
		return false
	}
	switch c.Type {
	case runtimev1alpha1.ConditionMigrationRequested:
		return true
	case runtimev1alpha1.ConditionRecoveryRequested:
		return copied.Spec.HostRef != nil && (c.Reason == runtimev1alpha1.ReasonHostLost || c.Reason == runtimev1alpha1.ReasonHostsLost)
	}
	return false
}

// HostFacts are what central learns of the host an instance's copy is bound
// to (migration spec §6): its capabilities, its migration group, whether it
// drains, and its storage-network addresses, at which a lost host is fenced
// (recovery spec). Central replicates no Host.
type HostFacts struct {
	Capabilities   []string
	MigrationGroup string
	Draining       bool
	Addresses      []string
	// Ref is the host they are of: the copy's spec.hostRef.
	Ref *runtimev1alpha1.HostReference
}

// FactsOf returns h's facts: the live-migration capability when it is
// labelled live-migration=true, its migration-group label, spec.drain, and
// status.addresses.
func FactsOf(h *runtimev1alpha1.Host) *HostFacts {
	f := &HostFacts{MigrationGroup: h.Labels[runtimev1alpha1.LabelMigrationGroup], Draining: h.Spec.Drain, Addresses: h.Status.Addresses}
	if h.Labels[runtimev1alpha1.LabelLiveMigration] == "true" {
		f.Capabilities = []string{runtimev1alpha1.HostCapabilityLiveMigration}
	}
	return f
}

// CentralStatus is CentralStatusWith without host facts: central's last
// reflection of them is kept.
func CentralStatus(central, copied *runtimev1alpha1.MachineInstance, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	return CentralStatusWith(central, copied, nil, now)
}

// CentralStatusWith returns the status the broker owns on a central
// instance, all in one apply, so Delivered and the reflection are written
// together and central never shows one updated without the other. Every
// field the broker owns is in every apply, the last value kept where nothing
// newer is known. That status is:
//   - Delivered
//   - what the instance's pool copy reports: its host, its state, its
//     migration report, and its HostScheduled, Ready, RecoveryRequested,
//     MigrationRequested and Promoted conditions
//   - facts, those of the host the copy is bound to (nil: unknown)
//   - the hostwatch's answer that a host's generation is over, the last one there
//     was: it stays true when the copy goes, or is made anew
//
// copied is the pool copy as of its latest generation, or nil while it is not
// known; the last reflection is then kept. A copy's condition is reflected
// only while it is current for the copy (its observedGeneration is the copy's
// generation), and it then carries central's generation. A stale condition
// keeps central's last reflection, observedGeneration and all, so a spec
// change central just made is never reported as observed. So does one that the
// copy does not have, unless the cell took it back (withdrawn).
//
// The broker owns these fields, so a condition the apply leaves out is
// removed from central. The apply is therefore guarded by central's
// resourceVersion: what it carries over from central must be what central
// shows (see Reconciler.setStatus).
//
// It returns nil when central already shows exactly that. now is the
// transition time of a Delivered condition central does not show as True yet.
func CentralStatusWith(central, copied *runtimev1alpha1.MachineInstance, facts *HostFacts, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	conditions := []metav1.Condition{deliveredCondition(central, now)}

	host, state := central.Status.Host, central.Status.State
	if copied != nil {
		host, state = copied.Status.Host, copied.Status.State
	}
	for _, t := range reflectedConditions {
		c := meta.FindStatusCondition(central.Status.Conditions, t)
		if copied != nil {
			pc := meta.FindStatusCondition(copied.Status.Conditions, t)
			switch {
			case pc != nil && pc.ObservedGeneration == copied.Generation:
				reflected := *pc
				reflected.ObservedGeneration = central.Generation
				c = &reflected
			case pc == nil && withdrawn(c, copied):
				c = nil
			}
		}
		if c != nil {
			conditions = append(conditions, *c)
		}
	}

	migration := central.Status.Migration
	if copied != nil {
		migration = copied.Status.Migration
	}
	return statusApply(central, copied, host, state, migration, facts, nil, conditions)
}

// The conditions the broker reports of an assignment: of the execution the
// cell runs under it, and of the cell's own on the assignment's copy. What the
// cell is asked to do about an execution (RecoveryRequested,
// MigrationRequested) is not among them: the cell does it. MigrationRequested of
// the assignment itself is the cell's word that it has no place for the Machine.
var (
	executionConditions  = []string{runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady}
	assignmentConditions = []string{runtimev1alpha1.ConditionLocalEpochsAvailable, runtimev1alpha1.ConditionLocalRecovery,
		runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ConditionVolumesAuthorized}
)

// AssignmentStatus is CentralStatusWith for an assignment (M5 contracts,
// section 7). copied is its copy, nil while it is not known: central's last
// report is then kept. runs is the copy's current execution, nil if there is
// none, and facts are of the host that is bound to:
//   - status.execution is the epoch, the host, the part in a live migration between
//     cells and the release for want of room that the cell recorded, never the rest of its record. A cell that came back with an older record has an
//     epoch central saw it pass: central keeps the later one;
//   - host, state, HostScheduled and Ready are the execution's. Those of an
//     earlier epoch are not kept for the next. The addresses of the last host
//     are, until there is another: a lost host stays fenceable. Ready is of
//     central's present spec only once the execution has the power that asks for:
//     until then its state may change yet, whatever it is now;
//   - LocalEpochsAvailable, LocalRecovery, MigrationRequested and VolumesAuthorized
//     are the copy's, and go when it no longer has them.
func AssignmentStatus(central, copied, runs *runtimev1alpha1.MachineInstance, facts *HostFacts, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	conditions := []metav1.Condition{deliveredCondition(central, now)}
	host, state, execution := central.Status.Host, central.Status.State, central.Status.Execution
	if copied == nil {
		for _, t := range slices.Concat(executionConditions, assignmentConditions) {
			if c := meta.FindStatusCondition(central.Status.Conditions, t); c != nil {
				conditions = append(conditions, *c)
			}
		}
		return statusApply(central, nil, host, state, nil, facts, execution, conditions)
	}
	recorded, same := copied.Status.Execution, false
	if recorded != nil {
		same = execution != nil && execution.Epoch == recorded.Epoch
		if execution == nil || execution.Epoch <= recorded.Epoch {
			execution = &runtimev1alpha1.InstanceExecution{Epoch: recorded.Epoch, HostRef: recorded.HostRef, Handover: recorded.Handover}
			if recorded.GivenBack() {
				execution.Release = recorded.Release
			}
		}
	}
	host, state = "", ""
	if runs != nil {
		host, state = runs.Status.Host, runs.Status.State
	}
	off := func(i *runtimev1alpha1.MachineInstance) bool { return i.Spec.Power == runtimev1alpha1.PowerOff }
	follows := runs != nil && off(runs) == off(copied) && off(copied) == off(central)
	for _, t := range executionConditions {
		var c *metav1.Condition
		if same {
			c = meta.FindStatusCondition(central.Status.Conditions, t)
		}
		if runs != nil {
			if rc := meta.FindStatusCondition(runs.Status.Conditions, t); rc != nil && rc.ObservedGeneration == runs.Generation {
				shown := c
				c = rc.DeepCopy()
				switch {
				case follows || t != runtimev1alpha1.ConditionReady:
					c.ObservedGeneration = central.Generation
				case shown != nil && shown.ObservedGeneration != central.Generation:
					c.ObservedGeneration = shown.ObservedGeneration
				default:
					c.ObservedGeneration = 0
				}
			}
		}
		if c != nil {
			conditions = append(conditions, *c)
		}
	}
	for _, t := range assignmentConditions {
		c := meta.FindStatusCondition(copied.Status.Conditions, t)
		if c == nil {
			continue
		}
		// It is of the range, not of the spec: reported whatever generation of
		// the copy it was written at, but never as an answer to a later spec.
		c = c.DeepCopy()
		if c.ObservedGeneration == copied.Generation {
			c.ObservedGeneration = central.Generation
		} else {
			c.ObservedGeneration = 0
			if shown := meta.FindStatusCondition(central.Status.Conditions, t); shown != nil {
				c.ObservedGeneration = shown.ObservedGeneration
			}
		}
		conditions = append(conditions, *c)
	}
	return statusApply(central, copied, host, state, nil, facts, execution, conditions)
}

// deliveredCondition is Delivered as central shows it from now on.
func deliveredCondition(central *runtimev1alpha1.MachineInstance, now metav1.Time) metav1.Condition {
	delivered := metav1.Condition{
		Type:               runtimev1alpha1.ConditionDelivered,
		Status:             metav1.ConditionTrue,
		Reason:             runtimev1alpha1.ReasonDelivered,
		Message:            "delivered to its pool cluster",
		ObservedGeneration: central.Generation,
		LastTransitionTime: now,
	}
	if c := meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionDelivered); c != nil && c.Status == metav1.ConditionTrue {
		delivered.LastTransitionTime = c.LastTransitionTime
	}
	return delivered
}

// cutMessage is message, without its middle if central does not take all of it. The end
// often says what to do.
func cutMessage(message string) string {
	const gap, tail = " [...] ", 300
	if len(message) <= runtimev1alpha1.MaxReportedMessageLength {
		return message
	}
	head := message[:runtimev1alpha1.MaxReportedMessageLength-len(gap)-tail]
	return strings.ToValidUTF8(head, "") + gap + strings.ToValidUTF8(message[len(message)-tail:], "")
}

// statusApply is the apply of all the status the broker owns on central, nil
// if central shows exactly that. facts nil keeps what central shows of the
// host; execution is only an assignment's. Of copied (nil: unknown) it takes
// who an assignment's cell says has the Machine.
func statusApply(central, copied *runtimev1alpha1.MachineInstance, host string, state runtimev1alpha1.InstanceState, migration *runtimev1alpha1.InstanceMigrationStatus,
	facts *HostFacts, execution *runtimev1alpha1.InstanceExecution, conditions []metav1.Condition) *runtimeac.MachineInstanceApplyConfiguration {
	if facts == nil {
		facts = &HostFacts{
			Capabilities: central.Status.HostCapabilities, MigrationGroup: central.Status.HostMigrationGroup,
			Draining: central.Status.HostDraining, Addresses: central.Status.HostAddresses, Ref: central.Status.HostRef,
		}
	}

	// Central takes no longer messages. Cut before the comparison, so that central shows it.
	for i := range conditions {
		conditions[i].Message = cutMessage(conditions[i].Message)
	}
	if migration != nil {
		migration = migration.DeepCopy()
		migration.Message = cutMessage(migration.Message)
	}
	if execution != nil && execution.Handover != nil {
		execution = execution.DeepCopy()
		execution.Handover.Message = cutMessage(execution.Handover.Message)
	}

	responsible := central.Status.Responsible
	if copied != nil && central.Spec.Role == runtimev1alpha1.RoleAssignment {
		responsible = copied.Status.Responsible
	}
	if apiequality.Semantic.DeepEqual(responsible, central.Status.Responsible) && host == central.Status.Host && state == central.Status.State && shows(central.Status.Conditions, conditions) &&
		len(conditions) == reflectedCount(central.Status.Conditions) &&
		apiequality.Semantic.DeepEqual(migration, central.Status.Migration) &&
		slices.Equal(facts.Capabilities, central.Status.HostCapabilities) &&
		facts.MigrationGroup == central.Status.HostMigrationGroup && facts.Draining == central.Status.HostDraining &&
		slices.Equal(facts.Addresses, central.Status.HostAddresses) &&
		apiequality.Semantic.DeepEqual(facts.Ref, central.Status.HostRef) &&
		apiequality.Semantic.DeepEqual(execution, central.Status.Execution) {
		return nil
	}
	// Host and state are written even when empty, so a cleared host is
	// written as cleared.
	status := runtimeac.MachineInstanceStatus().WithHost(host).WithState(state)
	if migration != nil {
		report := runtimeac.InstanceMigrationStatus()
		if migration.Endpoint != "" {
			report.WithEndpoint(migration.Endpoint)
		}
		if migration.TargetEndpoint != "" {
			report.WithTargetEndpoint(migration.TargetEndpoint)
		}
		if migration.AttemptID != "" {
			report.WithAttemptID(migration.AttemptID)
		}
		if migration.Phase != "" {
			report.WithPhase(migration.Phase)
		}
		if migration.Message != "" {
			report.WithMessage(migration.Message)
		}
		if migration.TransferStarted {
			report.WithTransferStarted(true)
		}
		if migration.Durable {
			report.WithDurable(true)
		}
		if migration.DurableWrites {
			report.WithDurableWrites(true)
		}
		status.WithMigration(report)
	}
	if execution != nil {
		report := runtimeac.InstanceExecution().WithEpoch(execution.Epoch)
		if execution.HostRef != nil {
			report.WithHostRef(hostRef(*execution.HostRef))
		}
		if h := execution.Handover; h != nil {
			report.WithHandover(runtimeac.ExecutionHandover().WithAttemptID(h.AttemptID).WithState(h.State).
				WithEndpoint(h.Endpoint).WithMessage(h.Message))
		}
		if gave := execution.Release; gave != nil {
			report.WithRelease(runtimeac.ExecutionRelease().WithReason(gave.Reason).WithSince(gave.Since))
		}
		status.WithExecution(report)
	}
	// An empty fact is left out, which removes it: the broker owns them.
	if len(facts.Capabilities) > 0 {
		status.WithHostCapabilities(facts.Capabilities...)
	}
	if facts.MigrationGroup != "" {
		status.WithHostMigrationGroup(facts.MigrationGroup)
	}
	if facts.Draining {
		status.WithHostDraining(true)
	}
	if r := responsible; r != nil {
		says := runtimeac.Responsibility().WithName(r.Name).WithMovingTo(r.MovingTo).WithSinceEpoch(r.SinceEpoch)
		if r.Since != nil {
			says.WithSince(*r.Since)
		}
		status.WithResponsible(says)
	}
	if facts.Ref != nil {
		status.WithHostRef(hostRef(*facts.Ref))
	}
	if len(facts.Addresses) > 0 {
		status.WithHostAddresses(facts.Addresses...)
	}
	for _, c := range conditions {
		status.WithConditions(metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(c.ObservedGeneration).
			WithLastTransitionTime(c.LastTransitionTime))
	}
	obj := runtimeac.MachineInstance(central.Name, central.Namespace).
		WithUID(central.UID).
		WithStatus(status)
	if central.ResourceVersion != "" {
		// The conditions central shows are carried over, so the apply only
		// holds while central still shows them.
		obj.WithResourceVersion(central.ResourceVersion)
	}
	return obj
}

// shows reports whether have holds every condition in want, field for field.
func shows(have, want []metav1.Condition) bool {
	for _, w := range want {
		h := meta.FindStatusCondition(have, w.Type)
		if h == nil || h.Status != w.Status || h.Reason != w.Reason || h.Message != w.Message ||
			h.ObservedGeneration != w.ObservedGeneration || !h.LastTransitionTime.Equal(&w.LastTransitionTime) {
			return false
		}
	}
	return true
}

// reflectedCount counts the Delivered and reflected conditions among have: a
// withdrawn one makes central show more than the broker writes.
func reflectedCount(have []metav1.Condition) int {
	n := 0
	for _, c := range have {
		if c.Type == runtimev1alpha1.ConditionDelivered || slices.Contains(reflectedConditions, c.Type) || slices.Contains(assignmentConditions, c.Type) {
			n++
		}
	}
	return n
}

// reflectedCopy returns the pool copy whose status CentralStatus may reflect,
// given copied, the copy as read before sync, and applied, sync's apply of
// it as the apiserver returned it. The copy is judged at the generation the
// apply left it at, so a condition computed before a spec change is stale.
//
// It returns nil, which keeps central's last reflection, when there is
// nothing to reflect: on a first delivery, or when the copy was deleted and
// re-created between the read and the apply. The apply's UID is then not the
// one read, and the new copy reports nothing yet.
func reflectedCopy(copied *runtimev1alpha1.MachineInstance, applied *runtimeac.MachineInstanceApplyConfiguration) *runtimev1alpha1.MachineInstance {
	if copied == nil || applied.UID == nil || *applied.UID != copied.UID {
		return nil
	}
	copied = copied.DeepCopy()
	if applied.Generation != nil {
		copied.Generation = *applied.Generation
	}
	return copied
}
