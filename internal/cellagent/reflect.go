// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

import (
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// placeConditions are what central hears of an instance that holds a place, which is also
// all that its admission lets a cell say of one.
var placeConditions = runtimev1alpha1.CellAgentReflectedConditions

// withdrawn reports whether c, which central shows and the place's copy no longer has, goes
// from central too, as the cell took it back: a lost host that returns takes with it what
// the hostwatch said of it (HostLost, HostsLost). An unbound copy says nothing of a host: it
// was made anew. Every other condition keeps central's last reflection.
func withdrawn(c *metav1.Condition, copied *runtimev1alpha1.MachineInstance) bool {
	return c != nil && c.Type == runtimev1alpha1.ConditionRecoveryRequested && copied.Spec.HostRef != nil &&
		(c.Reason == runtimev1alpha1.ReasonHostLost || c.Reason == runtimev1alpha1.ReasonHostsLost)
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

// PlaceStatus returns the status the cell agent owns on a central instance that holds a
// place, all in one apply, so Delivered and the reflection are written together and
// central never shows one updated without the other. Every field the cell agent owns is in
// every apply, the last value kept where nothing newer is known. That status is:
//   - Delivered
//   - what its pool copy says: its host, and its conditions HostScheduled and
//     RecoveryRequested (placeConditions)
//   - facts, those of the host the copy is bound to (nil: unknown)
//
// copied is the pool copy as of its latest generation, or nil while it is not
// known; the last reflection is then kept. A copy's condition is reflected
// only while it is current for the copy (its observedGeneration is the copy's
// generation), and it then carries central's generation. A stale condition
// keeps central's last reflection, observedGeneration and all, so a spec
// change central just made is never reported as observed. So does one that the
// copy does not have, unless the cell took it back (withdrawn).
//
// The cell agent owns these fields, so a condition the apply leaves out is
// removed from central. The apply is therefore guarded by central's
// resourceVersion: what it carries over from central must be what central
// shows (see Reconciler.setStatus).
//
// It returns nil when central already shows exactly that. now is the
// transition time of a Delivered condition central does not show as True yet.
func PlaceStatus(central, copied *runtimev1alpha1.MachineInstance, facts *HostFacts, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	conditions := []metav1.Condition{deliveredCondition(central, "", now)}

	host, state := central.Status.Host, central.Status.State
	if copied != nil {
		host, state = copied.Status.Host, copied.Status.State
	}
	for _, t := range placeConditions {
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

	return statusApply(central, copied, host, state, central.Status.Volumes, facts, nil, conditions)
}

// The conditions the cell agent reports of an assignment: of the execution the
// cell runs under it, and of the cell's own on the assignment's copy. What the
// cell is asked to do about an execution (RecoveryRequested,
// MigrationRequested) is not among them: the cell does it. MigrationRequested of
// the assignment itself is the cell's word that it has no place for the Machine.
var (
	executionConditions  = []string{runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady}
	assignmentConditions = []string{runtimev1alpha1.ConditionLocalEpochsAvailable, runtimev1alpha1.ConditionLocalRecovery,
		runtimev1alpha1.ConditionMigrationRequested, runtimev1alpha1.ConditionVolumesAuthorized, runtimev1alpha1.ConditionEvictionRequested, runtimev1alpha1.ConditionStopOverdue}
)

// AssignmentStatus is PlaceStatus for an assignment (M5 contracts,
// section 7). copied is its copy, nil while it is not known: central's last
// report is then kept. waiting names the grant holding up activation, if any.
// runs is the copy's current execution, nil if there is
// none, and facts are of the host that is bound to:
//   - status.execution is the epoch, the host, the part in a live migration between
//     cells, the release for want of room and the volumes that may lack their last writes, as
//     the cell recorded them, never the rest of its record. A cell that came back with an
//     older record has an epoch central saw it pass: central keeps the later one;
//   - host, state, volumes, HostScheduled and Ready are the execution's. Those of an
//     earlier epoch are not kept for the next. The addresses of the last host
//     are, until there is another: a lost host stays fenceable. Ready is of
//     central's present spec only once the execution has the power that asks for, and,
//     if that is on, its volumes: until then its state may change yet, whatever it is now;
//   - LocalEpochsAvailable, LocalRecovery, MigrationRequested, VolumesAuthorized,
//     EvictionRequested and StopOverdue are the copy's, and go when it no longer has them;
//   - InterfacesPlugged is the execution's (interfacesPlugged), and goes with it.
func AssignmentStatus(central, copied, runs *runtimev1alpha1.MachineInstance, facts *HostFacts, waiting string, now metav1.Time) *runtimeac.MachineInstanceApplyConfiguration {
	conditions := []metav1.Condition{deliveredCondition(central, waiting, now)}
	host, state, execution := central.Status.Host, central.Status.State, central.Status.Execution
	if copied == nil {
		for _, t := range slices.Concat(executionConditions, assignmentConditions, []string{runtimev1alpha1.ConditionInterfacesPlugged}) {
			if c := meta.FindStatusCondition(central.Status.Conditions, t); c != nil {
				conditions = append(conditions, *c)
			}
		}
		return statusApply(central, nil, host, state, central.Status.Volumes, facts, execution, conditions)
	}
	recorded, same := copied.Status.Execution, false
	if recorded != nil {
		same = execution != nil && execution.Epoch == recorded.Epoch
		if execution == nil || execution.Epoch <= recorded.Epoch {
			execution = &runtimev1alpha1.InstanceExecution{Epoch: recorded.Epoch, HostRef: recorded.HostRef, Handover: recorded.Handover,
				MissingWrites: recorded.MissingWrites}
			if recorded.GivenBack() {
				execution.Release = recorded.Release
			}
		}
	}
	host, state = "", ""
	var volumes []runtimev1alpha1.InstanceVolumeStatus
	if runs != nil {
		host, state, volumes = runs.Status.Host, runs.Status.State, runs.Status.Volumes
	}
	off := func(i *runtimev1alpha1.MachineInstance) bool { return i.Spec.Power == runtimev1alpha1.PowerOff }
	follows := runs != nil && off(runs) == off(copied) && off(copied) == off(central) && (off(central) || hasVolumes(runs, copied) && hasVolumes(copied, central))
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
	if c := interfacesPlugged(central, runs, now); c != nil {
		conditions = append(conditions, *c)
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
	return statusApply(central, copied, host, state, volumes, facts, execution, conditions)
}

// interfacesPlugged is the condition InterfacesPlugged of central, whose VM is that of the
// execution runs: nil if it has the interfaces of its Machine, or no VM runs. An interface of
// central that runs does not name yet, as the cell does not have it ready, is one that the VM
// lacks. Of the others the host's word counts, once it knows runs as it is.
func interfacesPlugged(central, runs *runtimev1alpha1.MachineInstance, now metav1.Time) *metav1.Condition {
	if runs == nil || runs.Status.State != runtimev1alpha1.InstanceStateRunning && runs.Status.State != runtimev1alpha1.InstanceStatePaused {
		return nil
	}
	shown := meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionInterfacesPlugged)
	var lacks []string
	for _, i := range central.Spec.Interfaces {
		if !slices.ContainsFunc(runs.Spec.Interfaces, func(o runtimev1alpha1.InstanceInterface) bool { return o.Name == i.Name }) {
			lacks = append(lacks, i.Name)
		}
	}
	var c *metav1.Condition
	if len(lacks) > 0 {
		c = &metav1.Condition{Type: runtimev1alpha1.ConditionInterfacesPlugged, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonInterfaceNotPlugged,
			Message: fmt.Sprintf("the VM does not have interface %s, which it gets only with its next epoch, for example when it moves", strings.Join(lacks, ", "))}
	} else if ready := meta.FindStatusCondition(runs.Status.Conditions, runtimev1alpha1.ConditionReady); ready == nil || ready.ObservedGeneration != runs.Generation {
		return shown
	} else if c = meta.FindStatusCondition(runs.Status.Conditions, runtimev1alpha1.ConditionInterfacesPlugged).DeepCopy(); c == nil {
		return nil
	}
	c.ObservedGeneration = central.Generation
	switch {
	case shown != nil && shown.Status == c.Status:
		c.LastTransitionTime = shown.LastTransitionTime
	case c.LastTransitionTime.IsZero():
		c.LastTransitionTime = now
	}
	return c
}

// hasVolumes: inst has every volume of spec, by the name that the VM knows it by.
func hasVolumes(inst, spec *runtimev1alpha1.MachineInstance) bool {
	return !slices.ContainsFunc(spec.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool {
		return !slices.ContainsFunc(inst.Spec.Volumes, func(o runtimev1alpha1.InstanceVolume) bool { return o.Name == v.Name })
	})
}

// deliveredCondition is Delivered as central shows it from now on.
func deliveredCondition(central *runtimev1alpha1.MachineInstance, waiting string, now metav1.Time) metav1.Condition {
	delivered := metav1.Condition{
		Type:               runtimev1alpha1.ConditionDelivered,
		Status:             metav1.ConditionTrue,
		Reason:             runtimev1alpha1.ReasonDelivered,
		Message:            "delivered to its pool cluster",
		ObservedGeneration: central.Generation,
		LastTransitionTime: now,
	}
	if waiting != "" {
		delivered.Status, delivered.Reason, delivered.Message = metav1.ConditionFalse, runtimev1alpha1.ReasonWaitingForGrants, waiting
	}
	if c := meta.FindStatusCondition(central.Status.Conditions, runtimev1alpha1.ConditionDelivered); c != nil && c.Status == delivered.Status {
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

// statusApply is the apply of all the status the cell agent owns on central, nil
// if central shows exactly that. facts nil keeps what central shows of the
// host; execution is only an assignment's. Of copied (nil: unknown) it takes
// who an assignment's cell says has the Machine.
func statusApply(central, copied *runtimev1alpha1.MachineInstance, host string, state runtimev1alpha1.InstanceState, volumes []runtimev1alpha1.InstanceVolumeStatus,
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
	volumes = slices.Clone(volumes)
	for i := range volumes {
		volumes[i].Message = cutMessage(volumes[i].Message)
	}
	if execution != nil && execution.Handover != nil {
		execution = execution.DeepCopy()
		execution.Handover.Message = cutMessage(execution.Handover.Message)
	}

	responsible := central.Status.Responsible
	if copied != nil && central.Spec.Role == runtimev1alpha1.RoleAssignment {
		responsible = copied.Status.Responsible
	}
	if apiequality.Semantic.DeepEqual(responsible, central.Status.Responsible) && host == central.Status.Host && state == central.Status.State && slices.Equal(volumes, central.Status.Volumes) && shows(central.Status.Conditions, conditions) &&
		len(conditions) == reflectedCount(central.Status.Conditions) &&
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
	for _, v := range volumes {
		status.WithVolumes(runtimeac.InstanceVolumeStatus().WithName(v.Name).WithVolumeUID(v.VolumeUID).WithEpoch(v.Epoch).
			WithAttached(v.Attached).WithMessage(v.Message))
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
		for _, m := range execution.MissingWrites {
			report.WithMissingWrites(runtimeac.MissingWrites().WithVolumeUID(m.VolumeUID).WithEpoch(m.Epoch).WithHost(m.Host))
		}
		if gave := execution.Release; gave != nil {
			report.WithRelease(runtimeac.ExecutionRelease().WithReason(gave.Reason).WithSince(gave.Since))
		}
		status.WithExecution(report)
	}
	// An empty fact is left out, which removes it: the cell agent owns them.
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
// withdrawn one makes central show more than the cell agent writes.
func reflectedCount(have []metav1.Condition) int {
	n := 0
	for _, c := range have {
		if c.Type == runtimev1alpha1.ConditionDelivered || slices.Contains(placeConditions, c.Type) || slices.Contains(executionConditions, c.Type) || slices.Contains(assignmentConditions, c.Type) ||
			c.Type == runtimev1alpha1.ConditionInterfacesPlugged {
			n++
		}
	}
	return n
}

// reflectedCopy returns the pool copy whose status the cell agent may reflect,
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
