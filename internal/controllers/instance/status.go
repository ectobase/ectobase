// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// ProjectStatus returns the Machine status the instance controller owns:
//   - the state of the current-epoch instance (nil while it does not
//     exist), Pending until the instance reports one
//   - its host
//   - HostScheduled, False while the instance has no cell or no host that takes
//     it (see hostUnscheduled), and absent otherwise
//   - InstanceReady, the instance's Ready while it is not True there, and
//     absent otherwise
//   - volumesReady, stamped with m's generation, keeping its
//     lastTransitionTime unless its status flips (then it is now)
//
// The epoch is not among them: the instance controller only initialises it
// (see Reconciler.initEpoch), and the lifecycle controller owns it. It
// returns nil when m already shows exactly that. The apply carries m's
// resourceVersion, so a stale read of the Machine never overwrites a newer
// projection. Every field is written, empty ones included, so a host the
// instance no longer reports is cleared on the Machine explicitly.
func ProjectStatus(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, volumesReady metav1.Condition, now metav1.Time) *computeac.MachineApplyConfiguration {
	return ProjectStatusWith(m, inst, volumesReady, nil, nil, now)
}

// ProjectStatusWith is ProjectStatus with network, the NetworkReady
// condition (see NetworkReady and ClassNotFound), and authorized, the
// VolumesAuthorized condition (see VolumesAuthorized): each written, stamped
// as volumesReady, while it is not nil, and left out, which removes it, once
// it is.
func ProjectStatusWith(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, volumesReady metav1.Condition, network, authorized *metav1.Condition, now metav1.Time) *computeac.MachineApplyConfiguration {
	return projectStatus(m, inst, &volumesReady, network, authorized, now)
}

// projectStatus is ProjectStatusWith, but a nil volumesReady is VolumesReady
// as m shows it (left out while m shows none): a pass that granted nothing
// (see ClassNotFound) decided nothing about the volumes. delegation are the
// conditions of a delegated Machine, DelegationReady and LocalEpochsAvailable:
// one not given, or nil, is left out, which removes it.
func projectStatus(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance, volumesReady, network, authorized *metav1.Condition, now metav1.Time, delegation ...*metav1.Condition) *computeac.MachineApplyConfiguration {
	state, host := computev1alpha1.MachineStatePending, ""
	if inst != nil {
		if inst.Status.State != "" {
			state = computev1alpha1.MachineState(inst.Status.State)
		}
		host = inst.Status.Host
	}
	unplaced, unready := hostUnscheduled(inst), instanceUnready(inst)

	same := true
	if volumesReady != nil {
		volumesReady.Type = computev1alpha1.ConditionVolumesReady
		same = stampCondition(volumesReady, m, now)
	} else if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesReady); c != nil {
		volumesReady = c.DeepCopy()
	}
	networkSame := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionNetworkReady) == nil
	if network != nil {
		network.Type = computev1alpha1.ConditionNetworkReady
		networkSame = stampCondition(network, m, now)
	}
	unplacedSame := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionHostScheduled) == nil
	if unplaced != nil {
		unplacedSame = stampCondition(unplaced, m, now)
	}
	unreadySame := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionInstanceReady) == nil
	if unready != nil {
		unreadySame = stampCondition(unready, m, now)
	}
	authorizedSame := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesAuthorized) == nil
	if authorized != nil {
		authorizedSame = stampCondition(authorized, m, now)
	}
	delegationSame := true
	for _, t := range []string{computev1alpha1.ConditionDelegationReady, computev1alpha1.ConditionLocalEpochsAvailable} {
		given := slices.ContainsFunc(delegation, func(c *metav1.Condition) bool { return c != nil && c.Type == t })
		delegationSame = delegationSame && (given || meta.FindStatusCondition(m.Status.Conditions, t) == nil)
	}
	for _, c := range delegation {
		if c != nil {
			delegationSame = stampCondition(c, m, now) && delegationSame
		}
	}
	if same && networkSame && unplacedSame && unreadySame && authorizedSame && delegationSame && m.Status.State == state && m.Status.Host == host {
		return nil
	}

	status := computeac.MachineStatus().
		WithState(state).
		WithHost(host)
	if volumesReady != nil {
		status.WithConditions(conditionApply(*volumesReady))
	}
	if network != nil {
		status.WithConditions(conditionApply(*network))
	}
	if unplaced != nil {
		status.WithConditions(conditionApply(*unplaced))
	}
	if unready != nil {
		status.WithConditions(conditionApply(*unready))
	}
	if authorized != nil {
		status.WithConditions(conditionApply(*authorized))
	}
	for _, c := range delegation {
		if c != nil {
			status.WithConditions(conditionApply(*c))
		}
	}
	return computeac.Machine(m.Name, m.Namespace).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}

// ProjectFenced returns the Machine status the instance controller writes in
// a pass at a fenced epoch, whose status is otherwise frozen (Decision 22a):
// nil, unless m shows a state or host that cannot be the epoch's. While the
// epoch's instance inst has not reported (or does not exist, as at an epoch
// fenced before it was expanded), the epoch is Pending on no host; anything
// else m shows is an earlier epoch's, left from before the advance. That is
// replaced, with VolumesReady, NetworkReady, HostScheduled and
// VolumesAuthorized applied exactly as m shows them, as the apply leaves out
// nothing else the instance controller owns: InstanceReady was the earlier
// epoch's, and goes with it.
func ProjectFenced(m *computev1alpha1.Machine, inst *runtimev1alpha1.MachineInstance) *computeac.MachineApplyConfiguration {
	if inst != nil && inst.Status.State != "" {
		return nil
	}
	if m.Status.State == computev1alpha1.MachineStatePending && m.Status.Host == "" {
		return nil
	}
	status := computeac.MachineStatus().
		WithState(computev1alpha1.MachineStatePending).
		WithHost("")
	for _, t := range []string{computev1alpha1.ConditionVolumesReady, computev1alpha1.ConditionNetworkReady, computev1alpha1.ConditionHostScheduled, computev1alpha1.ConditionVolumesAuthorized} {
		if c := meta.FindStatusCondition(m.Status.Conditions, t); c != nil {
			status.WithConditions(conditionApply(*c))
		}
	}
	return computeac.Machine(m.Name, m.Namespace).
		WithResourceVersion(m.ResourceVersion).
		WithStatus(status)
}

// hostUnscheduled is HostScheduled=False for the Machine of inst while no host of
// its cell takes it (its HostScheduled), or no cell (its Scheduled), which has no
// host for it then either: reason and message unchanged. Nil otherwise.
func hostUnscheduled(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if inst == nil {
		return nil
	}
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	if c == nil {
		c = meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
	}
	if c == nil || c.Status != metav1.ConditionFalse {
		return nil
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionHostScheduled, Status: c.Status, Reason: c.Reason, Message: c.Message}
}

// instanceUnready is inst's Ready condition for its Machine while it is not True,
// its message led by the epoch it is of: that of inst, or of the execution its cell
// runs. Nil otherwise.
func instanceUnready(inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
	if inst == nil {
		return nil
	}
	c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
	if c == nil || c.Status == metav1.ConditionTrue {
		return nil
	}
	epoch := inst.Spec.Epoch
	if x := inst.Status.Execution; x != nil {
		epoch = x.Epoch
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionInstanceReady, Status: c.Status, Reason: c.Reason,
		Message: fmt.Sprintf("epoch %d: %s", epoch, c.Message)}
}

// stampCondition completes c as a condition of m at its generation: it keeps
// m's lastTransitionTime while c's status holds, and takes now when it
// flips. It reports whether m already shows exactly c.
func stampCondition(c *metav1.Condition, m *computev1alpha1.Machine, now metav1.Time) bool {
	c.ObservedGeneration = m.Generation
	c.LastTransitionTime = now
	prev := meta.FindStatusCondition(m.Status.Conditions, c.Type)
	if prev == nil || prev.Status != c.Status {
		return false
	}
	c.LastTransitionTime = prev.LastTransitionTime
	return prev.Reason == c.Reason && prev.Message == c.Message && prev.ObservedGeneration == c.ObservedGeneration
}

func conditionApply(c metav1.Condition) *metav1ac.ConditionApplyConfiguration {
	return metav1ac.Condition().
		WithType(c.Type).
		WithStatus(c.Status).
		WithReason(c.Reason).
		WithMessage(c.Message).
		WithObservedGeneration(c.ObservedGeneration).
		WithLastTransitionTime(c.LastTransitionTime)
}

// NetworkReady returns the Machine's NetworkReady condition from its
// current epoch's network grants nets, or nil, which leaves it out. The
// reasons, the first that holds wins (those of ClassNotFound come before
// both, on the path where the pass created no grant):
//   - False/NoProvider while a grant's plugin has no networkprovider
//     (ProviderAvailable=False/NoProvider on the grant), or it belongs to
//     an earlier registration of the plugin, which nobody serves
//     (Ready=False/NoProvider)
//   - False/ProviderUnavailable while a grant's networkprovider is not ready
//     to serve it (Ready=False/ProviderUnavailable)
//   - False/DelegationEnded while the backend ended an interface's
//     delegation for good: one taken away from a delegated Machine and added
//     again under its name, which gets no epochs until the next assignment
//   - False/GenerationEnded while the backend ended the generation of the host
//     that an interface is bound to
//   - False/BindingConflict while a grant's provider reports that the
//     backend refused its binding
//
// The interfaces are named, in the order given. The computelet asks for the
// Machine's recovery when its host answers another binding
// for an interface (RecoveryRequested=BindingChanged); this shows a conflict whatever caused
// it.
func NetworkReady(nets []runtimev1alpha1.NetworkAttachment) *metav1.Condition {
	var conflicts, ended, hosts []string
	var out outages
	for i := range nets {
		of := "interface " + nets[i].Spec.Interface
		out.add(of, nets[i].Status.Conditions)
		if c := failed(nets[i].Status.Conditions, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonBindingConflict); c != nil {
			conflicts = append(conflicts, of+": "+c.Message)
		}
		if c := failed(nets[i].Status.Conditions, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonGenerationEnded); c != nil {
			hosts = append(hosts, of+": "+c.Message)
		}
		if c := failed(nets[i].Status.Conditions, runtimev1alpha1.ConditionDelegated, runtimev1alpha1.ReasonDelegationEnded); c != nil && nets[i].DeletionTimestamp.IsZero() {
			ended = append(ended, of+": "+c.Message)
		}
	}
	if c := out.condition(computev1alpha1.ConditionNetworkReady); c != nil {
		return c
	}
	if len(ended) > 0 {
		return &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonDelegationEnded, Message: strings.Join(ended, "; ")}
	}
	if len(hosts) > 0 {
		return &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonGenerationEnded, Message: strings.Join(hosts, "; ")}
	}
	if len(conflicts) > 0 {
		return &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
			Reason: computev1alpha1.ReasonBindingConflict, Message: strings.Join(conflicts, "; ")}
	}
	return nil
}

// VolumesUnserved returns the Machine's VolumesReady condition while the
// provider of one of its current epoch's volume grants vols does not serve
// it, or nil: False/NoProvider while a grant's pool has no volumeprovider
// (ProviderAvailable=False/NoProvider on the grant), else
// False/ProviderUnavailable while one is not ready to serve it. The volumes
// are named, in the order given; the grant's message names the pool. The
// VolumeIssues go before it (see VolumesReady).
func VolumesUnserved(vols []runtimev1alpha1.VolumeAttachment) *metav1.Condition {
	var out outages
	for i := range vols {
		out.add("volume "+vols[i].Spec.Volume, vols[i].Status.Conditions)
	}
	return out.condition(computev1alpha1.ConditionVolumesReady)
}

// outages are the grants whose provider does not run, or is not ready.
type outages struct{ unserved, unavailable []string }

// add notes what conds, a grant's, say of its provider. A grant that shows
// both has none that runs: what it said last no longer holds.
func (o *outages) add(of string, conds []metav1.Condition) {
	c := failed(conds, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonNoProvider)
	if c == nil {
		c = failed(conds, runtimev1alpha1.ConditionProviderAvailable, runtimev1alpha1.ReasonNoProvider)
	}
	if c != nil {
		o.unserved = append(o.unserved, of+": "+c.Message)
	} else if c := failed(conds, runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonProviderUnavailable); c != nil {
		o.unavailable = append(o.unavailable, of+": "+c.Message)
	}
}

// condition is the condition typ that shows o: NoProvider before
// ProviderUnavailable, nil without either.
func (o *outages) condition(typ string) *metav1.Condition {
	switch {
	case len(o.unserved) > 0:
		return &metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonNoProvider, Message: strings.Join(o.unserved, "; ")}
	case len(o.unavailable) > 0:
		return &metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: computev1alpha1.ReasonProviderUnavailable, Message: strings.Join(o.unavailable, "; ")}
	}
	return nil
}

// failed is the condition typ of conds while it is False with reason, or nil.
func failed(conds []metav1.Condition, typ, reason string) *metav1.Condition {
	c := meta.FindStatusCondition(conds, typ)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason {
		return nil
	}
	return c
}

// ClassNotFound returns the Machine's NetworkReady condition while err names
// interfaces that have no grant to copy and no NetworkAttachmentClass, or
// one whose plugin is not registered or does not declare the host fencing
// the class requires, naming each interface with its class and plugin. Its
// reason is ClassNotFound if a class is missing, else NoProvider if a plugin
// is, else HostFencingUnavailable. It goes before what the grants report (see
// NetworkReady): the pass created none.
func ClassNotFound(err *ClassNotFoundError) *metav1.Condition {
	var class, plugin bool
	msgs := make([]string, 0, len(err.Missing))
	for _, mc := range err.Missing {
		switch {
		case mc.Unfenced:
			msgs = append(msgs, fmt.Sprintf("interface %s: NetworkAttachmentClass %q requires a plugin that can cut off a lost host, and NetworkPlugin %q declares neither subject-fencing nor generation-fencing (status.capabilities): "+
				"have its provider declare it, use another class, or set the class's hostFencing to NotRequired to accept that a lost host is not cut off", mc.Interface, mc.Class, mc.Plugin))
		case mc.Plugin != "":
			plugin = true
			msgs = append(msgs, fmt.Sprintf("interface %s: no NetworkPlugin %q is registered, which NetworkAttachmentClass %q names", mc.Interface, mc.Plugin, mc.Class))
		default:
			class = true
			msgs = append(msgs, fmt.Sprintf("interface %s: NetworkAttachmentClass %q not found, and no earlier grant to copy", mc.Interface, mc.Class))
		}
	}
	reason := computev1alpha1.ReasonHostFencingUnavailable
	if class {
		reason = computev1alpha1.ReasonClassNotFound
	} else if plugin {
		reason = computev1alpha1.ReasonNoProvider
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionNetworkReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: strings.Join(msgs, "; ")}
}
