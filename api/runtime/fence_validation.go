// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// volumePoolEnforcerPrefix starts a volumeprovider's enforcer name,
// volumepool/<pool> (v1alpha1.VolumePoolEnforcerPrefix).
const volumePoolEnforcerPrefix = "volumepool/"

// fenceConditionComplete is the Fence condition the lifecycle controller
// sets once every enforcer is Enforced (v1alpha1.ConditionComplete).
const fenceConditionComplete = "Complete"

// fenceAnnotationExclusion is an operator's confirmation of a lost host's
// exclusion (v1alpha1.AnnotationHostExclusionConfirmed).
const fenceAnnotationExclusion = "runtime.ectobase.dev/host-exclusion-confirmed"

// Validate implements apiserver-kit's Validater (create).
func (o *Fence) Validate(_ context.Context) field.ErrorList {
	return append(validateFence(o), validateFenceComplete(o)...)
}

// ValidateUpdate implements apiserver-kit's ValidateUpdater (update and
// status update). A Fence's spec is immutable: enforcers act on what it
// said when it was created, and a Fence that could be widened afterwards
// could fence an epoch that is still in use. Only the lost hosts it names may
// become more, and their exclusion required: that widens no epoch, and is over once
// the Fence is Complete. Complete is judged when it is set, and stays: the entries it
// was judged by may be about an older number by then, as a deletion raises
// metadata.generation too.
func (o *Fence) ValidateUpdate(_ context.Context, old kruntime.Object) field.ErrorList {
	errs := validateFence(o)
	prev, ok := old.(*Fence)
	if !ok {
		return errs
	}
	errs = append(errs, validateFenceEntries(o, prev)...)
	complete := fenceComplete(prev)
	switch {
	case !complete:
		errs = append(errs, validateFenceComplete(o)...)
	case !fenceComplete(o):
		errs = append(errs, field.Forbidden(field.NewPath("status", "conditions"), "a Complete Fence stays Complete"))
	}
	if complete {
		if !apiequality.Semantic.DeepEqual(o.Spec, prev.Spec) {
			errs = append(errs, field.Forbidden(field.NewPath("spec"), "a Complete Fence's spec is immutable: nobody enforces it again"))
		}
		return errs
	}
	spec := *o.Spec.DeepCopy()
	if hosts := prev.Spec.LostHosts; len(spec.LostHosts) >= len(hosts) && slices.Equal(spec.LostHosts[:len(hosts)], hosts) {
		spec.LostHosts = hosts
	}
	spec.CellLost = spec.CellLost && prev.Spec.CellLost
	spec.HostExclusionRequired = spec.HostExclusionRequired && prev.Spec.HostExclusionRequired
	if !apiequality.Semantic.DeepEqual(spec, prev.Spec) {
		errs = append(errs, field.Forbidden(field.NewPath("spec"), "a Fence's spec is immutable, but that lostHosts may take further hosts at its end, and hostExclusionRequired and cellLost may be set"))
	}
	return errs
}

func validateFence(f *Fence) field.ErrorList {
	var errs field.ErrorList
	spec := field.NewPath("spec")
	if f.Spec.MachineRef.Name == "" {
		errs = append(errs, field.Required(spec.Child("machineRef", "name"), ""))
	}
	if f.Spec.MachineRef.UID == "" {
		errs = append(errs, field.Required(spec.Child("machineRef", "uid"), ""))
	}
	if f.Spec.Epoch < 1 {
		errs = append(errs, field.Invalid(spec.Child("epoch"), f.Spec.Epoch, "must be at least 1"))
	}
	if b := f.Spec.BurnedUpToEpoch; b != 0 && b <= f.Spec.Epoch {
		errs = append(errs, field.Invalid(spec.Child("burnedUpToEpoch"), b, "must be above the fenced epoch, or unset"))
	}
	errs = append(errs, validateFenceDelegation(f)...)
	// One Fence per epoch of a Machine: its name says which, so a second
	// Fence for the same epoch can never be created.
	if want := fmt.Sprintf("%s.e%d", f.Spec.MachineRef.Name, f.Spec.Epoch); f.Name != want {
		errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), f.Name, "must be <spec.machineRef.name>.e<spec.epoch>, "+want))
	}
	if reasons := []FenceReason{FenceReasonHostLost, FenceReasonCellLost, FenceReasonManual}; !slices.Contains(reasons, f.Spec.Reason) {
		errs = append(errs, field.NotSupported(spec.Child("reason"), f.Spec.Reason, reasons))
	}
	// A lost host is fenced at its addresses, a live one never is. An operator may
	// ask for either (Manual): the lifecycle controller knows which.
	//
	// The exclusion of a lost cell's host is not required: a CellLost Fence exists
	// only once an operator confirmed it for the cell.
	if f.Spec.HostExclusionRequired && f.Spec.Reason == FenceReasonCellLost {
		errs = append(errs, field.Forbidden(spec.Child("hostExclusionRequired"), "only a HostLost or Manual Fence requires the exclusion of its host, not a "+string(f.Spec.Reason)+" one"))
	}
	if v, ok := f.Annotations[fenceAnnotationExclusion]; ok && strings.TrimSpace(v) == "" {
		errs = append(errs, field.Required(field.NewPath("metadata", "annotations").Key(fenceAnnotationExclusion), "say on what evidence the host cannot write any more"))
	}
	errs = append(errs, validateHostAddresses(f.Spec.HostAddresses, spec.Child("hostAddresses"))...)
	hosts := sets.New[HostReference]()
	for i, h := range f.Spec.LostHosts {
		p := spec.Child("lostHosts").Index(i)
		errs = append(errs, validateHostRef(h, p)...)
		if hosts.Has(h) {
			errs = append(errs, field.Duplicate(p, h))
		}
		hosts.Insert(h)
	}
	if f.Spec.CellLost && f.Spec.AssignmentRef != nil && f.Spec.DelegatedUpToEpoch == 0 {
		errs = append(errs, field.Forbidden(spec.Child("cellLost"), "only central calls a cell lost, and this Fence is a cell's"))
	}
	enforcers := sets.New[string]()
	networkEnforcers := 0
	for i, e := range f.Spec.Enforcers {
		p := spec.Child("enforcers").Index(i)
		for _, msg := range validation.IsQualifiedName(e) {
			errs = append(errs, field.Invalid(p, e, msg))
		}
		if enforcers.Has(e) {
			errs = append(errs, field.Duplicate(p, e))
		}
		enforcers.Insert(e)
		if !strings.HasPrefix(e, volumePoolEnforcerPrefix) {
			networkEnforcers++
		}
	}
	// A Fence never fences beyond the epochs it is for (its own, and the
	// burned ones above it), and fences what it lists through an enforcer
	// that answers for it.
	if n := f.Spec.Network; n != nil {
		p := spec.Child("network")
		if n.MachineUID != f.Spec.MachineRef.UID {
			errs = append(errs, field.Invalid(p.Child("machineUID"), n.MachineUID, "must be the fenced Machine's UID"))
		}
		// Up to the fenced epoch, or up to a burned migration target's above
		// it, which a recovery that ends the migration cuts off too: an epoch
		// a migration attempt took is never handed out again. The Fence says
		// how far the burned epochs go (burnedUpToEpoch), the Machine's
		// lastAttemptEpoch when it was made; never beyond. A Fence that ends a
		// delegation starts from the range's end instead.
		from := max(f.Spec.Epoch, f.Spec.DelegatedUpToEpoch)
		switch upTo := max(from, f.Spec.BurnedUpToEpoch); {
		case n.UpToEpoch < from:
			errs = append(errs, field.Invalid(p.Child("upToEpoch"), n.UpToEpoch, fmt.Sprintf("must be at least %d, the fenced epoch or the end of its delegated range", from)))
		case n.UpToEpoch > upTo:
			errs = append(errs, field.Invalid(p.Child("upToEpoch"), n.UpToEpoch,
				fmt.Sprintf("must be at most %d, the fenced epoch, the end of its delegated range, or the highest burned epoch above it (spec.burnedUpToEpoch)", upTo)))
		}
		if networkEnforcers == 0 {
			errs = append(errs, field.Invalid(p, "", "a fenced network needs at least one enforcer that is not a volume pool's"))
		}
		interfaces := sets.New[string]()
		for i, iface := range n.Interfaces {
			ip := p.Child("interfaces").Index(i)
			switch {
			case iface == "":
				errs = append(errs, field.Required(ip, ""))
			case interfaces.Has(iface):
				errs = append(errs, field.Duplicate(ip, iface))
			}
			interfaces.Insert(iface)
		}
		errs = append(errs, validateFenceNetworkPlugins(n, interfaces, enforcers, p.Child("plugins"))...)
	}
	// A Volume appears once per pool: a Fence derived while it moved
	// between pools lists it in each pool that holds an attachment of it.
	type poolVolume struct {
		uid  types.UID
		pool string
	}
	volumes := sets.New[poolVolume]()
	for i, v := range f.Spec.Volumes {
		p := spec.Child("volumes").Index(i)
		switch {
		case v.VolumeUID == "":
			errs = append(errs, field.Required(p.Child("volumeUID"), ""))
		case volumes.Has(poolVolume{v.VolumeUID, v.Pool}):
			errs = append(errs, field.Duplicate(p.Child("volumeUID"), v.VolumeUID))
		}
		volumes.Insert(poolVolume{v.VolumeUID, v.Pool})
		if v.UpToEpoch < 1 {
			errs = append(errs, field.Invalid(p.Child("upToEpoch"), v.UpToEpoch, "must be at least 1"))
		}
		for _, msg := range validation.IsDNS1123Label(v.Pool) {
			errs = append(errs, field.Invalid(p.Child("pool"), v.Pool, msg))
		}
		if !enforcers.Has(volumePoolEnforcerPrefix + v.Pool) {
			errs = append(errs, field.Invalid(p.Child("pool"), v.Pool, "spec.enforcers must name its enforcer, "+volumePoolEnforcerPrefix+v.Pool))
		}
	}
	reported := sets.New[string]()
	for i, e := range f.Status.Enforcers {
		p := field.NewPath("status", "enforcers").Index(i)
		switch {
		case e.Name == "":
			errs = append(errs, field.Required(p.Child("name"), ""))
		case reported.Has(e.Name):
			errs = append(errs, field.Duplicate(p.Child("name"), e.Name))
		default:
			for _, msg := range validation.IsQualifiedName(e.Name) {
				errs = append(errs, field.Invalid(p.Child("name"), e.Name, msg))
			}
		}
		reported.Insert(e.Name)
		switch e.Phase {
		case FenceEnforcerEnforced, FenceEnforcerFailed:
		default:
			errs = append(errs, field.NotSupported(p.Child("phase"), e.Phase,
				[]FenceEnforcerPhase{FenceEnforcerEnforced, FenceEnforcerFailed}))
		}
		if e.ObservedGeneration < 0 || e.ObservedGeneration > f.Generation {
			errs = append(errs, field.Invalid(p.Child("observedGeneration"), e.ObservedGeneration, fmt.Sprintf("must be a metadata.generation that the Fence had, at most %d", f.Generation)))
		}
	}
	return errs
}

func fenceComplete(f *Fence) bool {
	return slices.ContainsFunc(f.Status.Conditions, func(c metav1.Condition) bool {
		return c.Type == fenceConditionComplete && c.Status == metav1.ConditionTrue
	})
}

// validateFenceComplete: Complete stands in for every enforcer's confirmation. It may
// be set only once each enforcer that the Fence names reports that it enforced the
// present spec.
func validateFenceComplete(f *Fence) field.ErrorList {
	if !fenceComplete(f) {
		return nil
	}
	missing := sets.New(f.Spec.Enforcers...)
	for _, e := range f.Status.Enforcers {
		if e.Phase == FenceEnforcerEnforced && EntryCounts(e.ObservedGeneration, f.Generation) {
			missing.Delete(e.Name)
		}
	}
	if missing.Len() == 0 {
		return nil
	}
	return field.ErrorList{field.Invalid(field.NewPath("status", "conditions"), fenceConditionComplete,
		fmt.Sprintf("a Fence is Complete only once every enforcer reports Enforced for metadata.generation %d; not yet: %s", f.Generation, strings.Join(sets.List(missing), ", ")))}
}

// validateFenceEntries: of two overlapping passes of an enforcer, also in two
// processes, the one that read the older spec says nothing after the other did, and
// what was enforced for a spec stays so.
func validateFenceEntries(f, old *Fence) field.ErrorList {
	var errs field.ErrorList
	p := field.NewPath("status", "enforcers")
	for _, was := range old.Status.Enforcers {
		i := slices.IndexFunc(f.Status.Enforcers, func(e FenceEnforcerStatus) bool { return e.Name == was.Name })
		switch {
		case i < 0:
			errs = append(errs, field.Forbidden(p, "the entry of "+was.Name+" stays"))
		case f.Status.Enforcers[i].ObservedGeneration < was.ObservedGeneration:
			errs = append(errs, field.Forbidden(p.Index(i), fmt.Sprintf("%s reported for metadata.generation %d already", was.Name, was.ObservedGeneration)))
		case f.Status.Enforcers[i].ObservedGeneration == was.ObservedGeneration && was.Phase == FenceEnforcerEnforced && f.Status.Enforcers[i].Phase != FenceEnforcerEnforced:
			errs = append(errs, field.Forbidden(p.Index(i), fmt.Sprintf("%s reported Enforced for metadata.generation %d: that stays", was.Name, was.ObservedGeneration)))
		}
	}
	return errs
}

// validateFenceNetworkPlugins checks a Fence's network plugins, when set: each
// plugin is one of the Fence's enforcers and lists an interface once, and
// each of the Fence's interfaces belongs to at least one plugin: to every
// plugin with a grant on it (a class change between epochs can give it
// two).
func validateFenceNetworkPlugins(n *FenceNetwork, interfaces, enforcers sets.Set[string], p *field.Path) field.ErrorList {
	if len(n.Plugins) == 0 {
		return nil
	}
	var errs field.ErrorList
	plugins, covered := sets.New[string](), sets.New[string]()
	for i, c := range n.Plugins {
		cp := p.Index(i)
		switch {
		case !enforcers.Has(c.Plugin):
			errs = append(errs, field.Invalid(cp.Child("plugin"), c.Plugin, "must be an enforcer of the Fence"))
		case plugins.Has(c.Plugin):
			errs = append(errs, field.Duplicate(cp.Child("plugin"), c.Plugin))
		}
		plugins.Insert(c.Plugin)
		seen := sets.New[string]()
		for j, iface := range c.Interfaces {
			ip := cp.Child("interfaces").Index(j)
			switch {
			case !interfaces.Has(iface):
				errs = append(errs, field.Invalid(ip, iface, "must be an interface of spec.network.interfaces"))
			case seen.Has(iface):
				errs = append(errs, field.Duplicate(ip, iface))
			}
			seen.Insert(iface)
			covered.Insert(iface)
		}
	}
	if missing := interfaces.Difference(covered); missing.Len() > 0 {
		errs = append(errs, field.Invalid(p, sets.List(missing), "every interface belongs to a plugin"))
	}
	return errs
}
