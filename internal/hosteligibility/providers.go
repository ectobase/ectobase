// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hosteligibility

import (
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// ProviderNeed is a provider a placement needs on a host (design §4.26
// item 4): the host's machine runtime, the storage provider of each volume
// grant (its spec.storageProviderRef), the plugin of each network grant.
// UID is the provider's registration: a VolumePool's, a NetworkPlugin's, or,
// for the machine runtime, the Host's. A need without one, of a grant that
// names no registered provider, is met by no host.
type ProviderNeed struct {
	Kind runtimev1alpha1.ProviderKind
	Name string
	UID  types.UID
	// RequireExclusion: the workload needs an exclusion guarantee of the
	// provider, so NotProvided does not satisfy it (no workload sets it
	// yet: WorkloadRequirementsSatisfied is a policy input).
	RequireExclusion bool
}

func (n ProviderNeed) String() string { return string(n.Kind) + " " + n.Name }

// Misfit is why a host cannot take a placement for one of its providers.
type Misfit struct {
	Need    ProviderNeed
	Reason  string
	Message string
}

func (m *Misfit) Error() string { return fmt.Sprintf("%s: %s: %s", m.Need, m.Reason, m.Message) }

// Reasons a provider makes a host a misfit.
const (
	ReasonNotRegistered    = "ProviderNotRegistered"
	ReasonNoReport         = "NoProviderReport"
	ReasonStaleReport      = "StaleProviderReport"
	ReasonProviderNotReady = "ProviderNotReady"
	ReasonUndeclared       = "ExclusionUndeclared"
	ReasonIntegrity        = "FenceIntegrityUnhealthy"
	ReasonNoExclusion      = "ExclusionNotProvided"
)

// ProvidersEligible decides the providers part of a host's eligibility
// (user decision 2026-12-20; design §4.26 items 1, 2; FI1): for every need,
//
//	Eligible = CurrentReport AND Ready AND
//	  (FenceIntegrityNotApplicable OR FenceIntegrityHealthy) AND
//	  WorkloadRequirementsSatisfied
//
// A report is current when it exists for the host's current incarnation
// (by name, spec and observed UID), at its spec's generation. Its provider's
// declaration decides whether fence integrity applies: Provided needs
// FenceIntegrityHealthy=True, NotProvided needs none (unless the workload
// requires an exclusion guarantee), and no declaration fails closed. A need
// without a registration has no report to look for and blocks too. Ready
// must be True: False, Unknown (ReflectionLost, ProviderUnavailable) and
// missing all block. cell is the UID of the
// host's ComputeCell; reports holds the host's reports by name. It returns
// nil when every need holds, else the first misfit.
func ProvidersEligible(cell types.UID, host *runtimev1alpha1.Host, needs []ProviderNeed, reports map[string]*runtimev1alpha1.HostProviderStatus) *Misfit {
	for _, n := range needs {
		if n.UID == "" {
			return &Misfit{Need: n, Reason: ReasonNotRegistered, Message: "the provider is not registered, or the grant does not name its registration yet"}
		}
		r := reports[runtimev1alpha1.HostProviderStatusName(cell, host.UID, n.Kind, n.UID)]
		if r == nil {
			return &Misfit{Need: n, Reason: ReasonNoReport, Message: "no report of the provider for this host incarnation"}
		}
		if m := reportEligible(host, n, r); m != nil {
			return m
		}
	}
	return nil
}

func reportEligible(host *runtimev1alpha1.Host, n ProviderNeed, r *runtimev1alpha1.HostProviderStatus) *Misfit {
	misfit := func(reason, format string, args ...any) *Misfit {
		return &Misfit{Need: n, Reason: reason, Message: fmt.Sprintf(format, args...)}
	}
	switch {
	case r.Spec.HostRef.UID != host.UID || r.Status.ObservedHostUID != host.UID:
		return misfit(ReasonStaleReport, "the report is not of the host's current incarnation %s", host.UID)
	case r.Status.ObservedGeneration != r.Generation || r.Generation == 0:
		return misfit(ReasonStaleReport, "the provider has not assessed the report's generation %d", r.Generation)
	}
	ready := meta.FindStatusCondition(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)
	if ready == nil || ready.Status != metav1.ConditionTrue {
		reason, msg := "no Ready condition", ""
		if ready != nil {
			reason, msg = ready.Reason, ready.Message
		}
		return misfit(ReasonProviderNotReady, "Ready is not True: %s %s", reason, msg)
	}
	switch r.Status.ExclusionGuarantee {
	case runtimev1alpha1.ExclusionProvided:
		if !meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionFenceIntegrityHealthy) {
			return misfit(ReasonIntegrity, "the provider gives an exclusion guarantee and its fence integrity for the host is not healthy")
		}
	case runtimev1alpha1.ExclusionNotProvided:
		if n.RequireExclusion {
			return misfit(ReasonNoExclusion, "the workload needs an exclusion guarantee the provider does not give")
		}
	default:
		return misfit(ReasonUndeclared, "the provider declares no exclusion guarantee, nor that it gives none")
	}
	return nil
}

// Serves reports whether reports find the provider named name of kind eligible, as
// ProvidersEligible does, on one of hosts, by their UIDs.
func Serves(kind runtimev1alpha1.ProviderKind, name string, hosts sets.Set[types.UID], reports []runtimev1alpha1.HostProviderStatus) bool {
	return slices.ContainsFunc(reports, func(r runtimev1alpha1.HostProviderStatus) bool {
		p, on := r.Spec.ProviderRef, r.Spec.HostRef.UID
		return p.Kind == kind && p.Name == name && hosts.Has(on) &&
			reportEligible(&runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{UID: on}}, ProviderNeed{Kind: kind, Name: name, UID: p.UID}, &r) == nil
	})
}

// Declares reports whether reports say that the provider named name of kind, registered
// as uid (whatever registration if ""), can cut off a lost host. Who recovers a Machine
// asks before the epoch is ended, as nothing but the host's word ends the wait of a
// Fence that such a provider cannot enforce.
//
// That is a property of the provider, so its last word counts. A report may be old, of
// another host, or of a provider that is away: Provided is Provided, unless a report that
// is current for its Host says NotProvided. A wrong yes costs no safety, as the Fence then
// waits. known is false while no report says either.
func Declares(kind runtimev1alpha1.ProviderKind, name string, uid types.UID, reports []runtimev1alpha1.HostProviderStatus) (provided, known bool) {
	for i := range reports {
		r := &reports[i]
		if p := r.Spec.ProviderRef; p.Kind != kind || p.Name != name || uid != "" && p.UID != uid {
			continue
		}
		switch r.Status.ExclusionGuarantee {
		case runtimev1alpha1.ExclusionProvided:
			provided, known = true, true
		case runtimev1alpha1.ExclusionNotProvided:
			known = true
			ready := meta.FindStatusCondition(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady)
			if r.Status.ObservedGeneration == r.Generation && ready != nil && ready.Status != metav1.ConditionUnknown {
				return false, true
			}
		}
	}
	return provided, known
}
