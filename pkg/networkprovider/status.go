// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"bytes"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// grantFacts are what a grant's status says beyond its phase: whether it can
// be held from two hosts (Constrain's answer), the epochs the library
// promoted and committed it at, and the binding it committed. They are
// written with every status apply, which removes what its manager owns and
// leaves out.
type grantFacts struct {
	liveMigration                 bool
	promotedEpoch, committedEpoch int64
	// committedBinding is the binding it was committed with, nil for none.
	committedBinding *runtimev1alpha1.NetworkBinding
	// delegated is a base grant's Delegated condition, nil before the first
	// answer.
	delegated *metav1.Condition
}

// equal reports whether f and o say the same.
func (f grantFacts) equal(o grantFacts) bool {
	return f.liveMigration == o.liveMigration && f.promotedEpoch == o.promotedEpoch && f.committedEpoch == o.committedEpoch &&
		equality.Semantic.DeepEqual(f.committedBinding, o.committedBinding) && equality.Semantic.DeepEqual(f.delegated, o.delegated)
}

// factsOf returns the facts na shows.
func factsOf(na *runtimev1alpha1.NetworkAttachment) grantFacts {
	return grantFacts{
		liveMigration:    na.Status.LiveMigration,
		promotedEpoch:    na.Status.PromotedEpoch,
		committedEpoch:   na.Status.CommittedEpoch,
		committedBinding: na.Status.CommittedBinding,
		delegated:        meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionDelegated),
	}
}

// pending is an unplaced grant's Ready condition.
func pending() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPending, Message: "waiting for the scheduler to place the grant"}
}

// prepared is the Ready condition of a grant the provider prepared, which
// waits for its host to report where it plumbed it.
func prepared() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
		Message: "the grant is prepared; it is committed once its host reports where it plumbed it"}
}

// committed is the Ready condition of a grant committed with its binding:
// MigrationTarget while it is a live migration's target, held beside the
// active holder until it is promoted.
func committed(na *runtimev1alpha1.NetworkAttachment) metav1.Condition {
	if na.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget {
		return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonMigrationTarget,
			Message: fmt.Sprintf("committed at epoch %d with its host's binding, as a live migration's target", na.Spec.Epoch)}
	}
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
		Message: fmt.Sprintf("committed at epoch %d with its host's binding", na.Spec.Epoch)}
}

// notReady is a Ready=False condition.
func notReady(reason, message string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// stamp completes ready as the Ready condition of an object at generation:
// it keeps prev's lastTransitionTime while the status holds, and takes now
// when it flips. It reports whether prev already shows exactly that.
func stamp(ready *metav1.Condition, prev *metav1.Condition, generation int64, now metav1.Time) bool {
	ready.Type = runtimev1alpha1.ConditionReady
	ready.ObservedGeneration = generation
	ready.LastTransitionTime = now
	if prev == nil || prev.Status != ready.Status {
		return false
	}
	ready.LastTransitionTime = prev.LastTransitionTime
	return prev.Reason == ready.Reason && prev.Message == ready.Message && prev.ObservedGeneration == ready.ObservedGeneration
}

// GrantStatus returns the status the library owns on na, in one apply
// guarded by na's UID and resourceVersion, under FieldManager:
//   - its phase
//   - its allowed topology
//   - its context, when there is one
//   - its Ready condition, stamped with na's generation (see stamp)
//   - and facts (see grantFacts)
//
// The binding is left out: it is the computelet's on the pool copy and the
// broker's in central. A false or zero fact, and an empty context, are left
// out too, which removes them. Every caller passes values na shows unless a
// call just changed them; the resourceVersion makes sure those are the
// stored ones. GrantStatus returns nil when na already shows exactly that.
func GrantStatus(na *runtimev1alpha1.NetworkAttachment, phase runtimev1alpha1.GrantPhase, topology []metav1.LabelSelector, grantContext []byte,
	ready metav1.Condition, facts grantFacts, now metav1.Time) *runtimeac.NetworkAttachmentApplyConfiguration {
	prev := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady)
	sameTopology := len(na.Status.AllowedTopology) == len(topology) &&
		(len(topology) == 0 || equality.Semantic.DeepEqual(na.Status.AllowedTopology, topology))
	if stamp(&ready, prev, na.Generation, now) && na.Status.Phase == phase && sameTopology &&
		bytes.Equal(na.Status.Context, grantContext) && facts.equal(factsOf(na)) {
		return nil
	}
	status := runtimeac.NetworkAttachmentStatus().WithPhase(phase)
	for _, c := range []*metav1.Condition{&ready, facts.delegated} {
		if c != nil {
			status.WithConditions(metav1ac.Condition().
				WithType(c.Type).
				WithStatus(c.Status).
				WithReason(c.Reason).
				WithMessage(c.Message).
				WithObservedGeneration(c.ObservedGeneration).
				WithLastTransitionTime(c.LastTransitionTime))
		}
	}
	for i := range topology {
		status.WithAllowedTopology(applyutil.LabelSelector(&topology[i]))
	}
	if len(grantContext) > 0 {
		status.WithContext(grantContext...)
	}
	if facts.liveMigration {
		status.WithLiveMigration(true)
	}
	if facts.promotedEpoch > 0 {
		status.WithPromotedEpoch(facts.promotedEpoch)
	}
	if facts.committedEpoch > 0 {
		status.WithCommittedEpoch(facts.committedEpoch)
	}
	if b := facts.committedBinding; b != nil {
		status.WithCommittedBinding(runtimeac.NetworkBinding().WithData(b.Data...).WithEpoch(b.Epoch))
	}
	apply := runtimeac.NetworkAttachment(na.Name, na.Namespace).
		WithUID(na.UID).
		WithStatus(status)
	if na.ResourceVersion != "" {
		apply.WithResourceVersion(na.ResourceVersion)
	}
	return apply
}

// HeldGrant reports whether an earlier outcome stops the library from
// committing or delegating na: its epoch is over (STALE_EPOCH or FENCED, its
// delegation ended, or above the delegation's range; recovery moves the
// Machine to a new epoch, with new grants), or it was found invalid at its
// current generation. A held grant is still withdrawn as it goes. A
// conflict holds nothing: it is retried after the resync interval. Neither
// does what the backend finds invalid in a delegated Machine's grant: its spec
// never changes, and the cause may be the provider's configuration. A hook's
// ErrInvalid holds a base grant, which then shows no Delegated=False/Invalid.
func HeldGrant(na *runtimev1alpha1.NetworkAttachment) bool {
	c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady)
	if c == nil || c.Status != metav1.ConditionFalse {
		return false
	}
	switch c.Reason {
	case runtimev1alpha1.ReasonSuperseded, runtimev1alpha1.ReasonDelegationEnded, runtimev1alpha1.ReasonDelegatedRangeExceeded:
		return true
	case runtimev1alpha1.ReasonInvalid:
		d := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionDelegated)
		return c.ObservedGeneration == na.Generation && na.Spec.AssignmentRef == nil && (d == nil || d.Reason != runtimev1alpha1.ReasonInvalid)
	default:
		return false
	}
}
