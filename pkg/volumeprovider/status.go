// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"bytes"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// available is a Volume's Ready condition once it is Available.
func available() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: storagev1alpha1.ReasonReady, Message: "the volume is available"}
}

// granted is a VolumeAttachment's Ready condition once it is published.
func granted() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady, Message: "the volume is published to the attachment"}
}

// grantedAsTarget is a VolumeAttachment's Ready condition once it is
// published as a live migration's target. It is not what a later Promote
// goes by (see PromoteOnConflict): a failed pass overwrites it.
func grantedAsTarget() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonMigrationTarget,
		Message: "the volume is published to the attachment as a live migration's target"}
}

// grantFacts are what a VolumeAttachment's status says beyond its
// publication: whether a live migration can hold it from two hosts (see
// LiveMigration), why not, the epoch it was promoted at, its host's
// authorization, how the holder before it ended, and a base grant's Delegated
// condition, nil before the first answer.
type grantFacts struct {
	liveMigration bool
	refusal       runtimev1alpha1.LiveMigrationRefusal
	promotedEpoch int64
	authorization authorization
	handover      *runtimev1alpha1.VolumeHandover
	delegated     *metav1.Condition
}

// factsOf returns the facts va shows.
func factsOf(va *runtimev1alpha1.VolumeAttachment) grantFacts {
	return grantFacts{liveMigration: va.Status.LiveMigration, refusal: va.Status.LiveMigrationRefusal, promotedEpoch: va.Status.PromotedEpoch,
		handover: va.Status.Handover, authorization: authorizationOf(va), delegated: meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionDelegated)}
}

func (f grantFacts) equal(o grantFacts) bool {
	return f.liveMigration == o.liveMigration && f.refusal == o.refusal && f.promotedEpoch == o.promotedEpoch && f.authorization.equal(o.authorization) &&
		equality.Semantic.DeepEqual(f.handover, o.handover) && equality.Semantic.DeepEqual(f.delegated, o.delegated)
}

// PromoteOnConflict reports whether publishErr, from an ACTIVE Publish of
// va, calls for a Promote: it is CONFLICT or MODE_CONFLICT, and va was not
// promoted at its epoch yet. The backend answers so to the ACTIVE Publish of
// a holder it still holds as an unpromoted MIGRATION_TARGET: a target
// publication whose mode turned Active.
//
// Decision: the backend's answer, not a mark in va's status, says a holder
// is an unpromoted target. Ready's MigrationTarget reason is overwritten by
// any failed pass, and the status has no field for "published as a target
// at epoch E". A conflict of any other cause gets a Promote the backend
// refuses, as va holds no target at its epoch, and keeps its Conflict.
// What the backend's answer can't tell is a promote that went through while
// its promotedEpoch was never written (the volumeprovider stopped in between):
// the next ACTIVE Publish succeeds. The handover that va shows since it was
// published as a target tells it (see settleHandover).
func PromoteOnConflict(va *runtimev1alpha1.VolumeAttachment, publishErr error) bool {
	return publishErr != nil && va.Spec.Mode == runtimev1alpha1.GrantModeActive && va.Status.PromotedEpoch < va.Spec.Epoch &&
		computelet.Classify(publishErr) == computelet.Conflict
}

// pendingPlacement is a constrained VolumeAttachment's Ready condition while
// the scheduler has not placed it.
func pendingPlacement() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonPending, Message: "waiting for the scheduler to place the attachment"}
}

// notReady is a Ready=False condition.
func notReady(reason, message string) metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// stamp completes ready, the Ready condition unless it has another type, as
// a condition of an object at generation: it keeps prev's
// lastTransitionTime while the status holds, and takes now when it flips.
// It reports whether prev already shows exactly that.
func stamp(ready *metav1.Condition, prev *metav1.Condition, generation int64, now metav1.Time) bool {
	if ready.Type == "" {
		ready.Type = storagev1alpha1.ConditionReady
	}
	ready.ObservedGeneration = generation
	ready.LastTransitionTime = now
	if prev == nil || prev.Status != ready.Status {
		return false
	}
	ready.LastTransitionTime = prev.LastTransitionTime
	return prev.Reason == ready.Reason && prev.Message == ready.Message && prev.ObservedGeneration == ready.ObservedGeneration
}

// conditionOf is the condition c applies. Read it before the apply: the
// apply's response overwrites c.
func conditionOf(c metav1ac.ConditionApplyConfiguration) metav1.Condition {
	return metav1.Condition{
		Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message,
		ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: *c.LastTransitionTime,
	}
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

// CurrentPhase is vol's phase, Pending while it has none.
func CurrentPhase(vol *storagev1alpha1.Volume) storagev1alpha1.VolumePhase {
	if vol.Status.Phase == "" {
		return storagev1alpha1.VolumePhasePending
	}
	return vol.Status.Phase
}

// CurrentCapacity is vol's reported capacity, zero while it has none.
func CurrentCapacity(vol *storagev1alpha1.Volume) resource.Quantity {
	if vol.Status.Capacity == nil {
		return *resource.NewQuantity(0, resource.BinarySI)
	}
	return vol.Status.Capacity.DeepCopy()
}

// VolumeStatus returns the status the volumeprovider owns on vol: its phase,
// capacity, handle and Ready condition, in one apply guarded by vol's UID
// and resourceVersion.
//
// Status applies track field ownership: an apply removes the fields its
// manager owns and leaves out, and leaves other managers' fields alone. So
// every owned field is set explicitly, and the volume scheduler's
// volumePoolRef and Scheduled, and the instance controller's
// attachmentEpoch, are left out. The values not taken from an ERI answer
// are vol's own; the resourceVersion makes sure they are the stored ones,
// not a stale cache's (see errStale).
//
// Ready is stamped with vol's generation and keeps its lastTransitionTime
// unless its status flips. VolumeStatus returns nil when vol already shows
// exactly that.
func VolumeStatus(vol *storagev1alpha1.Volume, phase storagev1alpha1.VolumePhase, capacity resource.Quantity, handle string, ready metav1.Condition, now metav1.Time) *storageac.VolumeApplyConfiguration {
	prev := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
	if stamp(&ready, prev, vol.Generation, now) && vol.Status.Phase == phase && vol.Status.Handle == handle &&
		vol.Status.Capacity != nil && vol.Status.Capacity.Cmp(capacity) == 0 {
		return nil
	}
	apply := storageac.Volume(vol.Name, vol.Namespace).
		WithUID(vol.UID).
		WithStatus(storageac.VolumeStatus().
			WithPhase(phase).
			WithCapacity(capacity).
			WithHandle(handle).
			WithConditions(conditionApply(ready)))
	if vol.ResourceVersion != "" {
		apply.WithResourceVersion(vol.ResourceVersion)
	}
	return apply
}

// GrantStatus returns the status the volumeprovider owns on va, in one apply
// guarded by va's UID and resourceVersion:
//   - its phase
//   - its allowed topology, the pool's reachability as the only term
//   - its context, when there is one
//   - its Ready condition
//   - and facts (see grantFacts), its authorization and Authorized
//     condition among them
//
// An empty context is left out, which removes the one the volumeprovider
// wrote. Every caller passes either the connection Publish just returned, or
// va's own context, which the resourceVersion makes sure is the stored one
// (see VolumeStatus): a grant superseded or constrained again keeps its
// context. Ready is stamped as in VolumeStatus. GrantStatus returns nil when
// va already shows exactly that.
func GrantStatus(va *runtimev1alpha1.VolumeAttachment, phase runtimev1alpha1.GrantPhase, topology metav1.LabelSelector, grantContext []byte, ready metav1.Condition, facts grantFacts, now metav1.Time) *runtimeac.VolumeAttachmentApplyConfiguration {
	prev := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
	sameTopology := len(va.Status.AllowedTopology) == 1 && equality.Semantic.DeepEqual(va.Status.AllowedTopology[0], topology)
	if stamp(&ready, prev, va.Generation, now) && va.Status.Phase == phase && sameTopology && bytes.Equal(va.Status.Context, grantContext) &&
		factsOf(va).equal(facts) {
		return nil
	}
	status := runtimeac.VolumeAttachmentStatus().
		WithPhase(phase).
		WithAllowedTopology(applyutil.LabelSelector(&topology)).
		WithConditions(conditionApply(ready))
	if len(grantContext) > 0 {
		status.WithContext(grantContext...)
	}
	// A false or zero fact is left out, which removes it.
	if facts.liveMigration {
		status.WithLiveMigration(true)
	}
	if facts.refusal != "" {
		status.WithLiveMigrationRefusal(facts.refusal)
	}
	if facts.promotedEpoch > 0 {
		status.WithPromotedEpoch(facts.promotedEpoch)
	}
	if h := facts.handover; h != nil {
		status.WithHandover(runtimeac.VolumeHandover().WithSource(h.Source).WithComplete(h.Complete))
	}
	if a := facts.authorization.granted; a != nil {
		status.WithAuthorization(runtimeac.VolumeAuthorization().
			WithBindingRevision(a.BindingRevision).
			WithHostRef(runtimeac.HostReference().WithName(a.HostRef.Name).WithUID(a.HostRef.UID)).
			WithCredential(a.Credential...))
	}
	for _, c := range []*metav1.Condition{facts.authorization.condition, facts.delegated} {
		if c != nil {
			status.WithConditions(conditionApply(*c))
		}
	}
	apply := runtimeac.VolumeAttachment(va.Name, va.Namespace).
		WithUID(va.UID).
		WithStatus(status)
	if va.ResourceVersion != "" {
		apply.WithResourceVersion(va.ResourceVersion)
	}
	return apply
}

// HeldVolume reports whether an earlier outcome stops the volumeprovider from
// calling the backend for vol, until its generation changes:
//   - it was found invalid at its current generation
//   - its import failed: Failed with SourceTooLarge, SourceRejected or
//     SourcePullFailed. The backend's FAILED is final and the source
//     immutable; a Volume whose pull Secret does not give the credentials
//     keeps its phase, and is not held.
//
// An expansion its class refused (see ExpansionRefused) holds nothing: it
// depends on the class, not on vol, so it is checked again on every pass,
// and a change of the class enqueues vol.
func HeldVolume(vol *storagev1alpha1.Volume) bool {
	c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
	if c == nil || c.Status != metav1.ConditionFalse || c.ObservedGeneration != vol.Generation {
		return false
	}
	switch c.Reason {
	case storagev1alpha1.ReasonInvalid:
		return c.Message != ExpansionRefused(vol.Spec.VolumeClassRef.Name)
	case storagev1alpha1.ReasonSourceTooLarge, storagev1alpha1.ReasonSourceRejected, storagev1alpha1.ReasonSourcePullFailed:
		return vol.Status.Phase == storagev1alpha1.VolumePhaseFailed
	default:
		return false
	}
}

// ExpansionRefused is the message of the Ready=False/Invalid a Volume shows
// while its class does not allow it to grow.
func ExpansionRefused(class string) string {
	return fmt.Sprintf("VolumeClass %s does not allow expansion", class)
}

// HeldGrant reports whether an earlier outcome stops the volumeprovider from
// publishing or delegating va: its epoch is over (superseded, its delegation
// ended, or above the delegation's range), or central found it invalid at its
// current generation. A held grant is still unpublished on delete.
//
// What a delegated Machine's grant got InvalidArgument for is asked again: its
// spec never changes, and the cause may be the provider's configuration.
func HeldGrant(va *runtimev1alpha1.VolumeAttachment) bool {
	c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
	if c == nil || c.Status != metav1.ConditionFalse {
		return false
	}
	switch c.Reason {
	case runtimev1alpha1.ReasonSuperseded, runtimev1alpha1.ReasonDelegationEnded, runtimev1alpha1.ReasonDelegatedRangeExceeded:
		return true
	case runtimev1alpha1.ReasonInvalid:
		return c.ObservedGeneration == va.Generation && va.Spec.Delegation == nil && va.Spec.AssignmentRef == nil
	default:
		return false
	}
}

// PoolClasses returns, sorted, the names of the classes whose provisioner is provisioner.
func PoolClasses(classes []storagev1alpha1.VolumeClass, provisioner string) []string {
	var names []string
	for i := range classes {
		if classes[i].Spec.Provisioner == provisioner {
			names = append(names, classes[i].Name)
		}
	}
	slices.Sort(names)
	return names
}

// PoolAllocated sums the sizes of the Volumes placed on pool that have not
// failed: the bytes the pool accounts for, as the volume scheduler counts them.
func PoolAllocated(vols []storagev1alpha1.Volume, pool string) int64 {
	var allocated int64
	for i := range vols {
		v := &vols[i]
		if ref := v.Status.VolumePoolRef; ref != nil && ref.Name == pool && v.Status.Phase != storagev1alpha1.VolumePhaseFailed {
			allocated += v.Spec.Size.Value()
		}
	}
	return allocated
}

// PoolReady is a VolumePool's Ready condition after an endpoint check that returned err.
func PoolReady(err error) metav1.Condition {
	if err != nil {
		return notReady(storagev1alpha1.ReasonEndpointsUnavailable, err.Error())
	}
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: storagev1alpha1.ReasonReady,
		Message: "the VolumeRuntime endpoint passed its probe and contract check"}
}

// PoolStatus returns the whole status the volumeprovider reports for pool:
//   - the classes it serves
//   - its capacity in bytes: total, allocated, and available = total −
//     allocated, never negative
//   - its reachability
//   - the capabilities the endpoint check gave (see PoolCapabilities); a
//     failed check changes only Ready, and keeps the last ones
//   - Ready after the endpoint check that returned checkErr, stamped with the
//     pool's generation, keeping its lastTransitionTime while its status holds
func PoolStatus(pool *storagev1alpha1.VolumePool, classes []string, total, allocated int64, reachableFrom metav1.LabelSelector, capabilities []string, checkErr error, now metav1.Time) storagev1alpha1.VolumePoolStatus {
	ready := PoolReady(checkErr)
	stamp(&ready, meta.FindStatusCondition(pool.Status.Conditions, storagev1alpha1.ConditionReady), pool.Generation, now)
	status := storagev1alpha1.VolumePoolStatus{
		Capacity: storagev1alpha1.VolumePoolCapacity{
			Total:     *resource.NewQuantity(total, resource.BinarySI),
			Allocated: *resource.NewQuantity(allocated, resource.BinarySI),
			Available: *resource.NewQuantity(max(0, total-allocated), resource.BinarySI),
		},
		ReachableFrom: reachableFrom.DeepCopy(),
		Conditions:    []metav1.Condition{ready},
	}
	if checkErr != nil {
		capabilities = pool.Status.Capabilities
	}
	if len(capabilities) > 0 {
		status.Capabilities = slices.Clone(capabilities)
	}
	for _, c := range classes {
		status.Classes = append(status.Classes, storagev1alpha1.VolumePoolClassStatus{Name: c})
	}
	return status
}
