// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// The end of a live migration, for one volume (M5 contracts 13.6). Central has
// committed: the target's grant is Active, and its Promote answers
// RELEASE_REQUIRED while the source is still a holder. The source's host lets
// go by itself, and its statement comes with the source's grant.
//
// Only here does the library fence without being told to. The guest stands
// still, so it does not wait for longer than the deadline. That bounds the
// downtime and nothing else: what keeps the source from writing is its release
// or the Fence. A move without a running guest waits (release).

// reasonHandover is the reason of the Fence that ends a source.
const reasonHandover = "LiveHandover"

// handovers remembers when each target was first found waiting for its source.
// A restart forgets it, and the deadline starts again: the pause may then be
// longer than the deadline.
type handovers struct {
	mu    sync.Mutex
	since map[types.UID]time.Time
	now   func() time.Time // time.Now, but for tests
}

// left is how much of deadline target has, from the first call for it on.
func (h *handovers) left(target types.UID, deadline time.Duration) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now
	if h.now != nil {
		now = h.now
	}
	if h.since == nil {
		h.since = map[types.UID]time.Time{}
	}
	first, ok := h.since[target]
	if !ok {
		first = now()
		h.since[target] = first
	}
	return deadline - now().Sub(first)
}

func (h *handovers) forget(target types.UID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.since, target)
}

// waitingForRelease is the end of a pass over a target whose source did not let
// go yet: it is looked at again once the source's grant changed, or after left.
type waitingForRelease struct {
	cause error
	left  time.Duration
}

func (w *waitingForRelease) Error() string {
	return "waiting for the source to let go: " + w.cause.Error()
}

func releaseMissing(err error) bool {
	return eristatus.Reason(err) == eristatus.ReasonReleaseRequired
}

func releaseUnsure(err error) bool {
	return eristatus.Reason(err) == eristatus.ReasonReleaseUnsure
}

// undecided reports whether h leaves open how the source ended. What an earlier
// pass wrote before it called the backend is decided, whatever came of the call.
func undecided(h *runtimev1alpha1.VolumeHandover) bool {
	return h == nil || h.Source == runtimev1alpha1.HandoverPending
}

// handOver promotes va, and ends the holders before it if the backend asks for
// that: by their hosts' statements, or by a Fence if one says UNSURE or is
// missing at the deadline. That they end is on va before the Promote that
// follows, so that no crash loses it.
//
// Only that Promote shows whether there was a holder without a grant, for whose
// writes nobody can vouch. Until it went through, va says that the volume is not
// complete, and a later pass that finds this there leaves it so: it cannot tell
// whether the Promote was refused.
func (r *grantReconciler) handOver(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts *grantFacts, promote func() error) error {
	first := undecided(facts.handover)
	err := promote()
	if !releaseMissing(err) {
		return err
	}
	left := r.handovers.left(va.UID, r.handoverDeadline)
	ended, err := r.endEarlier(ctx, va)
	if err == nil {
		if err := r.recordHandover(ctx, va, facts, ended.Source); err != nil {
			return err
		}
		if err = promote(); err == nil {
			facts.handover = &runtimev1alpha1.VolumeHandover{Source: facts.handover.Source, Complete: first && ended.Complete}
			return nil
		}
	}
	switch {
	case releaseUnsure(err) || releaseMissing(err) && left <= 0:
	case releaseMissing(err):
		return &waitingForRelease{cause: err, left: left}
	default:
		return err
	}
	ctrl.LoggerFrom(ctx).Info("fencing a live migration's source: it did not let go of the volume", "upToEpoch", va.Spec.Epoch-1, "reason", err.Error())
	if err := r.recordHandover(ctx, va, facts, runtimev1alpha1.HandoverFenced); err != nil {
		return err
	}
	fence := &volumeruntimev1alpha1.FenceRequest{VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID], UpToEpoch: va.Spec.Epoch - 1, Reason: reasonHandover}
	if _, err := eriCall(ctx, r.callTimeout, r.volumes.Fence, fence); err != nil {
		return fmt.Errorf("fencing the source: %w", err)
	}
	return promote()
}

// recordHandover writes on va that its source ends so, and that the volume is
// not complete, with what va shows otherwise. A Fence is never taken back.
func (r *grantReconciler) recordHandover(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts *grantFacts, source runtimev1alpha1.HandoverEnd) error {
	if h := facts.handover; h != nil && h.Source == runtimev1alpha1.HandoverFenced {
		source = h.Source
	}
	facts.handover = &runtimev1alpha1.VolumeHandover{Source: source}
	ready := pendingPlacement()
	if c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady); c != nil {
		ready = *c
	}
	return r.setStatus(ctx, va, va.Status.Phase, va.Status.Context, ready, *facts)
}

// settleHandover completes facts for va, published Active, if it was a live
// migration's target. Its promotion may be an earlier pass's that never wrote
// it, and the source may have ended before: released by its own grant, or
// fenced by another. Then the backend is asked again how, by the grants, which
// changes nothing. Without a grant, or an answer, nobody can tell.
func (r *grantReconciler) settleHandover(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts *grantFacts) error {
	if va.Spec.Mode != runtimev1alpha1.GrantModeActive || facts.handover == nil {
		return nil
	}
	if undecided(facts.handover) {
		ended, err := r.endEarlier(ctx, va)
		if err != nil {
			if computelet.Classify(err) == computelet.Transient && !releaseMissing(err) && !releaseUnsure(err) {
				return fmt.Errorf("asking how the source ended: %w", err)
			}
			ended = runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverUnknown}
		}
		facts.handover = &ended
	}
	facts.promotedEpoch = va.Spec.Epoch
	return nil
}

// endEarlier releases the holders of va's volume from before va, by their
// grants, and says how they ended. Repeated, the backend answers the same. An
// error is the first refusal, an UNSURE one before others.
func (r *grantReconciler) endEarlier(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) (runtimev1alpha1.VolumeHandover, error) {
	earlier, err := r.earlierGrants(ctx, va)
	if err != nil {
		return runtimev1alpha1.VolumeHandover{}, err
	}
	known, fenced, complete := len(earlier) > 0, false, true
	var refused error
	for _, g := range earlier {
		req, err := UnpublishRequest(g)
		if err != nil {
			return runtimev1alpha1.VolumeHandover{}, err
		}
		resp, err := eriCall(ctx, r.callTimeout, r.volumes.Unpublish, req)
		if ignoreERINotFound(err) != nil {
			if refused == nil || releaseUnsure(err) {
				refused = fmt.Errorf("releasing %s: %w", g.Name, err)
			}
			continue
		}
		known = known && err == nil
		fenced = fenced || resp.GetFenced()
		complete = complete && vouched(resp)
	}
	if refused != nil {
		return runtimev1alpha1.VolumeHandover{}, refused
	}
	ended := runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: known && complete}
	switch {
	case fenced:
		ended.Source = runtimev1alpha1.HandoverFenced
	case !known:
		ended.Source = runtimev1alpha1.HandoverUnknown
	}
	return ended, nil
}

// vouched reports whether an attachment's host said that every write its guest
// was told is done is in the volume.
func vouched(resp *volumeruntimev1alpha1.UnpublishResponse) bool {
	switch resp.GetOutcome() {
	case corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED:
		return true
	}
	return false
}

// earlierGrants are the grants of va's volume from before va, as the cache shows
// them.
func (r *grantReconciler) earlierGrants(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) ([]*runtimev1alpha1.VolumeAttachment, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(va.Namespace),
		client.MatchingLabels{storagev1alpha1.LabelVolumeUID: va.Labels[storagev1alpha1.LabelVolumeUID]}); err != nil {
		return nil, fmt.Errorf("listing the grants of the volume: %w", err)
	}
	var earlier []*runtimev1alpha1.VolumeAttachment
	for i := range list.Items {
		if g := &list.Items[i]; g.Spec.Epoch < va.Spec.Epoch && r.ours(g) && g.Spec.Delegation == nil {
			earlier = append(earlier, g)
		}
	}
	return earlier, nil
}

// waits is the result of a pass that ended with err if that is a
// waitingForRelease.
func waits(ctx context.Context, err error) (ctrl.Result, bool) {
	var w *waitingForRelease
	if !errors.As(err, &w) {
		return ctrl.Result{}, false
	}
	ctrl.LoggerFrom(ctx).Info("the target waits for its source to let go of the volume", "fencingIn", w.left, "reason", w.cause.Error())
	return ctrl.Result{RequeueAfter: w.left}, true
}
