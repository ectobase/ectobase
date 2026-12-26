// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// The end of a live migration, for one volume (M5 contracts 13.6), in the target's cell. It
// has committed: the target's grant is Active, and its Promote answers
// RELEASE_REQUIRED while the source is still a holder. The source's host lets
// go by itself, and its statement comes with the source's grant.
//
// Only here does the library fence without being told to. The guest stands
// still, so it does not wait for longer than the deadline. That bounds the
// downtime and nothing else: what keeps the source from writing is its release
// or the Fence. A move without a running guest waits (release).

// handovers remembers when each target was first found waiting for its source.
// A restart forgets it, and the deadline starts again: the pause may then be
// longer than the deadline.
//
// A source in another cell is not this library's to end: it may still go on there.
// The target asks again until that cell let go, or until central decides.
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

// otherCellRetry is how soon a target asks again whose source is in another cell. No
// event tells it that the source let go, and its guest stands still.
const otherCellRetry = time.Second

// otherCell is the grant in another cell that va takes over from, "" if its source is in
// va's own.
func otherCell(va *runtimev1alpha1.VolumeAttachment) types.UID {
	if ref := va.Spec.AssignmentRef; ref != nil {
		return ref.FromGrantUID
	}
	return ""
}

func releaseMissing(err error) bool {
	return eristatus.Reason(err) == eristatus.ReasonReleaseRequired
}

func releaseUnsure(err error) bool {
	return eristatus.Reason(err) == eristatus.ReasonReleaseUnsure
}

// handOver promotes va, and ends the holders before it if the backend asks for
// that: by their hosts' statements, or by a Fence if one says UNSURE or is
// missing at the deadline. A holder without a grant ends only by the Fence.
func (r *grantReconciler) handOver(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, promote func() (*volumeruntimev1alpha1.PromoteResponse, error)) (*volumeruntimev1alpha1.PromoteResponse, error) {
	resp, err := promote()
	switch {
	case releaseMissing(err) && otherCell(va) != "":
		return nil, &waitingForRelease{cause: err, left: otherCellRetry}
	case releaseMissing(err):
		left := r.handovers.left(va.UID, r.handoverDeadline)
		if err = r.endEarlier(ctx, va); err == nil {
			resp, err = promote()
		}
		switch {
		case err == nil:
			return resp, nil
		case releaseUnsure(err) || releaseMissing(err) && left <= 0:
		case releaseMissing(err):
			return nil, &waitingForRelease{cause: err, left: left}
		default:
			return nil, err
		}
	case releaseUnsure(err) && otherCell(va) == "":
		// The backend has the source's UNSURE on record, from before this pass. The Fence
		// for it failed, or was never asked for, and nothing else ends that.
	default:
		return resp, err
	}
	ctrl.LoggerFrom(ctx).Info("fencing a live migration's source: it did not let go of the volume", "upToEpoch", va.Spec.Epoch-1, "reason", err.Error())
	fence := &volumeruntimev1alpha1.FenceRequest{VolumeId: va.Labels[storagev1alpha1.LabelVolumeUID], UpToEpoch: va.Spec.Epoch - 1, Reason: cellconn.ReasonHandover}
	if _, err := eriCall(ctx, r.callTimeout, r.volumes.Fence, fence); err != nil {
		return nil, fmt.Errorf("fencing the source: %w", err)
	}
	return promote()
}

// endEarlier releases the holders of va's volume from before va, by their
// grants. An error is the first refusal, an UNSURE one before others.
func (r *grantReconciler) endEarlier(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) error {
	earlier, err := r.earlierGrants(ctx, va)
	if err != nil {
		return err
	}
	var refused error
	for _, g := range earlier {
		req, err := UnpublishRequest(g)
		if err != nil {
			return err
		}
		_, err = eriCall(ctx, r.callTimeout, r.volumes.Unpublish, req)
		if ignoreERINotFound(err) != nil && (refused == nil || releaseUnsure(err)) {
			refused = fmt.Errorf("releasing %s: %w", g.Name, err)
		}
	}
	return refused
}

// promotedUnsaid reports whether va, published Active, is a live migration's
// target that an earlier pass promoted without writing it: the answer was lost,
// or the volumeprovider stopped in between. The backend tells: published as a
// target, a promoted holder answers OK, and one that never was a target
// CONFLICT. A grant that shows Ready was not promoted, or shows that too.
func (r *grantReconciler) promotedUnsaid(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, pub *volumeruntimev1alpha1.PublishRequest) (bool, error) {
	ready := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
	if va.Spec.Mode != runtimev1alpha1.GrantModeActive || va.Status.PromotedEpoch >= va.Spec.Epoch || va.Status.HostBinding == nil ||
		ready != nil && ready.Status == metav1.ConditionTrue && ready.Reason == runtimev1alpha1.ReasonReady {
		return false, nil
	}
	asTarget := proto.CloneOf(pub)
	asTarget.Mode = corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET
	_, err := eriCall(ctx, r.callTimeout, r.volumes.Publish, asTarget)
	if err != nil && computelet.Classify(err) == computelet.Conflict {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("asking whether the attachment was promoted: %w", err)
	}
	return true, nil
}

// endedAs is what va says of the writer before it, prev in the backend's answer
// to its Promote: how the migration's source ended, if that writer is the source,
// and else Unknown. The source is the Machine's latest earlier grant that was
// Active and bound to a host. Any other holder may have written what the guest
// does not know of, and an older one of the same Machine says nothing of what the
// source wrote. A target that was never promoted, of a migration that was called
// off, is no writer. The volume is complete if the source's host vouched for
// every write. source is the source's grant, nil if it is unknown or in another cell.
func (r *grantReconciler) endedAs(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, prev *volumeruntimev1alpha1.PreviousWriter) (ended *runtimev1alpha1.VolumeHandover, source *runtimev1alpha1.VolumeAttachment, err error) {
	unknown := &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverUnknown}
	if from := otherCell(va); from != "" {
		// The source's grant is in the other cell. Its id begins with the UID of the
		// base grant that it was made of.
		if prev == nil || !strings.HasPrefix(prev.GetAttachmentId(), string(from)+".") {
			return unknown, nil, nil
		}
		return endedBy(prev), nil, nil
	}
	earlier, err := r.earlierGrants(ctx, va)
	if err != nil {
		return nil, nil, err
	}
	machine := va.Labels[runtimev1alpha1.LabelMachineUID]
	for _, g := range earlier {
		if g.Labels[runtimev1alpha1.LabelMachineUID] == machine && g.Spec.Mode == runtimev1alpha1.GrantModeActive &&
			g.Status.HostBinding != nil && (source == nil || g.Spec.Epoch > source.Spec.Epoch) {
			source = g
		}
	}
	if machine == "" || source == nil {
		return unknown, nil, nil
	}
	if id, _, epoch, err := grantIDs(source); prev == nil || err != nil || id != prev.GetAttachmentId() || epoch != prev.GetEpoch() {
		return unknown, nil, nil //nolint:nilerr // a grant without its ids is no publication that the backend could name
	}
	return endedBy(prev), source, nil
}

// showCutOff says on source, the grant of a live migration's source that a Fence ended,
// that nobody has to wait for its host: Ready=False/ReleaseUnsure. Its epoch is then ended
// like any other whose host is not sure of the last writes. That also goes for a volume
// that its host has said this of: it holds the grant until it let go of all its volumes, and
// may keep another. The target says that it was promoted only afterwards, so a pass that
// stopped in between comes here again.
func (r *grantReconciler) showCutOff(ctx context.Context, source, target *runtimev1alpha1.VolumeAttachment) error {
	if cutOffAtHandover(source) {
		return nil
	}
	why := fmt.Sprintf("host %s had not confirmed that every write arrived when the live migration's target %s took over, and was cut off from the volume",
		source.Status.HostBinding.HostRef.Name, target.Spec.InstanceName)
	if err := r.setStatus(ctx, source, source.Status.Phase, source.Status.Context, notReady(runtimev1alpha1.ReasonReleaseUnsure, why), factsOf(source)); err != nil {
		return fmt.Errorf("showing that the source %s was cut off: %w", source.Name, err)
	}
	return nil
}

// cutOffAtHandover: va says what showCutOff wrote. A release says the same (release), but
// only of a grant that no host holds any more.
func cutOffAtHandover(va *runtimev1alpha1.VolumeAttachment) bool {
	c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == runtimev1alpha1.ReasonReleaseUnsure
}

// endedBy is how prev, a live migration's source, ended.
func endedBy(prev *volumeruntimev1alpha1.PreviousWriter) *runtimev1alpha1.VolumeHandover {
	ended := &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased}
	if prev.GetFenced() {
		ended.Source = runtimev1alpha1.HandoverFenced
	}
	switch prev.GetOutcome() {
	case corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_FLUSHED, corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED:
		ended.Complete = true
	}
	return ended
}

// earlierGrants are the grants of va's volume from before va, as the cache shows
// them.
func (r *grantReconciler) earlierGrants(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) ([]*runtimev1alpha1.VolumeAttachment, error) {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(va.Namespace),
		index.VolumeUID.Is(va.Labels[storagev1alpha1.LabelVolumeUID])); err != nil {
		return nil, fmt.Errorf("listing the grants of the volume: %w", err)
	}
	var earlier []*runtimev1alpha1.VolumeAttachment
	for i := range list.Items {
		if g := &list.Items[i]; g.Spec.Epoch < va.Spec.Epoch && r.ours(g) {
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
	ctrl.LoggerFrom(ctx).Info("the target waits for its source to let go of the volume", "againIn", w.left, "reason", w.cause.Error())
	return ctrl.Result{RequeueAfter: w.left}, true
}
