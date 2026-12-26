// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// ReasonStartedAnew is the reason of the Warning event for a Machine that starts
// from its volumes after a live migration that was to bring its memory along.
const ReasonStartedAnew = "StartedAnew"

// HandoverDeadline is how long the guest of a live migration, which stands still at its
// target, waits for the host that it left to let go of the volumes: a volume provider
// fences the source then, and between cells the source's cell does. No safety depends on
// it, as nothing writes at the target before the Fence is in effect.
const HandoverDeadline = 5 * time.Second

// showEnd shows c, how far the end of m's epoch is: on its attempt for a move,
// in the Recovery condition otherwise.
func (r *Reconciler) showEnd(ctx context.Context, m *computev1alpha1.Machine, c metav1.Condition) (ctrl.Result, error) {
	if computev1alpha1.MigrationActive(m.Status.Migration) && m.DeletionTimestamp.IsZero() {
		return r.moveMessage(ctx, m, c.Message)
	}
	return r.setRecovery(ctx, m, m.Status.Epoch, c)
}

// recoverPast moves m past its epoch, which ended, to epoch next, once its
// backoff allows (see NextAdvance), or at once: the operator asked.
func (r *Reconciler) recoverPast(ctx context.Context, m *computev1alpha1.Machine, ended Ended, next int64, atOnce bool) (ctrl.Result, error) {
	if last := m.Status.LastRecovery; last != nil && !atOnce {
		at := NextAdvance(last.AdvancedAt.Time, ended.At.Time, last.EndedAt.Time, r.backoff(), r.maxBackoff())
		if wait := at.Sub(r.now()); wait > 0 {
			res, err := r.setRecovery(ctx, m, m.Status.Epoch, BackingOff(ended, at, next))
			if err != nil || res.RequeueAfter > 0 {
				return res, err
			}
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}
	if err := r.Status().Apply(ctx, RecoveredStatus(m, ended, next, metav1.NewTime(r.now())), client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		if apierrors.IsConflict(err) || applyutil.IsGone(err) {
			return ctrl.Result{RequeueAfter: staleRetry}, nil
		}
		return ctrl.Result{}, fmt.Errorf("advancing %s to epoch %d: %w", m.Name, next, err)
	}
	return ctrl.Result{}, nil
}
