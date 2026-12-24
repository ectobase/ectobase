// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// ineligibleRetry is how soon a Machine whose next epoch cannot be delegated
// is looked at again without an event.
const ineligibleRetry = 15 * time.Second

// delegatedLiveRefusal is why a delegated Machine does not migrate live.
const delegatedLiveRefusal = "the Machine is delegated to its cell: its next epoch starts only once every backend ended the delegation, so it cannot run in two places during a transfer"

// delegatedHostRefusal is why a move of a delegated Machine takes no host.
const delegatedHostRefusal = "the Machine is delegated to its cell, which picks the host: ask for a cell instead"

// moveDelegated handles a planned move of the delegated Machine m, whose
// assignment is a: only the operator asks for one, and it is offline. The
// machine is stopped first, by the assignment's power; once it reports that,
// stopped is true, and the caller ends the delegation, which its cell then
// releases. Until then, for as long as it takes, the attempt can be given up, for one of
// OfflineRollbackCause's reasons or because recovery is why the epoch ends.
//
// handled is false when the pass goes on. recovery is why the epoch must end
// otherwise, "" for nothing.
func (r *Reconciler) moveDelegated(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance, recovery Ending) (stopped bool, res ctrl.Result, handled bool, err error) {
	st := m.Status.Migration
	if computev1alpha1.MigrationActive(st) {
		switch {
		case st.TargetEpoch == m.Status.Epoch:
			res, err = r.switchedOver(ctx, m, a, recovery)
			return false, res, err != nil || !res.IsZero(), err
		case st.Phase == computev1alpha1.MigrationPhaseRollingBack:
			res, err = r.finishRollback(ctx, m, a, recovery)
			return false, res, true, err
		}
		missing, err := r.missingCell(ctx, st.TargetCell)
		if err != nil {
			return false, ctrl.Result{}, true, err
		}
		if why, ok := OfflineRollbackCause(StillRequested(m, a, st.Trigger), recovery, missing); ok {
			res, err = r.startRollback(ctx, m, a, recovery, Cause{Message: why})
			return false, res, true, err
		}
		if sourceStopped(a) {
			return true, ctrl.Result{}, false, nil
		}
		res, err = r.moveMessage(ctx, m, StoppingMessage(st))
		return false, res, true, err
	}

	req := Requested(m, nil) // a drain of its host is the cell's
	if req == nil {
		return false, ctrl.Result{}, false, r.clearWaiting(ctx, m)
	}
	if recovery != "" || recovering(m) {
		if rolledBackAt(m, st) {
			return false, ctrl.Result{}, false, nil
		}
		res, err := r.setMigration(ctx, m, st, ptr.To(MigrationBlocked(fmt.Sprintf("epoch %d is being recovered", m.Status.Epoch))))
		return false, res, !res.IsZero(), err
	}
	if wait := r.retryAt(st, m.Status.Epoch).Sub(r.now()); wait > 0 {
		return false, ctrl.Result{RequeueAfter: wait}, true, nil
	}
	blocked, mode, offlineReason := req.Blocked, computev1alpha1.MigrationMode(""), ""
	if blocked == "" && req.Host != "" {
		blocked = delegatedHostRefusal
	}
	if blocked == "" {
		mode, offlineReason, blocked = ChooseMode(req.Mode, delegatedLiveRefusal, ModeAllowed(a, computev1alpha1.MigrationModeOffline), false, false)
	}
	if blocked != "" {
		// The Machine goes on as it is, so the pass does too.
		res, err := r.setMigration(ctx, m, st, ptr.To(MigrationBlocked(blocked)))
		return false, res, !res.IsZero(), err
	}
	if a.Spec.CellRef == nil {
		return false, ctrl.Result{}, true, nil // its placement enqueues m
	}
	started := Start(m, *req, mode, offlineReason, a.Status.Host, metav1.Now().Rfc3339Copy())
	res, err = r.setMigration(ctx, m, started, ptr.To(MigrationProgress(started)))
	return false, res, true, err
}

// ExecutionFieldManager owns Machine.status.executionEpoch.
const ExecutionFieldManager = FieldManager + "-execution"

// showExecution shows in m's status.executionEpoch the epoch of the execution
// a's cell reported last. It is an observation: nothing is decided by it.
func (r *Reconciler) showExecution(ctx context.Context, m *computev1alpha1.Machine, a *runtimev1alpha1.MachineInstance) error {
	var epoch int64
	if e := a.Status.Execution; e != nil {
		epoch = e.Epoch
	}
	if m.Status.ExecutionEpoch == epoch {
		return nil
	}
	status := computeac.MachineStatus()
	if epoch != 0 {
		status.WithExecutionEpoch(epoch)
	}
	obj := computeac.Machine(m.Name, m.Namespace).WithUID(m.UID).WithResourceVersion(m.ResourceVersion).WithStatus(status)
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(ExecutionFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("showing the execution of %s: %w", m.Name, err)
	}
	if obj.ResourceVersion != nil {
		m.ResourceVersion = *obj.ResourceVersion
	}
	m.Status.ExecutionEpoch = epoch
	return nil
}

// sourceStopped reports whether an assignment's cell reports its machine
// stopped: Stopped, or Terminated, a VM that died and never runs again on its
// host.
func sourceStopped(source *runtimev1alpha1.MachineInstance) bool {
	return source.Status.State == runtimev1alpha1.InstanceStateStopped || source.Status.State == runtimev1alpha1.InstanceStateTerminated
}
