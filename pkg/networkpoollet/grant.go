// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkpoollet

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/poollet"
)

// grantReconciler drives the NetworkAttachments of one provider class
// through their lifecycle (network-provider spec §4).
type grantReconciler struct {
	client.Client
	// reader reads past the cache: dropping the finalizer re-reads a grant
	// the patch found changed.
	reader      client.Reader
	class       string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	hooks       Hooks
	network     networkruntimev1alpha1.NetworkRuntimeClient
}

// Reconcile drives one NetworkAttachment of the class:
//   - unplaced: Constrain, then phase Constrained with the topology and
//     liveMigration it gave (a grant placed before it was constrained is
//     constrained first)
//   - placed: the finalizer, then Prepare while the phase is not Ready, then
//     phase Ready with the context
//   - Ready and bound at its epoch: Commit with the binding, every resync;
//     committedEpoch records it
//
// A pass that finds the cache stale stops there (see errStale).
func (r *grantReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return endStale(r.reconcile(ctx, req))
}

func (r *grantReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := r.Get(ctx, req.NamespacedName, na); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if na.Labels[runtimev1alpha1.LabelProvider] != r.class {
		return ctrl.Result{}, nil
	}
	if !r.eps.Ready() {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if !na.DeletionTimestamp.IsZero() || HeldGrant(na) {
		return ctrl.Result{}, nil
	}
	facts := factsOf(na)

	// A placed grant keeps the topology and liveMigration it shows; one placed
	// before it was ever constrained is constrained first.
	topology := na.Status.AllowedTopology
	if na.Spec.PoolRef == nil || na.Status.Phase == "" {
		allowed, live, err := r.hooks.Constrain(ctx, na)
		if err != nil {
			return r.hookFailed(ctx, na, "constraining", err, facts)
		}
		topology, facts.liveMigration = allowed, live
	}
	if na.Spec.PoolRef == nil {
		// Constrain, without overwriting a later phase.
		phase := runtimev1alpha1.GrantPhaseConstrained
		if na.Status.Phase == runtimev1alpha1.GrantPhaseReady {
			phase = runtimev1alpha1.GrantPhaseReady
		}
		return ctrl.Result{}, r.setStatus(ctx, na, phase, topology, na.Status.Context, pending(), facts)
	}

	// The finalizer keeps the grant until it is withdrawn and released: it
	// must be on before Prepare allocates anything for it.
	if err := setFinalizer(ctx, r.Client, r.reader, na, true); err != nil {
		return ctrl.Result{}, err
	}
	if na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		grantContext, err := r.hooks.Prepare(ctx, na)
		if err != nil {
			return r.hookFailed(ctx, na, "preparing", err, facts)
		}
		if err := r.setStatus(ctx, na, runtimev1alpha1.GrantPhaseReady, topology, grantContext, prepared(), facts); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !Bound(na) {
		// The binding's reflection enqueues the grant.
		return ctrl.Result{}, nil
	}
	return r.commit(ctx, na, facts)
}

// commit commits na, Ready and bound at its epoch, with its binding, and
// records committedEpoch. The ERI has no watch, and Commit is idempotent: it
// is repeated after the resync interval.
func (r *grantReconciler) commit(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, facts grantFacts) (ctrl.Result, error) {
	req, err := CommitRequest(na)
	if err != nil {
		return r.fail(ctx, na, err, facts)
	}
	if _, err := eriCall(ctx, r.callTimeout, r.network.Commit, req); err != nil {
		return r.fail(ctx, na, fmt.Errorf("committing: %w", err), facts)
	}
	facts.committedEpoch = na.Spec.Epoch
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context, committed(na), facts)
}

// fail reacts to a failed Commit as its outcome says (Decision 7 of the
// plan):
//   - transient: requeue with backoff, conditions unchanged
//   - Superseded (STALE_EPOCH, FENCED): Ready=False/Superseded, and no more
//     Commit; the grant is still withdrawn as it goes
//   - CONFLICT: Ready=False/BindingConflict, the binding changed for the
//     same attachment (ERI §7.6); MODE_CONFLICT: Ready=False/Conflict. Both
//     are retried after the resync interval, never with backoff.
//   - Invalid: Ready=False/Invalid, held until the generation changes
//
// The phase and context stay as they are; facts, what this pass found, are
// written with every outcome.
func (r *grantReconciler) fail(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, err error, facts grantFacts) (ctrl.Result, error) {
	phase := na.Status.Phase
	if phase == "" {
		phase = runtimev1alpha1.GrantPhaseConstrained
	}
	outcome := poollet.Classify(err)
	if outcome == poollet.Transient {
		if ready := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady); ready != nil && facts != factsOf(na) {
			if serr := r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, *ready, facts); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
		}
		return ctrl.Result{}, err
	}
	reason := outcome.Reason()
	var result ctrl.Result
	switch {
	case outcome == poollet.Conflict && eristatus.Reason(err) == eristatus.ReasonConflict:
		reason, result.RequeueAfter = runtimev1alpha1.ReasonBindingConflict, r.resync
	case outcome == poollet.Conflict, outcome == poollet.NoFit:
		result.RequeueAfter = r.resync
	}
	return result, r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, notReady(reason, err.Error()), facts)
}

// hookFailed reacts to a failed hook: one wrapping poollet.ErrInvalid holds
// the grant (Ready=False/Invalid) until its generation changes; any other is
// retried with backoff.
func (r *grantReconciler) hookFailed(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, what string, err error, facts grantFacts) (ctrl.Result, error) {
	err = fmt.Errorf("%s the grant: %w", what, err)
	if !errors.Is(err, poollet.ErrInvalid) {
		return ctrl.Result{}, err
	}
	return r.fail(ctx, na, err, facts)
}

// setStatus applies the status the library owns on na (see GrantStatus),
// and records on na what it wrote, so a later write of the same pass starts
// from it.
func (r *grantReconciler) setStatus(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, phase runtimev1alpha1.GrantPhase,
	topology []metav1.LabelSelector, grantContext []byte, ready metav1.Condition, facts grantFacts) error {
	obj := GrantStatus(na, phase, topology, grantContext, ready, facts, metav1.Now())
	if obj == nil {
		return nil
	}
	c := obj.Status.Conditions[0]
	written := metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message,
		ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: *c.LastTransitionTime}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return staleOr("writing the grant status", err)
	}
	recordResourceVersion(na, obj.ResourceVersion)
	na.Status.Phase = phase
	na.Status.AllowedTopology = topology
	na.Status.Context = grantContext
	meta.SetStatusCondition(&na.Status.Conditions, written)
	na.Status.LiveMigration, na.Status.PromotedEpoch, na.Status.CommittedEpoch = facts.liveMigration, facts.promotedEpoch, facts.committedEpoch
	return nil
}

// SetupWithManager registers the reconciler.
func (r *grantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("networkpoollet-grant").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Complete(r)
}
