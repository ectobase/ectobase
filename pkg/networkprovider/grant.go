// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// grantReconciler drives the NetworkAttachments of one network plugin
// through their lifecycle (network-provider spec §4).
type grantReconciler struct {
	client.Client
	// inCell: the reconciler serves a cell, and network is a cellconn.Conn. It
	// is a property of the connection, never of an object. A cell's side serves
	// the grants of the cell's own executions and nothing else, central's side
	// every other (see ours). It has no hooks: those read central.
	inCell bool
	// reader reads past the cache: the plugin's registration, and, dropping
	// the finalizer, a grant the patch found changed.
	reader      client.Reader
	plugin      string
	resync      time.Duration
	callTimeout time.Duration
	eps         *endpoint
	hooks       Hooks
	network     networkruntimev1alpha1.NetworkRuntimeClient
}

// Reconcile drives one NetworkAttachment of the plugin:
//   - while the endpoint fails its check: only say so on a grant that is not
//     Ready yet (see showEndpoint)
//   - unplaced: Constrain, then phase Constrained with the topology and
//     liveMigration it gave (a grant placed before it was constrained is
//     constrained first)
//   - placed: the finalizer, then Prepare while the phase is not Ready, then
//     phase Ready with the context
//   - Ready and bound at its epoch: Commit with the binding, every resync;
//     committedEpoch and committedBinding record it. A target turned Active
//     is promoted (see PromoteOnConflict).
//   - being deleted: Withdraw, then the provider's Release, then the
//     finalizer goes (see finish)
//
// An assignment's grant is delegated instead of committed (see delegate). In
// a cell a grant is Ready once the base grant's copy is, with its context (see
// contextFromBase), and then committed and withdrawn as above.
//
// A grant of another registration of the plugin is not served (see refuse).
// A pass that finds the cache stale stops there (see errStale).
func (r *grantReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return endStale(r.reconcile(ctx, req))
}

func (r *grantReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	na := &runtimev1alpha1.NetworkAttachment{}
	if err := r.Get(ctx, req.NamespacedName, na); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if na.Labels[runtimev1alpha1.LabelProvider] != r.plugin || !r.ours(na) {
		return ctrl.Result{}, nil
	}
	if r.inCell {
		ctx = cellconn.WithAssignment(ctx, na.Spec.AssignmentRef.UID)
	}
	ready := r.eps.Ready()
	if err := r.showEndpoint(ctx, na, ready); err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{RequeueAfter: min(endpointsRetry, r.resync)}, nil
	}
	if !r.inCell {
		uid, err := registration(ctx, r.reader, r.plugin)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !servedBy(na, uid) {
			return ctrl.Result{}, r.refuse(ctx, na, uid)
		}
	}
	if !na.DeletionTimestamp.IsZero() {
		return r.finish(ctx, na)
	}
	if HeldGrant(na) {
		return ctrl.Result{}, nil
	}
	facts := factsOf(na)
	if r.inCell {
		// A provider cannot add its finalizer here, so what it committed
		// without one would never be withdrawn.
		if !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
			return ctrl.Result{}, nil
		}
		if na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
			if ready, err := r.contextFromBase(ctx, na, facts); err != nil || !ready {
				return ctrl.Result{}, err
			}
		}
		return r.commitBound(ctx, na, facts)
	}

	// A placed grant keeps the topology and liveMigration it shows; one placed
	// before it was ever constrained is constrained first.
	topology := na.Status.AllowedTopology
	if na.Spec.CellRef == nil || na.Status.Phase == "" {
		allowed, live, err := r.hooks.Constrain(ctx, na)
		if err != nil {
			return r.hookFailed(ctx, na, "constraining", err, facts)
		}
		topology, facts.liveMigration = allowed, live
	}
	if na.Spec.CellRef == nil {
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
	if na.Spec.Delegation != nil {
		return r.delegate(ctx, na, topology, facts)
	}
	if na.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		// The cache may not show the Ready an earlier pass wrote: a live
		// read keeps Prepare to the passes that need it.
		if err := r.unprepared(ctx, na); err != nil {
			return ctrl.Result{}, err
		}
		grantContext, err := r.hooks.Prepare(ctx, na)
		if err != nil {
			return r.hookFailed(ctx, na, "preparing", err, facts)
		}
		if err := r.setStatus(ctx, na, runtimev1alpha1.GrantPhaseReady, topology, grantContext, prepared(), facts); err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.commitBound(ctx, na, facts)
}

// ours reports whether na is this side's: in a cell the grants of its
// executions, in central all but those. Any other gets no call and no status.
func (r *grantReconciler) ours(na *runtimev1alpha1.NetworkAttachment) bool {
	return r.inCell == (na.Spec.AssignmentRef != nil)
}

// commitBound commits na, a Ready grant, once it is bound at its epoch and no
// Fence covers it.
func (r *grantReconciler) commitBound(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, facts grantFacts) (ctrl.Result, error) {
	if !Bound(na) {
		// The binding's reflection enqueues the grant.
		return ctrl.Result{}, nil
	}
	// Defence in depth: a grant a Fence covers, Complete or not, is never
	// committed: its epoch is being cut off. It is held as Superseded, and
	// withdrawn as it goes. A Fence's creation enqueues the grants of its
	// Machine.
	if fence, err := r.fenced(ctx, na, false); err != nil {
		return ctrl.Result{}, err
	} else if fence != "" {
		return ctrl.Result{}, r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context,
			notReady(runtimev1alpha1.ReasonSuperseded, fmt.Sprintf("the Fence %s of its Machine covers the grant", fence)), facts)
	}
	return r.commit(ctx, na, facts)
}

// showEndpoint says on na, a grant that is not Ready yet, why it does not
// become so while the endpoint fails its check:
// Ready=False/ProviderUnavailable. Once the endpoint passes it is
// Ready=False/Pending until the pass finds more: one that finds nothing to
// write (a hook that is retried) must not leave the provider blamed.
//
// It decides nothing, and the phase and the context stay. A Ready grant is
// not touched: an outage changes nothing for a Machine that runs or is
// placed. Nor is a held one (see HeldGrant), which the overwritten reason
// would release, or one of another registration of the plugin.
func (r *grantReconciler) showEndpoint(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, ready bool) error {
	if !na.DeletionTimestamp.IsZero() || na.Status.Phase == runtimev1alpha1.GrantPhaseReady || HeldGrant(na) {
		return nil
	}
	c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady)
	if shown := c != nil && c.Reason == runtimev1alpha1.ReasonProviderUnavailable; shown == !ready {
		return nil
	}
	show := notReady(runtimev1alpha1.ReasonPending, fmt.Sprintf("waiting for the provider of NetworkPlugin %s to serve the grant", r.plugin))
	if !r.inCell {
		uid, err := registration(ctx, r.reader, r.plugin)
		if err != nil {
			return err
		}
		if !servedBy(na, uid) {
			return nil // see refuse
		}
	}
	facts := factsOf(na)
	if na.Spec.Delegation != nil {
		facts.delegated = nil
	}
	if !ready {
		show = notReady(runtimev1alpha1.ReasonProviderUnavailable,
			fmt.Sprintf("the provider of NetworkPlugin %s is not ready to serve the grant: see the plugin's Ready condition", r.plugin))
		if na.Spec.Delegation != nil {
			facts.delegated = cellconn.Delegated(meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionDelegated), na.Generation,
				metav1.ConditionFalse, runtimev1alpha1.ReasonProviderNotReady, show.Message)
		}
	}
	return r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context, show, facts)
}

// refuse reports on na, a grant of another registration of the plugin than
// uid, that nobody serves it: Ready=False/NoProvider. It makes no call to
// the backend and runs no hook, and keeps the finalizer, so a deleted grant
// that was prepared stays until an operator removes it (see notServed). The
// phase stays, empty included: a grant never constrained must not be placed.
func (r *grantReconciler) refuse(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, uid types.UID) error {
	if !na.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		return nil
	}
	return r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context,
		notReady(runtimev1alpha1.ReasonNoProvider, notServed(na, uid)), factsOf(na))
}

// commit commits na, Ready and bound at its epoch, with its binding, and
// records committedEpoch and committedBinding. The ERI has no watch, and
// Commit is idempotent: it is repeated after the resync interval.
func (r *grantReconciler) commit(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, facts grantFacts) (ctrl.Result, error) {
	req, err := CommitRequest(na)
	if err != nil {
		return r.fail(ctx, na, err, facts)
	}
	_, err = eriCall(ctx, r.callTimeout, r.network.Commit, req)
	if err != nil {
		err = fmt.Errorf("committing: %w", err)
	}
	// A target whose mode turned Active is promoted once its ACTIVE Commit
	// conflicts (see PromoteOnConflict).
	if PromoteOnConflict(na, err) {
		err = r.promote(ctx, na, req, err, &facts)
		if errors.Is(err, errPromoteStale) {
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
		if ref := na.Spec.AssignmentRef; ref != nil && ref.FromGrantUID != "" && eristatus.Reason(err) == eristatus.ReasonReleaseRequired {
			// The Machine comes live from another cell, which did not let go yet. No
			// event says when it does, and the guest stands still.
			ctrl.LoggerFrom(ctx).Info("the target waits for its source in another cell", "reason", err.Error())
			return ctrl.Result{RequeueAfter: otherCellRetry}, nil
		}
	}
	if err != nil {
		return r.fail(ctx, na, err, facts)
	}
	facts.committedEpoch, facts.committedBinding = na.Spec.Epoch, na.Status.Binding
	return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context, committed(na), facts)
}

// fail reacts to a failed Commit as its outcome says (Decision 7 of the
// plan):
//   - transient: requeue with backoff, conditions unchanged
//   - Superseded (STALE_EPOCH, FENCED): Ready=False/Superseded, and no more
//     Commit; the grant is still withdrawn as it goes
//   - CONFLICT: Ready=False/BindingConflict, the backend holds the
//     attachment with another binding; MODE_CONFLICT: Ready=False/Conflict. Both
//     are retried after the resync interval, never with backoff.
//   - Invalid: Ready=False/Invalid, held until the generation changes
//   - GENERATION_ENDED: Ready=False/GenerationEnded, retried after the resync
//     interval, as only another binding changes it
//
// The phase and context stay as they are; facts, what this pass found, are
// written with every outcome.
func (r *grantReconciler) fail(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, err error, facts grantFacts) (ctrl.Result, error) {
	phase := na.Status.Phase
	if phase == "" {
		phase = runtimev1alpha1.GrantPhaseConstrained
	}
	if r.inCell {
		if refused, ok := cellconn.RefusalOf(err); ok {
			var result ctrl.Result
			if !refused.Final {
				result.RequeueAfter = r.resync
			}
			return result, r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, notReady(refused.Reason, err.Error()), facts)
		}
	}
	if eristatus.Reason(err) == eristatus.ReasonGenerationEnded {
		return ctrl.Result{RequeueAfter: r.resync}, r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, notReady(runtimev1alpha1.ReasonGenerationEnded, err.Error()), facts)
	}
	outcome := computelet.Classify(err)
	if outcome == computelet.Transient {
		if ready := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady); ready != nil && !facts.equal(factsOf(na)) {
			if serr := r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, *ready, facts); serr != nil {
				return ctrl.Result{}, errors.Join(err, serr)
			}
		}
		return ctrl.Result{}, err
	}
	reason := outcome.Reason()
	var result ctrl.Result
	switch {
	case outcome == computelet.Conflict && eristatus.Reason(err) == eristatus.ReasonConflict:
		reason, result.RequeueAfter = runtimev1alpha1.ReasonBindingConflict, r.resync
	case outcome == computelet.Conflict, outcome == computelet.NoFit, r.inCell:
		result.RequeueAfter = r.resync
	}
	return result, r.setStatus(ctx, na, phase, na.Status.AllowedTopology, na.Status.Context, notReady(reason, err.Error()), facts)
}

// hookFailed reacts to a failed hook: one wrapping computelet.ErrInvalid holds
// the grant (Ready=False/Invalid) until its generation changes; any other is
// retried with backoff.
func (r *grantReconciler) hookFailed(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, what string, err error, facts grantFacts) (ctrl.Result, error) {
	err = fmt.Errorf("%s the grant: %w", what, err)
	if !errors.Is(err, computelet.ErrInvalid) {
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
	// Read before the apply, whose answer overwrites obj.
	var written []metav1.Condition
	for _, c := range obj.Status.Conditions {
		written = append(written, metav1.Condition{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message,
			ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: *c.LastTransitionTime})
	}
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return staleOr("writing the grant status", err)
	}
	recordResourceVersion(na, obj.ResourceVersion)
	na.Status.Phase = phase
	na.Status.AllowedTopology = topology
	na.Status.Context = grantContext
	if facts.delegated == nil {
		meta.RemoveStatusCondition(&na.Status.Conditions, runtimev1alpha1.ConditionDelegated)
	}
	for _, c := range written {
		meta.SetStatusCondition(&na.Status.Conditions, c)
	}
	na.Status.LiveMigration, na.Status.PromotedEpoch, na.Status.CommittedEpoch = facts.liveMigration, facts.promotedEpoch, facts.committedEpoch
	na.Status.CommittedBinding = facts.committedBinding
	return nil
}

// SetupWithManager registers the reconciler. A Fence maps to the grants of
// its Machine, so a deleted grant it covers is withdrawn once it is
// Complete, without waiting for the resync.
func (r *grantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	fenceToGrants := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		machine := obj.GetLabels()[runtimev1alpha1.LabelMachineUID]
		if machine == "" {
			return nil
		}
		grants := &runtimev1alpha1.NetworkAttachmentList{}
		if err := r.List(ctx, grants, client.InNamespace(obj.GetNamespace()), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(grants.Items))
		for i := range grants.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
		}
		return reqs
	})
	b := ctrl.NewControllerManagedBy(mgr).
		Named("networkprovider-grant").
		For(&runtimev1alpha1.NetworkAttachment{}).
		Watches(&runtimev1alpha1.Fence{}, fenceToGrants)
	if r.inCell {
		b = b.WithOptions(controller.Options{RateLimiter: cellconn.Backoff(r.resync)}).
			Watches(&runtimev1alpha1.NetworkAttachment{}, handler.EnqueueRequestsFromMapFunc(r.grantsOfBase))
	}
	return b.Complete(r)
}

// otherCellRetry is how soon a target asks again whose source is in another cell.
const otherCellRetry = time.Second

// errPromoteStale ends a pass whose Promote answered STALE_EPOCH: the grant
// was superseded. It is logged, and nothing is written (spec §4).
var errPromoteStale = errors.New("the promote is stale")

// PromoteOnConflict reports whether commitErr, from the Commit of na, calls
// for a Promote: na is Active and was not promoted at its epoch yet, and the
// backend answered CONFLICT or MODE_CONFLICT, as it answers the ACTIVE
// Commit of a holder it still holds as an unpromoted MIGRATION_TARGET: a
// target whose mode the lifecycle controller's switch-over turned Active.
//
// The backend's answer, not a mark in na's status, says a holder is an
// unpromoted target, as for the volumeprovider: the status records no "was
// committed as a target". A conflict of any other cause gets a Promote that
// is a no-op (na's holder is active already) or refused, and keeps its
// conflict (see promote).
func PromoteOnConflict(na *runtimev1alpha1.NetworkAttachment, commitErr error) bool {
	return commitErr != nil && na.Spec.Mode == runtimev1alpha1.GrantModeActive && na.Status.PromotedEpoch < na.Spec.Epoch &&
		computelet.Classify(commitErr) == computelet.Conflict
}

// promote answers the conflict an ACTIVE Commit of na got (see
// PromoteOnConflict): it promotes na, and commits it again, which its
// promoted holder answers; only then is the promote recorded in facts. A
// Promote answered STALE_EPOCH is logged and ends the pass (errPromoteStale);
// once the Promote succeeded, it is recorded unless the Commit after it
// answers CONFLICT (the binding's);
// FENCED, or a transient error, is the outcome; NotFound or a conflict
// leaves the Commit's conflict as the outcome. A conflict that stays after
// the Promote is the binding's: the holder was active already, and its
// binding changed.
func (r *grantReconciler) promote(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, commit *networkruntimev1alpha1.CommitRequest, conflict error, facts *grantFacts) error {
	req, err := PromoteRequest(na)
	if err != nil {
		return err
	}
	if _, err := eriCall(ctx, r.callTimeout, r.network.Promote, req); err != nil {
		switch o := computelet.Classify(err); {
		case eristatus.Reason(err) == eristatus.ReasonStaleEpoch:
			ctrl.LoggerFrom(ctx).Info("the grant was superseded before its promote; writing nothing", "error", err.Error())
			return errPromoteStale
		case o == computelet.Superseded || (o == computelet.Transient && status.Code(err) != codes.NotFound):
			return fmt.Errorf("promoting: %w", err)
		default:
			return conflict
		}
	}
	_, err = eriCall(ctx, r.callTimeout, r.network.Commit, commit)
	if eristatus.Reason(err) == eristatus.ReasonConflict {
		// The holder was active already, its Promote a no-op: its binding
		// changed.
		return fmt.Errorf("committing after the promote: %w", err)
	}
	// The backend promoted the holder: recorded whatever the Commit after it
	// answered, as the volumeprovider records a Promote (migration spec
	// §3.7.4). A failed Commit is retried, its outcome reported as any.
	facts.promotedEpoch = na.Spec.Epoch
	if err != nil {
		return fmt.Errorf("committing after the promote: %w", err)
	}
	return nil
}

// finish releases na, which is being deleted, once it may (Decision 9 of
// the plan): no finalizer but the library's holds it (the broker's stays
// until the pool copy is gone, which the computelet keeps until it detached
// the interface), or a Complete Fence covers it (its backend fenced it
// already), or it is a live migration's target in a cell: that deletes the grant of one
// while a host still has it only if that host is lost, and a target never got the
// interface. Meanwhile it is looked at again after the resync interval.
func (r *grantReconciler) finish(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		return ctrl.Result{}, nil
	}
	if foreignFinalizers(na) && (!r.inCell || !neverPromoted(na)) {
		covered, err := r.fenced(ctx, na, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		if covered == "" {
			return ctrl.Result{RequeueAfter: r.resync}, nil
		}
	}
	return r.release(ctx, na)
}

// fenced returns the Fence of na's Machine that covers na
// (lifecycle.Covers), a Complete one only when complete, or "" when none.
func (r *grantReconciler) fenced(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, complete bool) (string, error) {
	machine := na.Labels[runtimev1alpha1.LabelMachineUID]
	if machine == "" {
		return "", nil
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := r.List(ctx, fences, client.InNamespace(na.Namespace), client.MatchingLabels{runtimev1alpha1.LabelMachineUID: machine}); err != nil {
		return "", fmt.Errorf("listing fences: %w", err)
	}
	for i := range fences.Items {
		if (!complete || lifecycle.Complete(&fences.Items[i])) && lifecycle.Covers(&fences.Items[i], na) {
			return fences.Items[i].Name, nil
		}
	}
	return "", nil
}

// release withdraws na with the ids and epoch it was committed with, has
// the provider release it, then drops the finalizer. Cleanup never fails on
// staleness or fencing, so a superseded grant is withdrawn too; NotFound
// counts as done. A grant without a subject had nothing committed: it is
// logged and still released.
//
// A delegated Machine's grant goes only on an answer of the backend, whatever
// is wrong with it: central takes its finalizer's absence for the end of the
// delegation, and the cell for the release of the holder. NotFound is none: the
// NetworkRuntime creates the record it does not have (M5 contracts, 1.2). In a
// cell the end of the delegation is one (see cellconn.Over), and there is
// nothing to have the provider release: Prepare ran for the base grant.
func (r *grantReconciler) release(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) (ctrl.Result, error) {
	delegated := na.Spec.Delegation != nil || r.inCell
	req, err := WithdrawRequest(na)
	if err == nil && na.Spec.Delegation != nil && !r.eps.delegates() {
		err = cellconn.ErrUnsupported
	}
	if err == nil {
		_, err = eriCall(ctx, r.callTimeout, r.network.Withdraw, req)
		if !delegated {
			err = ignoreERINotFound(err)
		} else if r.inCell && cellconn.Over(err) {
			err = nil
		}
	}
	switch {
	case err == nil:
	case delegated:
		return r.showRefusal(ctx, na, fmt.Errorf("withdrawing: %w", err))
	case errors.Is(err, computelet.ErrInvalid):
		ctrl.LoggerFrom(ctx).Info("withdrawing nothing: the grant has no subject", "reason", err.Error())
	default:
		return ctrl.Result{}, fmt.Errorf("withdrawing: %w", err)
	}
	if !r.inCell {
		if err := r.hooks.Release(ctx, na); err != nil {
			return ctrl.Result{}, fmt.Errorf("releasing the grant: %w", err)
		}
	}
	return ctrl.Result{}, setFinalizer(ctx, r.Client, r.reader, na, false)
}

// neverPromoted reports whether na is a live migration's target that never got its
// interface.
func neverPromoted(na *runtimev1alpha1.NetworkAttachment) bool {
	return na.Spec.Mode == runtimev1alpha1.GrantModeMigrationTarget && na.Status.PromotedEpoch == 0
}

// foreignFinalizers reports whether a finalizer other than the library's
// holds na. FinalizerDelegation holds nothing back: it goes after the
// library's, once the grant is released (M5 contracts, 2.5).
func foreignFinalizers(na *runtimev1alpha1.NetworkAttachment) bool {
	return slices.ContainsFunc(na.Finalizers, func(f string) bool {
		return f != runtimev1alpha1.FinalizerNetworkProvider && f != runtimev1alpha1.FinalizerDelegation
	})
}

// unprepared reads na past the cache, and returns an error wrapping
// errStale when it is gone, another incarnation, or Ready already, or, for a
// base grant, has a context: an earlier pass prepared it, and the cache
// catching up enqueues it again.
func (r *grantReconciler) unprepared(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) error {
	live := &runtimev1alpha1.NetworkAttachment{}
	if err := r.reader.Get(ctx, client.ObjectKeyFromObject(na), live); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("reading %s: %w: %w", na.Name, errStale, err)
		}
		return fmt.Errorf("reading %s: %w", na.Name, err)
	}
	if live.UID != na.UID || live.Status.Phase == runtimev1alpha1.GrantPhaseReady || na.Spec.Delegation != nil && len(live.Status.Context) > 0 {
		return fmt.Errorf("%s was prepared already: %w", na.Name, errStale)
	}
	return nil
}
