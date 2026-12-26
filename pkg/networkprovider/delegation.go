// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/internal/index"
)

// delegate drives na, the placed base grant of an assignment: no host ever
// holds it. First the provider prepares it, and its context is stored; then
// the backend is asked to take the cell's delegation with that context
// (Delegate), and na shows Delegated and Ready together.
//
// The context is stored first because the backend records it: it is the only
// one the cell can commit with. A pass that finds one stored never prepares
// again, so every repeated Delegate says the same. After it was accepted
// nothing more is sent until na is released, but for the same call again from
// a pass on a stale cache.
func (r *grantReconciler) delegate(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, topology []metav1.LabelSelector, facts grantFacts) (ctrl.Result, error) {
	if na.Status.Phase == runtimev1alpha1.GrantPhaseReady && meta.IsStatusConditionTrue(na.Status.Conditions, runtimev1alpha1.ConditionDelegated) {
		return ctrl.Result{}, nil
	}
	if len(na.Status.Context) == 0 {
		if err := r.unprepared(ctx, na); err != nil {
			return ctrl.Result{}, err
		}
		grantContext, err := r.hooks.Prepare(ctx, na)
		if err != nil {
			return r.hookFailed(ctx, na, "preparing", err, facts)
		}
		// Guarded by the resourceVersion: of two passes that prepared it, one
		// stores its context, and the other stops here.
		if err := r.setStatus(ctx, na, runtimev1alpha1.GrantPhaseConstrained, topology, grantContext,
			notReady(runtimev1alpha1.ReasonPending, "the grant is prepared; waiting for the backend to take its delegation"), facts); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.callDelegate(ctx, na); err != nil {
		return r.showRefusal(ctx, na, fmt.Errorf("delegating: %w", err))
	}
	facts.delegated = cellconn.Delegated(facts.delegated, na.Generation, metav1.ConditionTrue, runtimev1alpha1.ReasonDelegated,
		fmt.Sprintf("the backend gave cell %s the epochs up to %d", na.Spec.CellRef.Name, na.Spec.Delegation.UpToEpoch))
	return ctrl.Result{}, r.setStatus(ctx, na, runtimev1alpha1.GrantPhaseReady, topology, na.Status.Context,
		metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady, Message: "the interface is delegated to the assignment's cell"}, facts)
}

func (r *grantReconciler) callDelegate(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) error {
	req, err := DelegateRequest(na)
	if err != nil {
		return err
	}
	_, err = eriCall(ctx, r.callTimeout, r.network.Delegate, req)
	return err
}

// showRefusal shows on na, a delegated Machine's grant, why its Delegate, or
// the release of either kind, was refused, and repeats the call after the
// resync interval (a final refusal of a Delegate holds the grant, see
// HeldGrant). A call without an answer shows nothing.
func (r *grantReconciler) showRefusal(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, err error) (ctrl.Result, error) {
	result := ctrl.Result{RequeueAfter: r.resync}
	refused, answered := cellconn.DelegateRefusal(err)
	if !answered {
		ctrl.LoggerFrom(ctx).Info("the backend did not answer; asking again", "error", err.Error())
		return result, nil
	}
	facts := factsOf(na)
	if na.Spec.Delegation != nil {
		facts.delegated = cellconn.Delegated(facts.delegated, na.Generation, metav1.ConditionFalse, refused.Reason, err.Error())
	}
	return result, r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context, notReady(refused.Reason, err.Error()), facts)
}

// contextFromBase makes na, an execution's grant, Ready with the context of
// the assignment's grant, whose copy the broker delivered: Prepare reads
// central's kinds and is never called here. It returns false while there is no
// Ready copy; its events enqueue na. Whether the context is the right one is
// the backend's to judge (core.Delegation), as a cell could change the copy.
func (r *grantReconciler) contextFromBase(ctx context.Context, na *runtimev1alpha1.NetworkAttachment, facts grantFacts) (bool, error) {
	copies := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, copies, client.InNamespace(na.Namespace),
		client.MatchingLabels{runtimev1alpha1.LabelCentralUID: string(na.Spec.AssignmentRef.GrantUID)}); err != nil {
		return false, fmt.Errorf("listing the assignment's grant: %w", err)
	}
	for i := range copies.Items {
		if base := &copies.Items[i]; base.Spec.Delegation != nil && base.Status.Phase == runtimev1alpha1.GrantPhaseReady {
			return true, r.setStatus(ctx, na, runtimev1alpha1.GrantPhaseReady, na.Status.AllowedTopology, base.Status.Context, prepared(), facts)
		}
	}
	return false, r.setStatus(ctx, na, na.Status.Phase, na.Status.AllowedTopology, na.Status.Context,
		notReady(runtimev1alpha1.ReasonPending, "waiting for the assignment's grant to be Ready in the cell"), facts)
}

// byBase finds the grants made from an assignment's grant by its UID in central.
var byBase = index.Index{Name: "networkprovider/base", Of: func(obj client.Object) []string {
	if na, ok := obj.(*runtimev1alpha1.NetworkAttachment); ok && na.Spec.AssignmentRef != nil {
		return []string{string(na.Spec.AssignmentRef.GrantUID)}
	}
	return nil
}}

// grantsOfBase maps a base grant's copy to the grants made from it.
func (r *grantReconciler) grantsOfBase(ctx context.Context, obj client.Object) []reconcile.Request {
	base, ok := obj.(*runtimev1alpha1.NetworkAttachment)
	if !ok || base.Spec.Delegation == nil {
		return nil
	}
	grants := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, grants, client.InNamespace(base.Namespace), byBase.Is(base.Labels[runtimev1alpha1.LabelCentralUID])); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(grants.Items))
	for i := range grants.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&grants.Items[i])})
	}
	return reqs
}
