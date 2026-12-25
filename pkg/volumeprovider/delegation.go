// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
)

// delegates reports whether the backend advertised delegation at the last
// check that passed; false before the first. It is no word on whether the
// backend is there: see ready.
func (s endpointState) delegates() bool {
	return slices.Contains(s.capabilities, storagev1alpha1.VolumePoolCapabilityDelegation)
}

// delegate drives va, the base grant of an assignment: no host ever holds it.
// Once it is placed, the backend is asked to take its cell's delegation
// (Delegate), and va shows Delegated and Ready together. The same call is
// repeated until it is answered so; after that nothing more is sent until va
// is released, but for the same call again from a pass on a stale cache.
func (r *grantReconciler) delegate(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, facts grantFacts) (ctrl.Result, error) {
	if va.Spec.CellRef == nil {
		return ctrl.Result{}, r.setStatus(ctx, va, runtimev1alpha1.GrantPhaseConstrained, nil, pendingPlacement(), facts)
	}
	if va.Status.Phase == runtimev1alpha1.GrantPhaseReady && meta.IsStatusConditionTrue(va.Status.Conditions, runtimev1alpha1.ConditionDelegated) {
		return ctrl.Result{}, r.setFacts(ctx, va, facts)
	}
	// On from its create; a grant without it could go without its release.
	if err := setFinalizer(ctx, r.Client, r.reader, va, true); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.callDelegate(ctx, va); err != nil {
		return r.showRefusal(ctx, va, fmt.Errorf("delegating: %w", err))
	}
	facts.delegated = cellconn.Delegated(facts.delegated, va.Generation, metav1.ConditionTrue, runtimev1alpha1.ReasonDelegated,
		fmt.Sprintf("the backend gave cell %s the epochs up to %d", va.Spec.CellRef.Name, va.Spec.Delegation.UpToEpoch))
	return ctrl.Result{}, r.setStatus(ctx, va, runtimev1alpha1.GrantPhaseReady, nil, delegatedReady(), facts)
}

func (r *grantReconciler) callDelegate(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) error {
	if !r.eps.load().delegates() {
		return cellconn.ErrUnsupported
	}
	req, err := DelegateRequest(va)
	if err != nil {
		return err
	}
	_, err = eriCall(ctx, r.callTimeout, r.volumes.Delegate, req)
	return err
}

// delegatedReady is a base grant's Ready condition once the backend took its
// delegation.
func delegatedReady() metav1.Condition {
	return metav1.Condition{Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady, Message: "the volume is delegated to the assignment's cell"}
}

// showRefusal shows on va, a delegated Machine's grant, why its Delegate, or
// the release of either kind, was refused, and repeats the call after the
// resync interval (a final refusal of a Delegate holds the grant, see
// HeldGrant). A call without an answer shows nothing.
func (r *grantReconciler) showRefusal(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, err error) (ctrl.Result, error) {
	result := ctrl.Result{RequeueAfter: r.resync}
	refused, answered := cellconn.DelegateRefusal(err)
	if !answered {
		ctrl.LoggerFrom(ctx).Info("the backend did not answer; asking again", "error", err.Error())
		return result, nil
	}
	facts := factsOf(va)
	if va.Spec.Delegation != nil {
		facts.delegated = cellconn.Delegated(facts.delegated, va.Generation, metav1.ConditionFalse, refused.Reason, err.Error())
	}
	return result, r.setStatus(ctx, va, va.Status.Phase, va.Status.Context, notReady(refused.Reason, err.Error()), facts)
}

// refusedInCell reacts to a refusal of a call for va, an execution's grant
// (M5 contracts, section 8): Ready=False with its reason, repeated after the
// resync interval unless it is final. If the cell has no authority over the
// volume, the authorization of va's host goes too, as for a superseded grant.
func (r *grantReconciler) refusedInCell(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, refused cellconn.Refusal, err error, facts grantFacts) (ctrl.Result, error) {
	var result ctrl.Result
	if !refused.Final {
		result.RequeueAfter = r.resync
	}
	if refused.NoAuthority && va.Status.HostBinding != nil {
		facts.authorization = refusal(va, refused.Reason, err.Error())
	}
	return result, r.setStatus(ctx, va, va.Status.Phase, va.Status.Context, notReady(refused.Reason, err.Error()), facts)
}
