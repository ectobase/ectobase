// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celllifecycle

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// A cell gives a Machine back only while its broker reaches central, as nobody else could
// start it before central is back. The broker says so with a Lease (broker.Contact), and
// only a renewal that this process saw happen counts: after a loss of power, the Lease that
// the cell still has says nothing.

// contact passes that Lease only.
var contact = predicate.NewPredicateFuncs(func(obj client.Object) bool {
	return obj.GetNamespace() == runtimev1alpha1.DefaultElectionNamespace && obj.GetName() == policy.LeaseBrokerCentral
})

// reachesCentral is Connected by that Lease.
func (r *Reconciler) reachesCentral(ctx context.Context) (bool, error) {
	l := &coordinationv1.Lease{}
	err := r.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: policy.LeaseBrokerCentral}, l)
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return r.central.Renewed(l, time.Now()), nil
}

// centralIsBack observes each renewal of that Lease. The first one after central was away
// has every assignment looked at: some may wait to be given back.
func (r *Reconciler) centralIsBack(ctx context.Context, lease client.Object) []reconcile.Request {
	if !r.central.BecameLive(lease.(*coordinationv1.Lease), time.Now()) {
		return nil
	}
	return r.assignments(ctx, lease)
}

// keeps says that the cell has no room for x, and keeps the Machine as central cannot be
// reached. The scheduler goes on looking for a host for x.
func keeps(x *runtimev1alpha1.MachineInstance) *metav1.Condition {
	return waiting(runtimev1alpha1.ReasonCentralUnavailable,
		"epoch %d has no host, and central, which would look for another cell, cannot be reached. The cell starts the Machine once a healthy host has room, or gives it back once central is reached: %s",
		x.Spec.Epoch, meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionHostScheduled).Message)
}
