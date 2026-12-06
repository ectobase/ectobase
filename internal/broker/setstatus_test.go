// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// TestSetStatusKeepsAReflectionTheCacheDoesNotShowYet pins the broker's
// status write against a central cache that lags behind its own last write:
// the cache does not show the Ready it reflected, and the copy's Ready is
// stale, so there is nothing new to reflect. The broker owns Ready on central,
// so an apply that leaves it out removes it. The apply is guarded by the
// resourceVersion it was computed from, and on a conflict the status is
// computed again from a live read, which carries Ready over.
func TestSetStatusKeepsAReflectionTheCacheDoesNotShowYet(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	delivered := metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
		Message: "delivered to its pool cluster", ObservedGeneration: 2, LastTransitionTime: earlier}
	reflected := cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, runtimev1alpha1.ReasonReady, 2, earlier)

	live := centralInstance(2, delivered, reflected)
	live.ResourceVersion = "8"
	cached := centralInstance(2, delivered)
	cached.ResourceVersion = "7"
	// The copy's Ready was computed for generation 4; the copy is at 5.
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonPending, 4, later))

	var applied []*runtimeac.MachineInstanceApplyConfiguration
	centralClient := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(live.DeepCopy()).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				ac := obj.(*runtimeac.MachineInstanceApplyConfiguration)
				if ac.ResourceVersion != nil && *ac.ResourceVersion != live.ResourceVersion {
					return apierrors.NewConflict(runtimev1alpha1.Resource("machineinstances"), *ac.Name,
						errors.New("the object has been modified; please apply your changes to the latest version and try again"))
				}
				applied = append(applied, ac)
				return nil
			},
		}).Build()
	r := &Reconciler{Central: centralClient, CentralReader: centralClient}

	if err := r.setStatus(context.Background(), cached, copied); err != nil {
		t.Fatal(err)
	}
	if len(applied) != 1 {
		t.Fatalf("%d status applies landed, want 1", len(applied))
	}
	var conditions []metav1.Condition
	for _, c := range applied[0].Status.Conditions {
		conditions = append(conditions, metav1.Condition{Type: *c.Type, Status: *c.Status, ObservedGeneration: *c.ObservedGeneration})
	}
	ready := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionReady)
	if ready == nil {
		t.Fatal("the apply leaves out Ready, which removes central's reflection")
	}
	if ready.Status != metav1.ConditionTrue || ready.ObservedGeneration != 2 {
		t.Fatalf("Ready = %s at generation %d, want central's reflection (True at 2)", ready.Status, ready.ObservedGeneration)
	}
}
