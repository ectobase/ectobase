// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"slices"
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
// the cache does not show the HostScheduled it reflected, and the copy's HostScheduled is
// stale, so there is nothing new to reflect. The broker owns HostScheduled on central,
// so an apply that leaves it out removes it. The apply is guarded by the
// resourceVersion it was computed from, and on a conflict the status is
// computed again from a live read, which carries HostScheduled over.
func TestSetStatusKeepsAReflectionTheCacheDoesNotShowYet(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	delivered := metav1.Condition{Type: runtimev1alpha1.ConditionDelivered, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonDelivered,
		Message: "delivered to its pool cluster", ObservedGeneration: 2, LastTransitionTime: earlier}
	reflected := cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, 2, earlier)

	live := centralInstance(2, delivered, reflected)
	live.ResourceVersion = "8"
	cached := centralInstance(2, delivered)
	cached.ResourceVersion = "7"
	// The copy's HostScheduled was computed for generation 4; the copy is at 5.
	copied := poolCopy(5, cond(runtimev1alpha1.ConditionHostScheduled, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit, 4, later))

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
	scheduled := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionHostScheduled)
	if scheduled == nil {
		t.Fatal("the apply leaves out HostScheduled, which removes central's reflection")
	}
	if scheduled.Status != metav1.ConditionTrue || scheduled.ObservedGeneration != 2 {
		t.Fatalf("HostScheduled = %s at generation %d, want central's reflection (True at 2)", scheduled.Status, scheduled.ObservedGeneration)
	}
}

// TestSetStatusOfACopyWhoseHostIsGone: a copy bound to a Host the pool
// cluster no longer has keeps central's last reflection of the host's
// capability, group and addresses, but no longer shows it draining: a Host
// that is gone drains nothing, and its instances are recovered, not migrated
// away. Its addresses stay, as a lost host must stay fenceable.
func TestSetStatusOfACopyWhoseHostIsGone(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	central, copied := shownCentral("host-1", runtimev1alpha1.InstanceStateRunning)
	central.Status.HostCapabilities = []string{runtimev1alpha1.HostCapabilityLiveMigration}
	central.Status.HostMigrationGroup, central.Status.HostDraining = "g1", true
	central.Status.HostAddresses = []string{"10.0.0.1", "fd00::1"}
	copied.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "host-1", UID: "host-uid", Generation: "x"}

	var applied []*runtimeac.MachineInstanceApplyConfiguration
	centralClient := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(central.DeepCopy()).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = append(applied, obj.(*runtimeac.MachineInstanceApplyConfiguration))
				return nil
			},
		}).Build()
	poolClient := crfake.NewClientBuilder().WithScheme(scheme).Build()
	r := &Reconciler{Central: centralClient, CentralReader: centralClient, Pool: poolClient}

	if err := r.setStatus(context.Background(), central, copied); err != nil {
		t.Fatal(err)
	}
	if len(applied) != 1 {
		t.Fatalf("%d status applies, want one clearing the drain", len(applied))
	}
	s := applied[0].Status
	if s.HostDraining != nil {
		t.Error("a Host that is gone is still shown draining")
	}
	if !slices.Equal(s.HostCapabilities, central.Status.HostCapabilities) || s.HostMigrationGroup == nil || *s.HostMigrationGroup != "g1" {
		t.Errorf("host facts %v %v, want the last reflection of the capability and group kept", s.HostCapabilities, s.HostMigrationGroup)
	}
	if !slices.Equal(s.HostAddresses, central.Status.HostAddresses) {
		t.Errorf("host addresses %v, want the last reflection kept: a lost host must stay fenceable", s.HostAddresses)
	}
}
