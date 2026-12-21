// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fakes

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

// TestHeldReadyKeepsContext pins that a grant held at Constrained once it was
// Ready keeps its phase and context: the status apply removes every field it
// omits, so leaving them out would clear them.
func TestHeldReadyKeepsContext(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.eth0", UID: "na"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e1", InstanceUID: "test-instance-uid", Interface: "eth0", Epoch: 1,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-context:cell-a")},
	}
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(na).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	key := client.ObjectKeyFromObject(na)
	p.HoldReady(key)

	if _, err := p.reconcileNetwork(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if applied == nil || applied.Status == nil {
		t.Fatal("the provider applied no status")
	}
	if got := applied.Status.Phase; got == nil || *got != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("phase = %q, want Ready kept", ptr.Deref(got, ""))
	}
	if got := string(applied.Status.Context); got != "fake-context:cell-a" {
		t.Errorf("context = %q, want the grant's context kept", got)
	}
}

// TestFenceEnforcesNetworkEnforcersOnly pins that the fake provider stands
// in for every network provider of a Fence (every enforcer but a
// volumeprovider's), each under its own field manager, and holds a Fence it
// was asked to hold.
// TestProviderReportsLiveMigrationAndPromotesNothing: every grant can be
// held from two hosts unless denied; a target turned Active gets no
// promotedEpoch, which only a network provider's Promote may record.
func TestProviderReportsLiveMigrationAndPromotesNothing(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	target := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e2.eth0", UID: "na-2"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "web.e2", InstanceUID: "test-instance-uid", Interface: "eth0", Epoch: 2, Mode: runtimev1alpha1.GrantModeMigrationTarget,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
		},
	}
	denied := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db.e1.eth0", UID: "na-db"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			InstanceName: "db.e1", InstanceUID: "test-instance-uid", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"},
		},
	}
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(target, denied).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	pass := func(na *runtimev1alpha1.NetworkAttachment) {
		t.Helper()
		if _, err := p.reconcileNetwork(context.Background(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(na)}); err != nil {
			t.Fatal(err)
		}
	}

	pass(target)
	if *applied.Status.Phase != runtimev1alpha1.GrantPhaseReady || applied.Status.LiveMigration == nil || !*applied.Status.LiveMigration {
		t.Fatalf("a target: %+v", applied.Status)
	}
	flipped := &runtimev1alpha1.NetworkAttachment{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(target), flipped); err != nil {
		t.Fatal(err)
	}
	flipped.Spec.Mode = runtimev1alpha1.GrantModeActive
	if err := c.Update(context.Background(), flipped); err != nil {
		t.Fatal(err)
	}
	pass(target)
	if applied.Status.PromotedEpoch != nil {
		t.Fatalf("the fake promoted a target turned Active: %+v", applied.Status)
	}

	p.DenyLiveMigration(client.ObjectKeyFromObject(denied))
	pass(denied)
	if applied.Status.LiveMigration != nil {
		t.Fatalf("a denied grant: %+v", applied.Status)
	}
}
