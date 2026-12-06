// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fakes

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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
			InstanceName: "web.e1", Interface: "eth0", Epoch: 1,
			PoolRef: &runtimev1alpha1.LocalObjectReference{Name: "pool-a"},
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-context:pool-a")},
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
	if got := string(applied.Status.Context); got != "fake-context:pool-a" {
		t.Errorf("context = %q, want the grant's context kept", got)
	}
}

// TestFenceEnforcesNetworkEnforcersOnly pins that the fake provider stands
// in for every network provider of a Fence (every enforcer but a
// volumepoollet's), each under its own field manager, and holds a Fence it
// was asked to hold.
func TestFenceEnforcesNetworkEnforcersOnly(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	fence := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1", UID: types.UID("f-uid")},
		Spec: runtimev1alpha1.FenceSpec{
			Enforcers: []string{"evpn", "sriov", runtimev1alpha1.VolumePoolEnforcer("vpool-a")},
		},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "sriov", Phase: runtimev1alpha1.FenceEnforcerEnforced},
		}},
	}
	var applied []string
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(fence).
		WithStatusSubresource(&runtimev1alpha1.Fence{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				ac := obj.(*runtimeac.FenceApplyConfiguration)
				if *ac.UID != "f-uid" {
					t.Errorf("an apply without the Fence's UID: %v", ac.UID)
				}
				for _, e := range ac.Status.Enforcers {
					if *e.Phase != runtimev1alpha1.FenceEnforcerEnforced {
						t.Errorf("%s applied %s, want Enforced", *e.Name, *e.Phase)
					}
					applied = append(applied, *e.Name)
				}
				return nil
			},
		}).Build()
	p := &Provider{Client: c}
	key := client.ObjectKeyFromObject(fence)

	p.HoldFence(key)
	res, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 || res.RequeueAfter <= 0 || res.RequeueAfter > time.Second {
		t.Fatalf("a held Fence: applied %v, requeue after %v; want nothing applied and a look again soon", applied, res.RequeueAfter)
	}

	p.ReleaseFence(key)
	if _, err := p.reconcileFence(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(applied, ",") != "evpn" {
		t.Fatalf("applied %v, want evpn alone: sriov is enforced already, and the volume pool is not a network provider", applied)
	}
}
