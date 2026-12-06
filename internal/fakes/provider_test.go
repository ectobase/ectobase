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
