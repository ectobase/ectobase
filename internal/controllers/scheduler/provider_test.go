// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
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

func TestNoProvider(t *testing.T) {
	pending := &runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "ghost.test", UID: "plugin-uid"}}}
	c := NoProvider(pending, false, "leases")
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonNoProvider || c.Message != `no networkprovider serves plugin "ghost.test": no live Lease leases/network-plugin.ghost.test` {
		t.Fatalf("NoProvider(pending, not served) = %+v", c)
	}
	if NoProvider(pending, true, "leases") != nil {
		t.Fatal("a served plugin is no NoProvider")
	}
	constrained := pending.DeepCopy()
	constrained.Status.Phase = runtimev1alpha1.GrantPhaseConstrained
	if NoProvider(constrained, false, "leases") != nil {
		t.Fatal("a grant a provider moved on is no NoProvider")
	}
	if c := NoProvider(&runtimev1alpha1.NetworkAttachment{}, false, "leases"); c == nil || c.Message != "the grant names no network plugin" {
		t.Fatalf("no plugin: %+v", c)
	}
}

func providerScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func networkGrant(name string, phase runtimev1alpha1.GrantPhase, conditions ...metav1.Condition) *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name),
			Labels: map[string]string{runtimev1alpha1.LabelProvider: "evpn.test"}},
		Spec:   runtimev1alpha1.NetworkAttachmentSpec{PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn.test", UID: "plugin-uid"}},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: phase, Conditions: conditions},
	}
}

func providerLease(renew time.Time) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName("evpn.test"), UID: "lease"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       ptr.To("networkprovider-0"),
			LeaseDurationSeconds: ptr.To[int32](40),
			RenewTime:            ptr.To(metav1.NewMicroTime(renew)),
		},
	}
}

// TestLeaseWakesOnlyGrantsItCanChange: a provider Lease's event (a renewal
// every 10s) wakes the grants of its plugin that are Pending or carry
// ProviderAvailable, never one a provider moved on that carries none.
func TestLeaseWakesOnlyGrantsItCanChange(t *testing.T) {
	marked := metav1.Condition{Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider}
	other := networkGrant("other.eth0", "")
	other.Labels[runtimev1alpha1.LabelProvider] = "routed.test"
	c := crfake.NewClientBuilder().WithScheme(providerScheme(t)).WithObjects(
		networkGrant("pending.eth0", ""),
		networkGrant("ready.eth0", runtimev1alpha1.GrantPhaseReady),
		networkGrant("constrained.eth0", runtimev1alpha1.GrantPhaseConstrained),
		networkGrant("moved-on.eth0", runtimev1alpha1.GrantPhaseReady, marked),
		other,
	).Build()
	r := &ProviderReconciler{Client: c}

	got := map[string]bool{}
	for _, req := range r.grantsOfLease(context.Background(), providerLease(time.Now())) {
		got[req.Name] = true
	}
	if len(got) != 2 || !got["pending.eth0"] || !got["moved-on.eth0"] {
		t.Fatalf("woken %v, want pending.eth0 and moved-on.eth0 only", got)
	}

	elsewhere := providerLease(time.Now())
	elsewhere.Namespace = "elsewhere"
	if reqs := r.grantsOfLease(context.Background(), elsewhere); len(reqs) != 0 {
		t.Fatalf("a Lease outside the provider Lease namespace woke %v", reqs)
	}
}

// TestLapsedLeaseMarksNoProvider: a served Pending grant whose provider Lease
// stops renewing is looked at again when it would lapse, without any event,
// and then marked NoProvider.
func TestLapsedLeaseMarksNoProvider(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	pending := networkGrant("pending.eth0", "")
	var applied *runtimeac.NetworkAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(providerScheme(t)).WithObjects(pending, providerLease(now.Add(-time.Hour))).
		WithStatusSubresource(&runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.NetworkAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	r := &ProviderReconciler{Client: c, Now: func() time.Time { return now }}
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(pending)}

	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if applied != nil {
		t.Fatalf("a served grant was marked: %+v", applied.Status)
	}
	if res.RequeueAfter != 40*time.Second {
		t.Fatalf("RequeueAfter = %v, want the Lease's duration, when it would lapse", res.RequeueAfter)
	}

	now = now.Add(res.RequeueAfter)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if applied == nil || applied.Status == nil || len(applied.Status.Conditions) != 1 {
		t.Fatal("the lapsed Lease's grant was not marked")
	}
	cond := applied.Status.Conditions[0]
	if ptr.Deref(cond.Type, "") != runtimev1alpha1.ConditionProviderAvailable || ptr.Deref(cond.Status, "") != metav1.ConditionFalse ||
		ptr.Deref(cond.Reason, "") != runtimev1alpha1.ReasonNoProvider {
		t.Fatalf("condition = %+v, want ProviderAvailable False/NoProvider", cond)
	}
}
