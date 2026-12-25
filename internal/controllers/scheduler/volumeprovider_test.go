// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
)

func volumeGrant(name, pool string, phase runtimev1alpha1.GrantPhase, conditions ...metav1.Condition) *runtimev1alpha1.VolumeAttachment {
	return &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: "va", Labels: map[string]string{storagev1alpha1.LabelVolumePool: pool}},
		Status:     runtimev1alpha1.VolumeAttachmentStatus{Phase: phase, Conditions: conditions},
	}
}

// TestPoolWithoutLiveLease: a Pending volume grant whose pool's provider
// Lease lapses is marked NoProvider, without any event, and unmarked once it
// is renewed; a grant its provider moved on is left alone, as is another
// pool's Lease.
func TestPoolWithoutLiveLease(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	lease := providerLease(now)
	lease.Name = runtimev1alpha1.VolumeProviderLeaseName("ceph-a")
	marked := metav1.Condition{Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoProvider}
	var applied *runtimeac.VolumeAttachmentApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(providerScheme(t)).WithObjects(lease,
		volumeGrant("pending", "ceph-a", ""), volumeGrant("ready", "ceph-a", runtimev1alpha1.GrantPhaseReady),
		volumeGrant("marked", "ceph-a", "", marked), volumeGrant("other", "ceph-b", "")).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				applied = obj.(*runtimeac.VolumeAttachmentApplyConfiguration)
				return nil
			},
		}).Build()
	r := &VolumeProviderReconciler{ProviderReconciler{Client: c, Now: func() time.Time { return now }}}
	pass := func(name string) (reconcile.Result, []string) {
		t.Helper()
		applied = nil
		res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Namespace: "ns", Name: name}})
		if err != nil {
			t.Fatal(err)
		}
		if applied == nil {
			return res, nil
		}
		reasons := []string{}
		for _, c := range applied.Status.Conditions {
			reasons = append(reasons, ptr.Deref(c.Reason, ""))
		}
		return res, reasons
	}

	res, wrote := pass("pending")
	if wrote != nil || res.RequeueAfter != 40*time.Second {
		t.Fatalf("a served grant: wrote %v, again after %v; want nothing, and a look when the Lease lapses", wrote, res.RequeueAfter)
	}
	if _, wrote := pass("marked"); wrote == nil || len(wrote) != 0 {
		t.Fatalf("a marked grant served again: wrote %v, want the condition removed", wrote)
	}
	now = now.Add(res.RequeueAfter)
	if _, wrote := pass("pending"); len(wrote) != 1 || wrote[0] != runtimev1alpha1.ReasonNoProvider {
		t.Fatalf("a lapsed Lease's grant: wrote %v, want NoProvider", wrote)
	}
	if _, wrote := pass("ready"); wrote != nil {
		t.Fatalf("a grant its provider moved on: wrote %v", wrote)
	}

	r.Executions = true
	if _, wrote := pass("pending"); wrote != nil {
		t.Fatalf("in a cell, a grant that is served over central: wrote %v", wrote)
	}
	r.Executions = false

	woken := map[string]bool{}
	for _, req := range r.grantsOfLease(t.Context(), lease) {
		woken[req.Name] = true
	}
	if len(woken) != 2 || !woken["pending"] || !woken["marked"] {
		t.Fatalf("the Lease woke %v, want pending and marked", woken)
	}
}
