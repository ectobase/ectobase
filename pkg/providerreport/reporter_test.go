// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// TestReporterDiscoveryFailure (design §4.26; the PoC's three states): a
// provider that does not implement AssessHosts writes nothing (state 1); a
// failed assessment of any other kind is written Ready=Unknown with no
// declaration, so a provider required to report keeps blocking (state 3),
// never falling back.
func TestReporterDiscoveryFailure(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	rep := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: "u1.volumepool.pool-a", Labels: map[string]string{"p": "a"}, Generation: 1},
		Spec: runtimev1alpha1.HostProviderStatusSpec{ReadinessRequired: true,
			HostRef:     runtimev1alpha1.HostReference{Name: "h1", UID: "u1"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-a"}},
	}
	var applied []*runtimeac.HostProviderStatusApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(rep).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			applied = append(applied, obj.(*runtimeac.HostProviderStatusApplyConfiguration))
			return nil
		},
	}).Build()
	var answer error
	r := &providerreport.Reporter{Client: c, Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a",
		Selector: labels.SelectorFromSet(labels.Set{"p": "a"}),
		UID:      func(context.Context) (types.UID, error) { return "pool-a", nil },
		Assess: func(context.Context, []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			return nil, answer
		},
		Resync: time.Second, CallTimeout: time.Second}

	answer = status.Error(codes.Unimplemented, "no AssessHosts")
	if _, err := r.Reconcile(t.Context(), reconcileRequest()); err != nil || len(applied) != 0 {
		t.Fatalf("Unimplemented: err %v, %d writes, want none", err, len(applied))
	}
	answer = errors.New("unreachable")
	if _, err := r.Reconcile(t.Context(), reconcileRequest()); err != nil || len(applied) != 1 {
		t.Fatalf("unreachable: err %v, %d writes, want one", err, len(applied))
	}
	s := applied[0].Status
	if s.ExclusionGuarantee != nil || len(s.Conditions) != 1 || *s.Conditions[0].Status != metav1.ConditionUnknown ||
		*s.Conditions[0].Reason != runtimev1alpha1.ReasonProviderUnavailable {
		t.Fatalf("unreachable: status %+v, want Ready Unknown/ProviderUnavailable and no declaration", s)
	}
}

func reconcileRequest() ctrl.Request { return ctrl.Request{} }
