// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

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
)

// TestHeld: only a renewal that succeeded, and is young, holds the Lease.
func TestHeld(t *testing.T) {
	fail := errors.New("unreachable")
	c := crfake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if fail != nil {
				return fail
			}
			return c.Apply(ctx, obj, opts...)
		}}).Build()
	l := &Lease{Client: c, Reader: c, Namespace: "ns", Name: "volume-pool.a"}
	if l.Held() {
		t.Error("held before the first renewal")
	}
	if err := l.renew(t.Context(), "a"); err == nil || l.Held() {
		t.Errorf("held after a renewal that failed: %v", err)
	}
	fail = nil
	if err := l.renew(t.Context(), "a"); err != nil || !l.Held() {
		t.Errorf("not held after a renewal: %v", err)
	}
	old := time.Now().Add(-LeaseDuration * 3 / 4)
	l.renewed.Store(&old)
	if l.Held() {
		t.Error("held although the last renewal is old")
	}
}

// cellReporter is a Reporter as in a cell: no provider UID, held while held
// says so, and 10.2.0.9 refused. It returns what was assessed and written.
func cellReporter(t *testing.T, held func() bool, reports ...client.Object) (*Reporter, *[]*corev1alpha1.HostTarget, *[]*runtimeac.HostProviderStatusApplyConfiguration) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var assessed []*corev1alpha1.HostTarget
	var written []*runtimeac.HostProviderStatusApplyConfiguration
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(reports...).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			written = append(written, obj.(*runtimeac.HostProviderStatusApplyConfiguration))
			return nil
		}}).Build()
	return &Reporter{Client: c, Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", Selector: labels.Everything(), Held: held,
		Refuse: func(addresses []string) error {
			if slices.Contains(addresses, "10.2.0.9") {
				return errors.New("10.2.0.9 is not the cell's")
			}
			return nil
		},
		Assess: func(_ context.Context, hosts []*corev1alpha1.HostTarget) ([]*corev1alpha1.HostReadiness, error) {
			assessed = append(assessed, hosts...)
			var out []*corev1alpha1.HostReadiness
			for _, h := range hosts {
				out = append(out, &corev1alpha1.HostReadiness{Host: h.GetHost(), Ready: true})
			}
			return out, nil
		},
		Advance: func(context.Context) error { return nil }, Resync: time.Minute, CallTimeout: time.Second}, &assessed, &written
}

func copyOf(provider, host, uid string, addresses ...string) *runtimev1alpha1.HostProviderStatus {
	return &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: provider + "." + host + "." + uid, UID: types.UID(provider + host + uid)},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: host, UID: types.UID(host + "-uid"), Generation: "x"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: provider, UID: types.UID(uid)}, Addresses: addresses}}
}

// TestCellRound: in a cell a report is told by the provider's name alone; one
// host's foreign address keeps no other from being assessed; and every write
// is conditional on the report as it was read.
func TestCellRound(t *testing.T) {
	r, assessed, written := cellReporter(t, func() bool { return true },
		copyOf("ceph-a", "h1", "p1", "10.1.0.1"), copyOf("ceph-a", "h1", "p0", "10.1.0.2"), // the pool was registered again
		copyOf("ceph-a", "h2", "p1", "10.2.0.9"), copyOf("ceph-b", "h3", "p2", "10.1.0.3"))
	if _, err := r.Reconcile(t.Context(), ctrl.Request{}); err != nil {
		t.Fatal(err)
	}
	if len(*assessed) != 1 || (*assessed)[0].GetHost().GetName() != "h1" || !slices.Equal((*assessed)[0].GetAddresses(), []string{"10.1.0.1", "10.1.0.2"}) {
		t.Errorf("assessed %v, want h1 once, with both addresses", *assessed)
	}
	ready := map[string]metav1.ConditionStatus{}
	for _, w := range *written {
		if w.ResourceVersion == nil || *w.ResourceVersion == "" {
			t.Errorf("%s was written unconditionally", *w.Name)
		}
		ready[*w.Name] = *w.Status.Conditions[0].Status
	}
	if len(ready) != 3 || ready["ceph-a.h1.p1"] != metav1.ConditionTrue || ready["ceph-a.h1.p0"] != metav1.ConditionTrue || ready["ceph-a.h2.p1"] != metav1.ConditionUnknown {
		t.Errorf("reports: %v", ready)
	}
}

// TestTwoReportsTooManyAddresses: two reports of one host, each fine alone, may
// be refused together. The host is assessed all the same, and so are others.
func TestTwoReportsTooManyAddresses(t *testing.T) {
	r, assessed, written := cellReporter(t, func() bool { return true },
		copyOf("ceph-a", "h1", "p0", "10.1.0.1"), copyOf("ceph-a", "h1", "p1", "10.1.0.2"), copyOf("ceph-a", "h2", "p1", "10.1.0.3"))
	r.Refuse = func(addresses []string) error {
		if len(addresses) > 1 {
			return errors.New("too many")
		}
		return nil
	}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{}); err != nil {
		t.Fatal(err)
	}
	if len(*assessed) != 2 || len((*assessed)[0].GetAddresses()) != 1 || len((*assessed)[1].GetAddresses()) != 1 {
		t.Errorf("assessed %v, want each host once with one address", *assessed)
	}
	ready := map[metav1.ConditionStatus]int{}
	for _, w := range *written {
		ready[*w.Status.Conditions[0].Status]++
	}
	if ready[metav1.ConditionTrue] != 2 || ready[metav1.ConditionUnknown] != 1 {
		t.Errorf("reports: %v, want two True and one Unknown", ready)
	}
}

// TestNoReportWithoutTheLease: the reports are the broker's then, also when the
// Lease goes while the backend answers.
func TestNoReportWithoutTheLease(t *testing.T) {
	r, assessed, written := cellReporter(t, func() bool { return false }, copyOf("ceph-a", "h1", "p1"))
	if res, err := r.Reconcile(t.Context(), ctrl.Request{}); err != nil || res.RequeueAfter != heldRetry || len(*assessed)+len(*written) != 0 {
		t.Errorf("without the Lease: %v, %v, assessed %v, wrote %v", res, err, *assessed, *written)
	}
	asked := 0
	r, _, written = cellReporter(t, func() bool { asked++; return asked == 1 }, copyOf("ceph-a", "h1", "p1"))
	if _, err := r.Reconcile(t.Context(), ctrl.Request{}); err != nil || len(*written) != 0 {
		t.Errorf("the Lease lost in between: %v, wrote %v", err, *written)
	}
}
