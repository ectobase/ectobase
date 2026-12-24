// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestEnforcedStays: a pass that read the Fence of an assignment before it was
// Enforced, by this process or by a leader since, does not report over it.
func TestEnforcedStays(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	stored := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "f", Generation: 1},
		Spec: runtimev1alpha1.FenceSpec{AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e5", UID: "a"}, DelegatedUpToEpoch: 1005}}
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).WithStatusSubresource(stored).Build()
	name := runtimev1alpha1.VolumePoolEnforcer("ssd")
	r := &fenceReconciler{Client: c, pool: "ssd"}
	read := func() *runtimev1alpha1.Fence {
		t.Helper()
		f := &runtimev1alpha1.Fence{}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(stored), f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	report := func(f *runtimev1alpha1.Fence, phase runtimev1alpha1.FenceEnforcerPhase) error {
		return r.report(t.Context(), f, name, phase, "m")
	}
	early := read()
	if err := report(read(), runtimev1alpha1.FenceEnforcerFailed); err != nil {
		t.Fatal(err)
	}
	// Enforced is a fact, whatever was reported since the Fence was read.
	if err := report(early, runtimev1alpha1.FenceEnforcerEnforced); err != nil {
		t.Fatal(err)
	}
	if err := report(early, runtimev1alpha1.FenceEnforcerFailed); err == nil {
		t.Error("a late Failed was written")
	}
	if e := runtimev1alpha1.EnforcerStatus(read(), name); e == nil || e.Phase != runtimev1alpha1.FenceEnforcerEnforced {
		t.Errorf("entry %+v, want Enforced", e)
	}
}
