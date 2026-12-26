// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"testing"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// TestOurs: each side serves the grants of its own, and no grant is both's. One
// that is neither a base grant nor an execution's is nobody's.
func TestOurs(t *testing.T) {
	plain, base, execution := &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}, &runtimev1alpha1.NetworkAttachment{}
	base.Spec.Delegation = &runtimev1alpha1.EpochDelegation{UpToEpoch: 1005}
	execution.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{UID: "a"}
	for name, g := range map[string]*runtimev1alpha1.NetworkAttachment{"plain": plain, "base": base, "execution": execution} {
		cell, central := (&grantReconciler{inCell: true}).ours(g), (&grantReconciler{}).ours(g)
		if cell != (g == execution) || central != (g == base) {
			t.Errorf("%s: the cell's %v, central's %v", name, cell, central)
		}
	}
}

// TestCentralServesNoExecution: central's side makes no call for an execution's grant,
// bound or being deleted, and writes nothing on it. Central's API takes none, so only
// this test shows it.
func TestCentralServesNoExecution(t *testing.T) {
	s := newCellSide(t)
	na := s.committed(13, runtimev1alpha1.GrantModeActive, "vtep-1")
	s.cell = &grantReconciler{Client: s, reader: s, plugin: "net", resync: DefaultResyncInterval, callTimeout: DefaultCallTimeout,
		eps: s.eps, network: networkruntimev1alpha1.NewNetworkRuntimeClient(s.calls)}
	clear(s.calls.requests)
	for _, when := range []string{"bound", "being deleted"} {
		version := na.ResourceVersion
		if result := s.pass(na); result != (ctrl.Result{}) || na.ResourceVersion != version || len(s.calls.requests) != 0 {
			t.Errorf("%s: %+v, calls %v, status %+v", when, result, s.calls.requests, na.Status)
		}
		s.ok(s.Delete(t.Context(), na))
		s.ok(s.Get(t.Context(), client.ObjectKeyFromObject(na), na))
	}
}

// TestReleasedBesideTheRecord: the finalizer of the delegation's record goes
// after the provider's, so it does not hold the release back.
func TestReleasedBesideTheRecord(t *testing.T) {
	g := &runtimev1alpha1.NetworkAttachment{}
	g.Finalizers = []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}
	if foreignFinalizers(g) {
		t.Error("a base grant is never released")
	}
	if g.Finalizers = append(g.Finalizers, "example.com/other"); !foreignFinalizers(g) {
		t.Error("another holder does not hold the grant back")
	}
}
