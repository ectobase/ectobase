// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/gomega"
)

// createInstance creates the assignment namespace/name of class "small", committed to cell
// unless cell is nil: a grant names its instance's UID, and is assigned only to the cell its
// instance is committed to. On its record are what the grants of the specs are for: the
// interface eth0 of the plugin evpn, and volumes, of the pool ssd.
func createInstance(ctx context.Context, namespace, name string, cell *runtimev1alpha1.CellObjectReference, volumes ...runtimev1alpha1.FenceVolume) *runtimev1alpha1.MachineInstance {
	testenv.NewAssignment(ctx, k8sClient, namespace, name, cell, runtimev1alpha1.DelegatedSubjects{
		Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0"}}}},
		Volumes: volumes,
	})
	inst := &runtimev1alpha1.MachineInstance{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, inst)).To(Succeed())
	return inst
}

// cellA and cellB are cell references by name and UID; cellAAgain is a
// cell recreated under cellA's name (another UID).
var (
	cellA      = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}
	cellB      = &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "cell-b-uid"}
	cellAAgain = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid-2"}
)
