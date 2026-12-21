// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/gomega"
)

// createInstance creates the instance namespace/name of class "small",
// committed to cell unless cell is nil: a grant names its instance's UID,
// and is assigned only to the cell its instance is committed to.
func createInstance(ctx context.Context, namespace, name string, cell *runtimev1alpha1.CellObjectReference) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
		},
	}
	inst.Spec.CellRef = cell
	Expect(k8sClient.Create(ctx, inst)).To(Succeed())
	return inst
}

// cellA and cellB are cell references by name and UID; cellAAgain is a
// cell recreated under cellA's name (another UID).
var (
	cellA      = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid"}
	cellB      = &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "cell-b-uid"}
	cellAAgain = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-a-uid-2"}
)
