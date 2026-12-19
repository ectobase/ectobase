// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

func TestBindingAgrees(t *testing.T) {
	cell := func() *computev1alpha1.ComputeCell {
		return &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1"}, Spec: computev1alpha1.ComputeCellSpec{Pool: "pool-a"}}
	}
	pool := func(name string, ref *computev1alpha1.CellReference) *computev1alpha1.MachinePool {
		return &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: computev1alpha1.MachinePoolSpec{CellRef: ref}}
	}
	for _, tc := range []struct {
		name string
		cell *computev1alpha1.ComputeCell
		pool *computev1alpha1.MachinePool
		want bool
	}{
		{"both ways", cell(), pool("pool-a", &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}), true},
		{"the pool names another cell", cell(), pool("pool-a", &computev1alpha1.CellReference{Name: "cell-b", UID: "c1"}), false},
		{"the pool names another UID", cell(), pool("pool-a", &computev1alpha1.CellReference{Name: "cell-a", UID: "c0"}), false},
		{"the pool names no cell", cell(), pool("pool-a", nil), false},
		{"the cell names another pool", cell(), pool("pool-b", &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}), false},
		{"no pool", cell(), nil, false},
		{"no cell", nil, pool("pool-a", &computev1alpha1.CellReference{Name: "cell-a", UID: "c1"}), false},
	} {
		if got := computev1alpha1.BindingAgrees(tc.cell, tc.pool); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
