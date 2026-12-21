// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"slices"
	"strconv"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/fence"
)

// withRV returns obj with resourceVersion rv.
func withRV[T interface {
	runtime.Object
	metav1.Object
}](obj T, rv int) T {
	obj.SetResourceVersion(strconv.Itoa(rv))
	return obj
}

// sameSubjects reports whether revs revoke exactly subjects, in any order.
func sameSubjects(revs []fence.Revocation, subjects ...string) bool {
	got := make([]string, 0, len(revs))
	for _, r := range revs {
		got = append(got, r.Subject)
	}
	slices.Sort(got)
	slices.Sort(subjects)
	return slices.Equal(got, subjects)
}

func registeredCell(name, principal string) *computev1alpha1.ComputeCell {
	c := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
	c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: "i-" + types.UID(name), PrincipalUID: types.UID(principal)}
	return c
}

func unregisteredCell(name string) *computev1alpha1.ComputeCell {
	c := registeredCell(name, "")
	c.Status.Registration = nil
	return c
}

func revokedCell(name, principal string) *computev1alpha1.ComputeCell {
	c := registeredCell(name, principal)
	c.Spec.Revoked = true
	return c
}
