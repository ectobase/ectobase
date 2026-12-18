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
// committed to pool unless pool is empty: a grant names its instance's
// UID, and is assigned only to the pool its instance is committed to.
func createInstance(ctx context.Context, namespace, name, pool string) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
		},
	}
	if pool != "" {
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
	}
	Expect(k8sClient.Create(ctx, inst)).To(Succeed())
	return inst
}
