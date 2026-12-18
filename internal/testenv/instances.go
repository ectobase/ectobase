// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"strings"

	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// EnsureInstance returns the UID of the instance namespace/name on central,
// creating it (class "small", Active, its Machine the name before ".e")
// if there is none, and committing it to pool unless pool is empty or it
// is committed already: a grant names its instance's UID, is created only
// for an existing instance, and is assigned only to the pool its instance
// is committed to (central's GrantAssignment admission).
func EnsureInstance(ctx context.Context, c client.Client, namespace, name, pool string) types.UID {
	inst := &runtimev1alpha1.MachineInstance{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, inst)
	if apierrors.IsNotFound(err) {
		machine, _, _ := strings.Cut(name, ".e")
		inst = &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: machine},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		if pool != "" {
			inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		}
		gomega.Expect(c.Create(ctx, inst)).To(gomega.Succeed())
		return inst.UID
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	if pool != "" && inst.Spec.PoolRef == nil {
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		gomega.Expect(c.Update(ctx, inst)).To(gomega.Succeed())
	}
	return inst.UID
}
