// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("--groups=runtime", Ordered, func() {
	It("serves the runtime group without Fences, and neither the compute nor the storage group", func(ctx SpecContext) {
		pool, _ := testenv.StartPool(testenv.Scheme())

		Expect(pool.List(ctx, &runtimev1alpha1.MachineInstanceList{})).To(Succeed())
		Expect(pool.List(ctx, &runtimev1alpha1.HostList{})).To(Succeed(), "a pool cluster serves Hosts")

		err := pool.List(ctx, &computev1alpha1.MachineList{})
		Expect(err).To(HaveOccurred())
		Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected compute to be unserved, got %v", err)

		err = pool.List(ctx, &storagev1alpha1.VolumeList{})
		Expect(err).To(HaveOccurred())
		Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected storage to be unserved, got %v", err)

		err = pool.List(ctx, &runtimev1alpha1.FenceList{})
		Expect(err).To(HaveOccurred())
		Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected Fences to be unserved in a pool cluster, got %v", err)
	})
})
