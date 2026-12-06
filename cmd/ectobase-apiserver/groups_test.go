// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("--groups=runtime", Ordered, func() {
	// listOf returns an empty list of the runtime.ectobase.dev kind.
	listOf := func(kind string) client.ObjectList {
		obj, err := testenv.Scheme().New(runtimev1alpha1.SchemeGroupVersion.WithKind(kind + "List"))
		Expect(err).NotTo(HaveOccurred())
		return obj.(client.ObjectList)
	}

	It("serves the runtime group without its central-only kinds, and neither the compute nor the storage group", func(ctx SpecContext) {
		pool, _ := testenv.StartPool(testenv.Scheme())

		Expect(pool.List(ctx, &runtimev1alpha1.MachineInstanceList{})).To(Succeed())
		Expect(pool.List(ctx, &runtimev1alpha1.HostList{})).To(Succeed(), "a pool cluster serves Hosts")

		err := pool.List(ctx, &computev1alpha1.MachineList{})
		Expect(err).To(HaveOccurred())
		Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected compute to be unserved, got %v", err)

		err = pool.List(ctx, &storagev1alpha1.VolumeList{})
		Expect(err).To(HaveOccurred())
		Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected storage to be unserved, got %v", err)

		Expect(runtimeapi.CentralOnlyKinds).To(ContainElement("Fence"))
		for _, kind := range runtimeapi.CentralOnlyKinds {
			err = pool.List(ctx, listOf(kind))
			Expect(err).To(HaveOccurred())
			Expect(meta.IsNoMatchError(err) || apierrors.IsNotFound(err)).To(BeTrue(), "expected %s to be unserved in a pool cluster, got %v", kind, err)

			Expect(k8sClient.List(ctx, listOf(kind))).To(Succeed(), "central serves %s", kind)
		}
	})
})
