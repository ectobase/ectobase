// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Central owns no Host (the delivery boundary: a cell's hosts reach central
// only as the summaries its broker reports). A Host is a cell's
// (runtime.CellOnlyKinds); its API behaviour is the cell-apiserver's
// (test/cell).
var _ = Describe("Host", func() {
	ctx := envtest.Context()

	It("is not served by central", func() {
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h1"},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		err := k8sClient.Create(ctx, h)
		Expect(meta.IsNoMatchError(err)).To(BeTrue(), "creating a Host in central: %v", err)
	})
})
