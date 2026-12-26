// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"reflect"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ExpectCreatedWithoutStatus creates obj, which carries a status, and expects that it
// starts with the status want, nil for an empty one, whether it is created or applied,
// that no field manager owns the status, and that an apply to the status subresource
// creates nothing.
func ExpectCreatedWithoutStatus(ctx context.Context, c client.Client, obj client.Object, want any) {
	ginkgo.GinkgoHelper()
	if want == nil {
		want = reflect.Zero(reflect.TypeOf(statusOf(obj))).Interface()
	}
	gvk, err := c.GroupVersionKindFor(obj)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(apiequality.Semantic.DeepEqual(statusOf(obj), want)).To(gomega.BeFalse(), "%s: the table sends no status", gvk.Kind)
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	empty := func() client.Object { return reflect.New(reflect.TypeOf(obj).Elem()).Interface().(client.Object) }
	saved := &unstructured.Unstructured{Object: u}
	saved.SetGroupVersionKind(gvk)
	unstructured.RemoveNestedField(saved.Object, "metadata", "creationTimestamp")
	expect := func(got client.Object, how string) {
		ginkgo.GinkgoHelper()
		gomega.Expect(apiequality.Semantic.DeepEqual(statusOf(got), want)).To(gomega.BeTrue(), "%s, %s: %+v", gvk.Kind, how, statusOf(got))
		for _, e := range got.GetManagedFields() {
			gomega.Expect(e.FieldsV1.GetRawString()).NotTo(gomega.ContainSubstring(`"f:status"`), "%s, %s: %s owns the status", gvk.Kind, how, e.Manager)
		}
	}

	err = c.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(saved.DeepCopy()), client.FieldOwner("saved"))
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "%s, an apply of its status alone: %v", gvk.Kind, err)

	applied := saved.DeepCopy()
	gomega.Expect(c.Apply(ctx, client.ApplyConfigurationFromUnstructured(applied), client.FieldOwner("saved"), client.DryRunAll)).To(gomega.Succeed(), gvk.Kind)
	typed := empty()
	gomega.Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(applied.Object, typed)).To(gomega.Succeed())
	expect(typed, "applied")

	gomega.Expect(c.Create(ctx, obj)).To(gomega.Succeed(), gvk.Kind)
	got := empty()
	gomega.Expect(c.Get(ctx, client.ObjectKeyFromObject(obj), got)).To(gomega.Succeed())
	expect(got, "created")
}

func statusOf(obj client.Object) any {
	return reflect.ValueOf(obj).Elem().FieldByName("Status").Interface()
}

// KindsWithStatus are the kinds of gvs that the server of cfg serves with a status subresource.
func KindsWithStatus(cfg *rest.Config, gvs ...schema.GroupVersion) []string {
	ginkgo.GinkgoHelper()
	var kinds []string
	for _, gv := range gvs {
		l, err := discovery.NewDiscoveryClientForConfigOrDie(cfg).ServerResourcesForGroupVersion(gv.String())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		for _, r := range l.APIResources {
			if strings.HasSuffix(r.Name, "/status") {
				kinds = append(kinds, r.Kind)
			}
		}
	}
	return kinds
}
