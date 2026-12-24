// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"sync"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// FinalizerHoldsAgainstDelete races a delete against the write of a first finalizer, on
// objects that build makes: once the server took the finalizer, the object stays until
// it is removed. No controller may touch the objects.
func FinalizerHoldsAgainstDelete(ctx context.Context, c client.Client, build func(name string) client.Object) {
	ginkgo.GinkgoHelper()
	const finalizer = "test.ectobase.dev/held"
	won := 0
	for i := range 200 {
		obj := build(fmt.Sprintf("raced-%d", i))
		gomega.Expect(c.Create(ctx, obj)).To(gomega.Succeed())
		put, gone := obj.DeepCopyObject().(client.Object), obj.DeepCopyObject().(client.Object)
		body := fmt.Appendf(nil, `{"metadata":{"uid":%q,"finalizers":[%q]}}`, obj.GetUID(), finalizer)
		var (
			wg             sync.WaitGroup
			errPut, errDel error
		)
		wg.Go(func() { errPut = c.Patch(ctx, put, client.RawPatch(types.MergePatchType, body)) })
		wg.Go(func() { errDel = c.Delete(ctx, gone) })
		wg.Wait()
		if errPut != nil {
			gomega.Expect(errDel).NotTo(gomega.HaveOccurred(), "neither took effect: %v", errPut)
			continue
		}
		won++
		gomega.Expect(c.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(gomega.Succeed(), "%s went with its finalizer on; the delete answered %v", obj.GetName(), errDel)
		gomega.Expect(obj.GetFinalizers()).To(gomega.ContainElement(finalizer))
		gomega.Expect(client.IgnoreNotFound(c.Delete(ctx, obj))).To(gomega.Succeed())
		gomega.Expect(c.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))).To(gomega.Succeed())
	}
	gomega.Expect(won).To(gomega.BeNumerically(">", 0), "the finalizer never came first")
}
