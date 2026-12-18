// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"maps"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Leases", func() {
	const ns = runtimev1alpha1.DefaultHostLeaseNamespace

	It("are created, listed by field selector, and rejected when invalid", func(ctx SpecContext) {
		l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "host-list"},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("host-list"), LeaseDurationSeconds: ptr.To[int32](40)}}
		Expect(admin.Create(ctx, l)).To(Succeed())
		list := &coordinationv1.LeaseList{}
		Expect(admin.List(ctx, list, client.InNamespace(ns), client.MatchingFields{"metadata.name": "host-list"})).To(Succeed())
		Expect(list.Items).To(HaveLen(1))

		bad := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "bad"}, Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: ptr.To[int32](0)}}
		Expect(apierrors.IsInvalid(admin.Create(ctx, bad))).To(BeTrue())
	})

	It("are renewed by repeated server-side apply, with one field manager owning the fields (§8.2)", func(ctx SpecContext) {
		for i := range 5 {
			apply := coordinationv1ac.Lease("host-ssa", ns).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity("host-ssa").WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now().Add(time.Duration(i) * time.Second))))
			Expect(admin.Apply(ctx, apply, client.FieldOwner("ectobase-computelet"), client.ForceOwnership)).To(Succeed())
		}
		got := &coordinationv1.Lease{}
		Expect(admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: "host-ssa"}, got)).To(Succeed())
		Expect(got.ManagedFields).To(HaveLen(1))
		mf := got.ManagedFields[0]
		Expect(mf.Manager).To(Equal("ectobase-computelet"))
		Expect(mf.Operation).To(Equal(metav1.ManagedFieldsOperationApply))
		for _, f := range []string{`"f:holderIdentity"`, `"f:leaseDurationSeconds"`, `"f:renewTime"`} {
			Expect(mf.FieldsV1.GetRawString()).To(ContainSubstring(f))
		}
	})

	It("are watched, and a stale update conflicts", func(ctx SpecContext) {
		cs := coordinationv1client.NewForConfigOrDie(cell.AdminConfig()).Leases(ns)
		l, err := cs.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "host-watch"},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("a")}}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		w, err := cs.Watch(ctx, metav1.ListOptions{FieldSelector: "metadata.name=host-watch", ResourceVersion: l.ResourceVersion})
		Expect(err).NotTo(HaveOccurred())
		defer w.Stop()

		stale := l.DeepCopy()
		l.Spec.HolderIdentity = ptr.To("b")
		_, err = cs.Update(ctx, l, metav1.UpdateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Eventually(w.ResultChan()).Should(Receive(HaveField("Type", watch.Modified)))

		stale.Spec.HolderIdentity = ptr.To("c")
		_, err = cs.Update(ctx, stale, metav1.UpdateOptions{})
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "got %v", err)
	})

	It("carry a real leader election in ectobase-election, without Events and without a Namespace", func(ctx SpecContext) {
		cs := coordinationv1client.NewForConfigOrDie(cell.Config("ectobase:broker", "ectobase:cell-controllers"))
		var mu sync.Mutex
		leaders := map[string]bool{}
		run := func(ctx context.Context, id string) {
			defer GinkgoRecover()
			le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
				Lock: &resourcelock.LeaseLock{
					LeaseMeta:  metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: "test-election"},
					Client:     cs,
					LockConfig: resourcelock.ResourceLockConfig{Identity: id}, // no EventRecorder: no Events
				},
				LeaseDuration: 3 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 250 * time.Millisecond,
				ReleaseOnCancel: true, Name: "test-election",
				Callbacks: leaderelection.LeaderCallbacks{
					OnStartedLeading: func(context.Context) { mu.Lock(); leaders[id] = true; mu.Unlock() },
					OnStoppedLeading: func() { mu.Lock(); delete(leaders, id); mu.Unlock() },
				},
			})
			Expect(err).NotTo(HaveOccurred())
			le.Run(ctx)
		}
		ctxA, cancelA := context.WithCancel(ctx)
		ctxB, cancelB := context.WithCancel(ctx)
		defer cancelB()
		go run(ctxA, "a")
		Eventually(func() map[string]bool { mu.Lock(); defer mu.Unlock(); return maps.Clone(leaders) }).Should(Equal(map[string]bool{"a": true}))
		go run(ctxB, "b")
		Consistently(func() map[string]bool { mu.Lock(); defer mu.Unlock(); return maps.Clone(leaders) }, 2*time.Second).Should(Equal(map[string]bool{"a": true}))
		cancelA() // releases the Lease
		Eventually(func() map[string]bool { mu.Lock(); defer mu.Unlock(); return maps.Clone(leaders) }).Should(Equal(map[string]bool{"b": true}))

		l, err := cs.Leases(runtimev1alpha1.DefaultElectionNamespace).Get(ctx, "test-election", metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(*l.Spec.HolderIdentity).To(Equal("b"))
		Expect(l.Namespace).To(Equal(runtimev1alpha1.DefaultElectionNamespace))
	})
})
