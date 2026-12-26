// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
)

// What only holds a place for a move is bound without any evidence, as nothing ever
// runs for it.
var _ = Describe("a place that is held for a move", func() {
	It("is bound to a host, and never becomes a run", func(ctx SpecContext) {
		ns := names.SimpleNameGenerator.GenerateName("place-")
		deleteInstances(ns)
		host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: ns + "-a"},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}}}
		Expect(pool.Create(ctx, host)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, host)) })
		markReady(ctx, host.Name, metav1.ConditionTrue)
		for range 2 { // the scheduler counts a host as alive once it saw its Lease renewed
			lease := coordinationv1ac.Lease(host.Name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host.Name)).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
			Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
		Expect(testenv.ReadyHost(ctx, pool, host.Name)).To(Succeed())

		place := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1", Labels: map[string]string{runtimev1alpha1.LabelCell: testCell, runtimev1alpha1.LabelMachineUID: "m-web"}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleReservation, Reservation: &runtimev1alpha1.InstanceReservation{}, Power: runtimev1alpha1.PowerOn,
				Class:   runtimev1alpha1.InstanceClass{Name: "c-1", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
			},
		}
		Expect(pool.Create(ctx, place)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(place), place)).To(Succeed())
			g.Expect(place.Spec.HostRef).NotTo(BeNil())
			g.Expect(place.Spec.HostRef.Name).To(Equal(host.Name))
		}).Should(Succeed())
		place.Spec.Role = runtimev1alpha1.RoleExecution
		Expect(pool.Update(ctx, place)).To(MatchError(ContainSubstring("for good")))
	})
})
