// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The pool's Lost condition is the CellReconciler's (plan A interim, until
// execution authority): its cell's heartbeat Lease expired for the pool
// grace. The Machines on it are recovered.
var _ = Describe("pool loss by the cell's heartbeat", func() {
	It("keeps a pool whose cell renews its heartbeat, declares it Lost once the renewals stop, and recovers what ran there", func() {
		cc, pool := testenv.CreateCell(ctx, k8sClient, "cell-"+ns.Name, ns.Name, nil)
		testenv.RegisterCell(ctx, k8sClient, cc, "identity-"+ns.Name)
		stop := testenv.StartCellHeartbeat(ctx, k8sClient, cc.Name, "identity-"+ns.Name, 2)
		lost := func(g Gomega) bool {
			p := &computev1alpha1.MachinePool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)).To(Succeed())
			return meta.IsStatusConditionTrue(p.Status.Conditions, computev1alpha1.ConditionLost)
		}
		Consistently(func(g Gomega) { g.Expect(lost(g)).To(BeFalse()) }).WithTimeout(3 * poolGrace).Should(Succeed())

		By("placing a Machine's epoch 1 on the pool, as the scheduler does")
		m := newMachine("small")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		place := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithPoolRef(runtimeac.LocalObjectReference().WithName(pool.Name)))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())

		By("stopping the cell's renewals")
		stop()
		Eventually(func(g Gomega) { g.Expect(lost(g)).To(BeTrue()) }).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(fenceOf(g, "web.e1").Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonPoolLost))
			g.Expect(epochOf(g, m)).To(Equal(int64(2)))
		}).Should(Succeed())
	})
})
