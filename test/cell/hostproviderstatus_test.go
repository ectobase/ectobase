// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Provider reports in a cell (plan B PR.2; design §4.26): the hypervisor of
// {H, u} applies its machine runtime's report of {H, u}, and nothing else;
// the broker reflects the central reports and never writes a machine
// runtime's.
var _ = Describe("provider reports in a cell", func() {
	runtimeReport := func(host string, uid types.UID) *runtimeac.HostProviderStatusApplyConfiguration {
		return runtimeac.HostProviderStatus(runtimev1alpha1.HostProviderStatusName("cell-uid", uid, runtimev1alpha1.ProviderMachineRuntime, uid)).
			WithSpec(runtimeac.HostProviderStatusSpec().
				WithHostRef(runtimeac.HostReference().WithName(host).WithUID(uid).WithGeneration("x")).
				WithProviderRef(runtimeac.ProviderReference().WithKind(runtimev1alpha1.ProviderMachineRuntime).WithName("fake.runtime").WithUID(uid)))
	}
	ready := func(r *runtimeac.HostProviderStatusApplyConfiguration, uid types.UID) *runtimeac.HostProviderStatusApplyConfiguration {
		return r.WithStatus(runtimeac.HostProviderStatusStatus().WithObservedHostUID(uid).WithObservedGeneration(1).
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionProviderReady).WithStatus(metav1.ConditionTrue).
				WithReason("Ready").WithMessage("").WithLastTransitionTime(metav1.Now())))
	}
	opts := metav1.ApplyOptions{FieldManager: "test-computelet", Force: true}

	It("admits a host's own machine runtime report of its current incarnation, and no other", func(ctx SpecContext) {
		uid := hostUIDIn(ctx, admin, "hps-a")
		other := hostUIDIn(ctx, admin, "hps-b")
		reports := hostClient("hps-a").RuntimeV1alpha1().HostProviderStatuses()
		_, err := reports.Apply(ctx, runtimeReport("hps-a", uid), opts)
		Expect(err).NotTo(HaveOccurred())
		_, err = reports.ApplyStatus(ctx, ready(runtimeReport("hps-a", uid), uid), opts)
		Expect(err).NotTo(HaveOccurred())

		_, err = reports.Apply(ctx, runtimeReport("hps-b", other), opts)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another host's report: %v", err)
		_, err = reports.Apply(ctx, runtimeReport("hps-a", "an-earlier-incarnation"), opts)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "another incarnation's report: %v", err)
		_, err = reports.Get(ctx, runtimev1alpha1.HostProviderStatusName("cell-uid", uid, runtimev1alpha1.ProviderMachineRuntime, uid), metav1.GetOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a host reads no report: %v", err)

		pool := runtimeac.HostProviderStatus(runtimev1alpha1.HostProviderStatusName("cell-uid", uid, runtimev1alpha1.ProviderVolumePool, "pool-uid")).
			WithSpec(runtimeac.HostProviderStatusSpec().
				WithHostRef(runtimeac.HostReference().WithName("hps-a").WithUID(uid).WithGeneration("x")).
				WithProviderRef(runtimeac.ProviderReference().WithKind(runtimev1alpha1.ProviderVolumePool).WithName("ceph-a").WithUID("pool-uid")))
		_, err = reports.Apply(ctx, pool, opts)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a volume pool's report: %v", err)

		By("the broker: a pool's report, never the machine runtime's")
		broker := versioned.NewForConfigOrDie(cell.BrokerConfig()).RuntimeV1alpha1().HostProviderStatuses()
		_, err = broker.Apply(ctx, pool, metav1.ApplyOptions{FieldManager: "ectobase-broker", Force: true})
		Expect(err).NotTo(HaveOccurred())
		_, err = broker.ApplyStatus(ctx, ready(runtimeReport("hps-a", uid), uid), metav1.ApplyOptions{FieldManager: "ectobase-broker", Force: true})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the broker writing a machine runtime's status: %v", err)
	})
})
