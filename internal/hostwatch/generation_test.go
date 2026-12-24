// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostwatch_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The end of a host's generation (M5 contracts, 13.17.9; models/tla, HostLost).
var _ = Describe("the end of a host's generation", func() {
	ctx := context.Background()
	var ns string
	var host *runtimev1alpha1.Host

	read := func(g Gomega, obj client.Object) {
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	}
	// renewed renews the host's Lease once, for seconds.
	renewed := func(seconds int32) {
		lease := coordinationv1ac.Lease(host.Name, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host.Name)).
			WithLeaseDurationSeconds(seconds).
			WithRenewTime(metav1.NewMicroTime(time.Now())))
		Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
	}
	present := func() string { return host.Status.HostGeneration.Name }
	// order makes an instance on the host with the order to end generation.
	order := func(generation string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.e1", Labels: map[string]string{
				runtimev1alpha1.LabelHost: host.Name, runtimev1alpha1.LabelEndHostGeneration: generation}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-" + ns)},
				Epoch: 1, Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"},
				HostRef: &runtimev1alpha1.HostReference{Name: host.Name, UID: host.UID, Generation: present()}},
		}
		Expect(testenv.CreateBound(ctx, pool, inst)).To(Succeed())
		return inst
	}

	BeforeEach(func() {
		ns = names.SimpleNameGenerator.GenerateName("end-")
		host = &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: ns}, Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}}}
		Expect(pool.Create(ctx, host)).To(Succeed())
		DeferCleanup(func() error { return client.IgnoreNotFound(pool.Delete(ctx, host)) })
		Expect(testenv.TakeGeneration(ctx, pool, host.Name)).To(Succeed())
		read(Default, host)
	})

	It("ends a lost host's generation on an order, and none of a host that works", func() {
		renewed(40)
		inst := order(present())
		Consistently(func(g Gomega) {
			read(g, host)
			read(g, inst)
			g.Expect(host.Status.EndedHostGeneration).To(BeEmpty())
			g.Expect(inst.Status.EndedHostGeneration).To(BeEmpty(), "the order is void: the host works")
		}).WithTimeout(time.Second).Should(Succeed())

		renewed(1)
		Eventually(func(g Gomega) {
			read(g, inst)
			g.Expect(inst.Status.EndedHostGeneration).To(Equal(present()))
		}).Should(Succeed())
		read(Default, host)
		Expect(hosteligibility.Lost(host)).To(BeTrue())
		Expect(host.Status.EndedHostGeneration).To(Equal(present()), "the mark goes before the answer")
	})

	It("answers at once for a generation that the host has left, and ends none", func() {
		renewed(40)
		was := present()
		inst := order(was)
		rebooted := runtimeac.Host(host.Name).WithUID(host.UID).WithStatus(runtimeac.HostStatus().
			WithHostGeneration(runtimeac.HostGeneration().WithName("after-the-reboot").WithBootID("another-boot")))
		Expect(pool.Status().Apply(ctx, rebooted, client.FieldOwner(testenv.FieldManagerComputelet+"-generation"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			read(g, inst)
			g.Expect(inst.Status.EndedHostGeneration).To(Equal(was))
		}).Should(Succeed())
		read(Default, host)
		Expect(host.Status.EndedHostGeneration).To(BeEmpty())
	})

	It("answers no order for a generation that the instance is not bound to", func() {
		renewed(40)
		inst := order("an-earlier-one")
		Consistently(func(g Gomega) {
			read(g, inst)
			g.Expect(inst.Status.EndedHostGeneration).To(BeEmpty(), "it was not asked about the present binding")
		}).WithTimeout(time.Second).Should(Succeed())
	})

	It("ends the generation that a provider refuses, also of a host that is not lost", func() {
		renewed(40)
		pools := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ssd", UID: "ssd-uid"}
		Expect(testenv.SetReport(ctx, pool, host.Name, pools, &metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready"})).To(Succeed())
		refuse := func(generation string) {
			reports := &runtimev1alpha1.HostProviderStatusList{}
			Expect(pool.List(ctx, reports)).To(Succeed())
			for i := range reports.Items {
				if rep := &reports.Items[i]; rep.Spec.HostRef.Name == host.Name {
					rep.Status.EndedHostGeneration = generation
					Expect(pool.Status().Update(ctx, rep)).To(Succeed())
					return
				}
			}
			Fail("the host has no report")
		}
		refuse("an-earlier-one")
		Consistently(func(g Gomega) {
			read(g, host)
			g.Expect(host.Status.EndedHostGeneration).To(BeEmpty(), "a late report ends nothing that came after")
		}).WithTimeout(time.Second).Should(Succeed())
		refuse(present())
		Eventually(func(g Gomega) {
			read(g, host)
			g.Expect(host.Status.EndedHostGeneration).To(Equal(present()))
		}).Should(Succeed())
		Expect(hosteligibility.Lost(host)).To(BeFalse())
	})

	// Mutation blindHostWrites: a deposed leader decided while the host was lost.
	It("never ends the generation of a host that wrote its Host since the decision", func() {
		renewed(1)
		Eventually(func(g Gomega) {
			read(g, host)
			g.Expect(hosteligibility.Lost(host)).To(BeTrue())
		}).Should(Succeed())
		decided := host.DeepCopy()
		Expect(pool.Patch(ctx, host, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"since":"then"}}}`)))).To(Succeed())
		r := &hostwatch.Reconciler{Client: pool, APIReader: oldHost{Reader: pool, host: decided}}
		_, err := r.End(ctx, runtimev1alpha1.HostReference{Name: host.Name, UID: host.UID, Generation: present()})
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
		read(Default, host)
		Expect(host.Status.EndedHostGeneration).To(BeEmpty())
	})
})

// oldHost answers a read of a Host with host.
type oldHost struct {
	client.Reader
	host *runtimev1alpha1.Host
}

func (o oldHost) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if h, ok := obj.(*runtimev1alpha1.Host); ok {
		*h = *o.host.DeepCopy()
		return nil
	}
	return o.Reader.Get(ctx, key, obj, opts...)
}
