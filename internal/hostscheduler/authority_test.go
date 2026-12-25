// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// E2: the host scheduler reserves and binds nothing while the cell holds no
// valid execution authority, reports why on the copy, and places it once
// the authority is valid again, and checks it again between a reservation
// and its binding.
var _ = Describe("the host scheduler without execution authority", Serial, func() {
	ctx := context.Background()

	// setup makes a live host of its own, and returns a client of the cell
	// as its broker, the host, and create, which creates the bindable
	// instance copy web in a namespace of its own.
	setup := func() (client.Client, string, func(...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance) {
		ns := names.SimpleNameGenerator.GenerateName("hostauth-")
		deleteInstances(ns)
		broker, err := client.New(cellEnv.BrokerConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { cellEnv.GrantAuthority(ctx) })
		host := ns + "-a"
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")}}}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) }, ctx)
		Expect(pool.Status().Apply(ctx, runtimeac.Host(host).WithStatus(runtimeac.HostStatus().WithNetworkPlugins(
			runtimeac.NetworkPlugin().WithName("evpn").WithDeviceKinds(runtimev1alpha1.DeviceKindTAP).WithReady(true).WithUnlimited(true))),
			client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		markReady(ctx, host, metav1.ConditionTrue)
		for range 2 {
			lease := coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host)).WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
			Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
		Expect(testenv.ReadyHost(ctx, pool, host)).To(Succeed())
		return broker, host, func(change ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
			inst := &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web", Labels: map[string]string{runtimev1alpha1.LabelCell: testCell, runtimev1alpha1.LabelMachineUID: "m-web"}},
				Spec: runtimev1alpha1.MachineInstanceSpec{
					MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-web")},
					Epoch:      1, Role: runtimev1alpha1.RoleActive, Power: runtimev1alpha1.PowerOn,
					Class:      runtimev1alpha1.InstanceClass{Name: "c-1", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
					CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
					Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
				},
			}
			for _, f := range change {
				f(inst)
			}
			Expect(pool.Create(ctx, inst)).To(Succeed())
			if len(inst.Spec.Interfaces) == 0 {
				return inst
			}
			na := &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web.eth0", OwnerReferences: []metav1.OwnerReference{{
					APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
				}}},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"},
					CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive},
			}
			Expect(pool.Create(ctx, na)).To(Succeed())
			na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
			Expect(pool.Status().Update(ctx, na)).To(Succeed())
			return inst
		}
	}
	scheduled := func(g Gomega, inst *runtimev1alpha1.MachineInstance) *metav1.Condition {
		got := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
		return meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
	}
	hostRef := func(g Gomega, inst *runtimev1alpha1.MachineInstance) *runtimev1alpha1.HostReference {
		got := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
		return got.Spec.HostRef
	}
	boundTo := func(inst *runtimev1alpha1.MachineInstance, host string) func(g Gomega) {
		return func(g Gomega) {
			ref := hostRef(g, inst)
			g.Expect(ref).NotTo(BeNil())
			g.Expect(ref.Name).To(Equal(host))
		}
	}

	It("reserves and binds nothing, reports AuthorityUnavailable, and binds once the authority is valid", func() {
		broker, host, create := setup()
		By("revoking the cell's authority, as its broker does on central's loss marker")
		testenv.SetCellAuthority(ctx, broker, &runtimev1alpha1.CellAuthority{RevokedLoss: "loss-e2", Message: "test"})
		inst := create()
		Eventually(func(g Gomega) {
			c := scheduled(g, inst)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAuthorityUnavailable))
			g.Expect(c.Message).To(ContainSubstring("loss-e2"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(hostRef(g, inst)).To(BeNil(), "no binding without authority")
			rec := &runtimev1alpha1.HostAllocation{}
			if err := pool.Get(ctx, client.ObjectKey{Name: host}, rec); err == nil {
				for _, e := range rec.Spec.Entries {
					g.Expect(e.InstanceUID).NotTo(Equal(inst.UID), "no reservation without authority")
				}
			}
		}).WithTimeout(3 * time.Second).Should(Succeed())

		By("an authority within the skew and margin of its end refuses as well")
		testenv.GrantCellAuthority(ctx, broker, time.Now().Add(2*time.Second))
		Consistently(func(g Gomega) { g.Expect(hostRef(g, inst)).To(BeNil()) }).WithTimeout(6 * time.Second).Should(Succeed())

		By("granting the authority")
		testenv.GrantCellAuthority(ctx, broker, time.Now().Add(time.Hour))
		Eventually(boundTo(inst, host)).Should(Succeed())
	})

	It("binds what only holds a place all the same, as nothing ever runs for it", func() {
		broker, host, create := setup()
		testenv.SetCellAuthority(ctx, broker, &runtimev1alpha1.CellAuthority{RevokedLoss: "loss-e2", Message: "test"})
		place := create(func(i *runtimev1alpha1.MachineInstance) {
			i.Name, i.Spec.Role, i.Spec.Reservation = "web.e1", runtimev1alpha1.RoleReservation, &runtimev1alpha1.InstanceReservation{}
			i.Spec.Interfaces = nil
		})
		Eventually(boundTo(place, host)).Should(Succeed())
		By("its role staying what it is, so that nothing runs for it later either")
		got := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(place), got)).To(Succeed())
		got.Spec.Role = runtimev1alpha1.RoleActive
		Expect(pool.Update(ctx, got)).To(MatchError(ContainSubstring("for good")))
	})

	It("checks the authority again before it binds what it reserved", func() {
		broker, host, create := setup()
		var revoked atomic.Bool
		hook := func(step string) {
			if step == hostscheduler.StepReserve && revoked.CompareAndSwap(false, true) {
				testenv.SetCellAuthority(ctx, broker, &runtimev1alpha1.CellAuthority{RevokedLoss: "loss-bind", Message: "test"})
			}
		}
		afterWrite.Store(&hook)
		DeferCleanup(func() { afterWrite.Store(nil) })
		inst := create()
		Eventually(func(g Gomega) {
			c := scheduled(g, inst)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAuthorityUnavailable))
		}).Should(Succeed())
		Expect(revoked.Load()).To(BeTrue(), "revoked right after the reservation")
		Consistently(func(g Gomega) { g.Expect(hostRef(g, inst)).To(BeNil(), "reserved, then refused before the binding") }).
			WithTimeout(3 * time.Second).Should(Succeed())

		afterWrite.Store(nil)
		testenv.GrantCellAuthority(ctx, broker, time.Now().Add(time.Hour))
		Eventually(boundTo(inst, host)).Should(Succeed())
	})
})
