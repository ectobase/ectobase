// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Provider readiness per host incarnation (cell allocation and fencing
// design §4.26, §7 #66). Who may write a report is
// internal/admission/providerprincipal's TestReportStatus; that a report
// observes its own hostRef only, api/runtime's validation; that an
// attachment-specific obligation leaves the host Ready, test/envtest's
// refused Migration Fence.
var _ = Describe("provider readiness", func() {
	ctx := context.Background()
	poolA := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "pool-a", UID: "pool-a-uid"}
	poolB := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "pool-b", UID: "pool-b-uid"}
	evpn := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: "evpn", UID: testenv.PluginUID}

	var ns, host string
	BeforeEach(func() {
		ns = names.SimpleNameGenerator.GenerateName("hostsched-ready-")
		host = ns + "-h"
		deleteInstances(ns)
	})
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns, Name: name} }
	run := func(machine string) client.ObjectKey { return key(testenv.ExecutionName(machine)) }

	// newHost creates the Host, live, Ready and cleared, with a Ready report
	// of its machine runtime and of evpn, and returns its UID.
	newHost := func() types.UID {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host}, Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("16Gi"),
		}}}
		Expect(pool.Create(ctx, h)).To(Succeed())
		// Before the instances (deleteInstances) and even if the spec fails: a
		// host left behind would take the next spec's.
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) }, ctx)
		// Renewed twice: the scheduler takes a host only once it saw a
		// renewal happen.
		for range 2 {
			lease := coordinationv1ac.Lease(host, runtimev1alpha1.DefaultHostLeaseNamespace).WithSpec(coordinationv1ac.LeaseSpec().
				WithHolderIdentity(testenv.HostLeaseHolder(ctx, pool, host)).WithLeaseDurationSeconds(120).WithRenewTime(metav1.NewMicroTime(time.Now())))
			Expect(pool.Apply(ctx, lease, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		}
		markReady(ctx, host, metav1.ConditionTrue)
		Expect(testenv.ReadyHost(ctx, pool, host, "evpn")).To(Succeed())
		return h.UID
	}
	setReport := func(p runtimev1alpha1.ProviderReference, status metav1.ConditionStatus, reason string) {
		GinkgoHelper()
		Expect(testenv.SetReport(ctx, pool, host, p, &metav1.Condition{Status: status, Reason: reason, Message: "set by the spec"})).To(Succeed())
	}

	// create creates the execution of the Machine name, or its instance of no assignment, with an interface on evpn
	// if network, and a volume of each of pools, every grant copy Ready. The
	// grant of a pool without a UID names no storage provider, as central
	// makes it while the pool is not registered.
	create := func(name string, undelegated, network bool, pools ...runtimev1alpha1.ProviderReference) {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Labels: map[string]string{runtimev1alpha1.LabelCell: testCell}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID(ns + name)},
				Power:      runtimev1alpha1.PowerOn,
				Class: runtimev1alpha1.InstanceClass{Name: "tiny", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi"),
				}},
				CellRef: &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
			},
		}
		if network {
			inst.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: testenv.ExecutionName(name) + ".eth0"}}
		}
		for _, p := range pools {
			inst.Spec.Volumes = append(inst.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: p.Name, AttachmentName: testenv.ExecutionName(name) + "." + p.Name})
		}
		if undelegated {
			inst.Name, inst.Labels[runtimev1alpha1.LabelMachineUID] = testenv.ExecutionName(name), ns+name
			inst.Spec.Epoch, inst.Spec.Role = testenv.ExecutionEpoch, runtimev1alpha1.RoleActive
			Expect(pool.Create(ctx, inst)).To(Succeed())
		} else {
			Expect(testenv.CreateExecution(ctx, pool, inst)).To(Succeed())
		}
		meta := func(grant string) metav1.ObjectMeta {
			return metav1.ObjectMeta{Namespace: ns, Name: inst.Name + "." + grant, OwnerReferences: []metav1.OwnerReference{{
				APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance", Name: inst.Name, UID: inst.UID, Controller: ptr.To(true),
			}}}
		}
		if network {
			na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: meta("eth0"), Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: "eth0",
				PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: evpn.Name, UID: evpn.UID},
				CellRef:   inst.Spec.CellRef, Epoch: 2, Mode: runtimev1alpha1.GrantModeActive,
			}}
			Expect(testenv.CreateGrant(ctx, pool, na)).To(Succeed())
			na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
			Expect(pool.Status().Update(ctx, na)).To(Succeed())
		}
		for _, p := range pools {
			va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: meta(p.Name), Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: name + "-" + p.Name}, InstanceName: inst.Name, InstanceUID: inst.UID, Volume: p.Name,
				StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: p.Name, UID: p.UID},
				CellRef:            inst.Spec.CellRef, Epoch: 2, Mode: runtimev1alpha1.GrantModeActive,
			}}
			va.Labels = map[string]string{storagev1alpha1.LabelVolumePool: p.Name}
			if p.UID == "" {
				va.Spec.StorageProviderRef = nil
			}
			Expect(testenv.CreateGrant(ctx, pool, va)).To(Succeed())
			va.Status = runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")}
			Expect(pool.Status().Update(ctx, va)).To(Succeed())
		}
	}
	newInstance := func(name string, network bool, pools ...runtimev1alpha1.ProviderReference) {
		GinkgoHelper()
		create(name, false, network, pools...)
	}
	remove := func(names ...string) {
		GinkgoHelper()
		for _, n := range names {
			inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: testenv.ExecutionName(n)}}
			Expect(client.IgnoreNotFound(pool.Delete(ctx, inst))).To(Succeed())
			Eventually(pool.Get).WithArguments(ctx, run(n), inst).Should(Satisfy(apierrors.IsNotFound))
		}
	}
	placed := func(names ...string) {
		GinkgoHelper()
		for _, n := range names {
			Eventually(func(g Gomega) {
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, run(n), inst)).To(Succeed())
				g.Expect(inst.Spec.HostRef).NotTo(BeNil())
				g.Expect(inst.Spec.HostRef.Name).To(Equal(host))
			}).Should(Succeed(), n)
		}
	}
	// blocked waits until each instance is refused for provider, telling why,
	// and is bound to no host.
	blocked := func(provider, why string, names ...string) {
		GinkgoHelper()
		for _, n := range names {
			Eventually(func(g Gomega) {
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, run(n), inst)).To(Succeed())
				g.Expect(inst.Spec.HostRef).To(BeNil())
				c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonProviderIneligible))
				g.Expect(c.Message).To(And(ContainSubstring(provider), ContainSubstring(why)))
			}).Should(Succeed(), n)
		}
	}

	It("blocks the placements that need a provider not Ready on this host incarnation, and no other (§7 #66)", func() {
		uid := newHost()
		setReport(poolA, metav1.ConditionTrue, "Ready")
		setReport(poolB, metav1.ConditionTrue, "Ready")
		newInstance("before", true, poolA, poolB)
		placed("before")

		By("pool A holding a host-wide obligation")
		setReport(poolA, metav1.ConditionFalse, runtimev1alpha1.ReasonOutstandingHostFence)
		newInstance("diskless", true)
		newInstance("on-b", true, poolB)
		newInstance("on-a", true, poolA)
		newInstance("on-both", false, poolA, poolB)
		placed("diskless", "on-b")
		blocked("VolumePool pool-a", runtimev1alpha1.ReasonOutstandingHostFence, "on-a", "on-both")
		placed("before") // bound before: a readiness loss unbinds nothing

		By("its report gone: missing is not Ready")
		reportA := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", uid, poolA.Kind, poolA.UID)}}
		Expect(pool.Delete(ctx, reportA)).To(Succeed())
		blocked("VolumePool pool-a", "NoProviderReport", "on-a", "on-both")
		newInstance("on-b-again", false, poolB)
		placed("on-b-again")

		By("its report Ready again: both placed, the report alone waking them")
		setReport(poolA, metav1.ConditionTrue, "Ready")
		placed("on-a", "on-both")

		By("the host recreated: A's report still names the earlier incarnation")
		remove("before", "diskless", "on-b", "on-a", "on-both", "on-b-again")
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host}}
		Expect(pool.Delete(ctx, h)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, client.ObjectKey{Name: host}, h).Should(Satisfy(apierrors.IsNotFound))
		Expect(newHost()).NotTo(Equal(uid))
		setReport(poolB, metav1.ConditionTrue, "Ready")
		Expect(pool.Get(ctx, client.ObjectKeyFromObject(reportA), &runtimev1alpha1.HostProviderStatus{})).NotTo(HaveOccurred())
		newInstance("diskless-2", true)
		newInstance("on-b-2", true, poolB)
		newInstance("on-a-2", true, poolA)
		newInstance("on-both-2", false, poolA, poolB)
		placed("diskless-2", "on-b-2")
		blocked("VolumePool pool-a", "NoProviderReport", "on-a-2", "on-both-2")
	})

	It("refuses an instance whose volume's pool is not registered, naming the pool, until the grant copy names it", func() {
		newHost()
		late := runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "pool-late"}
		create("early", true, false, late)
		blocked("VolumePool pool-late", "not registered", "early")

		By("the pool registered, and its report Ready: the grant copy does not name it yet")
		late.UID = "pool-late-uid"
		setReport(late, metav1.ConditionTrue, "Ready")
		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, run("early"), inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("the reference delivered: it alone wakes the instance")
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(pool.Get(ctx, key("early.e2.pool-late"), va)).To(Succeed())
		va.Spec.StorageProviderRef = &runtimev1alpha1.StorageProviderReference{Name: late.Name, UID: late.UID}
		Expect(pool.Update(ctx, va)).To(Succeed())
		placed("early")
	})

	It("blocks every placement while the host's machine runtime is not Ready", func() {
		newHost()
		setReport(poolA, metav1.ConditionTrue, "Ready")
		setReport(runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: runtimev1alpha1.MachineRuntimeProvider}, metav1.ConditionFalse, "RuntimeUnhealthy")
		newInstance("bare", false)
		newInstance("on-evpn", true)
		newInstance("on-a", true, poolA)
		blocked("MachineRuntime machineruntime", "RuntimeUnhealthy", "bare", "on-evpn", "on-a")
	})
})
