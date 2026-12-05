// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet_test

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/pkg/poollet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance reconciler", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// newInstance creates, as the broker and the host scheduler would leave
	// it, a pool instance copy bound to host:
	//   - Active at epoch 1, power On, class 1 cpu / 1Gi
	//   - interface eth0
	//   - volumes root (a grant) and scratch (a 1Gi emptyDisk)
	// Its ERI ids are ci-<name> (instance), m-<name> (Machine),
	// cn-<name>-eth0 and cv-<name>-root (grants).
	newInstance := func(name, host string, mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: map[string]string{
				runtimev1alpha1.LabelCentralUID: "ci-" + name,
				runtimev1alpha1.LabelPool:       testPool,
				runtimev1alpha1.LabelHost:       host,
			}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: types.UID("m-" + name)},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Power:      runtimev1alpha1.PowerOn,
				Class:      runtimev1alpha1.InstanceClass{Name: "small", Resources: resources("1", "1Gi")},
				PoolRef:    &runtimev1alpha1.LocalObjectReference{Name: testPool},
				HostRef:    &runtimev1alpha1.LocalObjectReference{Name: host},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
				Volumes: []runtimev1alpha1.InstanceVolume{
					{Name: "root", AttachmentName: name + ".root"},
					{Name: "scratch", EmptyDisk: &runtimev1alpha1.EmptyDiskSource{Size: ptr.To(resource.MustParse("1Gi"))}},
				},
			},
		}
		for _, m := range mutate {
			m(inst)
		}
		Expect(pool.Create(ctx, inst)).To(Succeed())
		return inst
	}

	// newGrants creates inst's grant copies, Ready at its epoch, each volume
	// grant's context given by volumeContext.
	newGrants := func(inst *runtimev1alpha1.MachineInstance, volumeContext func(volume string) []byte) {
		for _, iface := range inst.Spec.Interfaces {
			na := &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: iface.AttachmentName, Labels: map[string]string{
					runtimev1alpha1.LabelCentralUID: "cn-" + inst.Name + "-" + iface.Name,
				}},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{
					ClassName: "evpn", InstanceName: inst.Name, Interface: iface.Name,
					PoolRef: &runtimev1alpha1.LocalObjectReference{Name: testPool},
					Epoch:   inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive,
				},
			}
			Expect(pool.Create(ctx, na)).To(Succeed())
			na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-net-context")}
			Expect(pool.Status().Update(ctx, na)).To(Succeed())
		}
		for _, vol := range inst.Spec.Volumes {
			if vol.AttachmentName == "" {
				continue
			}
			volume := inst.Name + "-" + vol.Name
			va := &runtimev1alpha1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: vol.AttachmentName, Labels: map[string]string{
					runtimev1alpha1.LabelCentralUID: "cv-" + volume,
				}},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{
					VolumeRef:    runtimev1alpha1.LocalObjectReference{Name: volume},
					InstanceName: inst.Name, Volume: vol.Name,
					PoolRef: &runtimev1alpha1.LocalObjectReference{Name: testPool},
					Epoch:   inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive,
				},
			}
			Expect(pool.Create(ctx, va)).To(Succeed())
			va.Status = runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: volumeContext(volume)}
			Expect(pool.Status().Update(ctx, va)).To(Succeed())
		}
	}

	ready := func(g Gomega, name string) *metav1.Condition {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionReady)
		g.Expect(c).NotTo(BeNil())
		g.Expect(c.ObservedGeneration).To(Equal(inst.Generation))
		return c
	}
	expectState := func(name string, state runtimev1alpha1.InstanceState) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(state))
			g.Expect(ready(g, name).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	}
	expectReason := func(name, reason string) {
		Eventually(func(g Gomega) {
			c := ready(g, name)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(reason))
		}).Should(Succeed())
	}
	setPower := func(name string, power runtimev1alpha1.Power) {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
			inst.Spec.Power = power
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "poollet-"}}
		Expect(pool.Create(ctx, ns)).To(Succeed())
		DeferCleanup(pool.Delete, ctx, ns)
	})

	It("attaches every interface before it creates the machine, with central ids, the Machine subject and the epoch", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectState("web", runtimev1alpha1.InstanceStateRunning)
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(inst.Status.Host).To(Equal(h.name))
		Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerPoollet))

		calls := h.calls.all()
		Expect(len(calls)).To(BeNumerically(">=", 2))
		Expect(calls[0].Method).To(Equal(networknodev1alpha1.NetworkNode_Attach_FullMethodName))
		Expect(calls[1].Method).To(Equal(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName))

		attach := calls[0].Request.(*networknodev1alpha1.AttachRequest)
		Expect(attach.GetAttachmentId()).To(Equal("cn-web-eth0"))
		Expect(attach.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(attach.GetSubject().GetInterface()).To(Equal("eth0"))
		Expect(attach.GetEpoch()).To(Equal(int64(1)))
		Expect(attach.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		Expect(attach.GetContext()).To(Equal([]byte("fake-net-context")))
		Expect(attach.GetAcceptedDeviceKinds()).To(ConsistOf(corev1alpha1.DeviceKind_DEVICE_KIND_TAP))

		create := calls[1].Request.(*machinev1alpha1.CreateMachineRequest)
		Expect(create.GetRef().GetId()).To(Equal("ci-web"))
		Expect(create.GetRef().GetMachineId()).To(Equal("m-web"))
		Expect(create.GetRef().GetEpoch()).To(Equal(int64(1)))
		Expect(create.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		Expect(create.GetSpec().GetPower()).To(Equal(machinev1alpha1.Power_POWER_ON))
		Expect(create.GetSpec().GetResources().GetCpuMillis()).To(Equal(int64(1000)))
		Expect(create.GetSpec().GetResources().GetMemoryBytes()).To(Equal(int64(1 << 30)))
		Expect(create.GetSpec().GetInterfaces()).To(HaveLen(1))
		Expect(create.GetSpec().GetInterfaces()[0].GetDevice().GetTap()).NotTo(BeNil())
		Expect(create.GetSpec().GetVolumes()).To(HaveLen(2))
		root, scratch := create.GetSpec().GetVolumes()[0], create.GetSpec().GetVolumes()[1]
		Expect(root.GetDevice().GetConnection().GetDriver()).To(Equal("fake"))
		Expect(root.GetDevice().GetConnection().GetHandle()).To(Equal("web-root"))
		Expect(scratch.GetDevice().GetEmptyDisk().GetSizeBytes()).To(Equal(int64(1 << 30)))

		By("holding the attached interface's grant copy until it is detached")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.eth0"), na)).To(Succeed())
		Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerPoollet))
	})

	It("waits for every grant copy to be Ready before calling the host", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		expectReason("web", runtimev1alpha1.ReasonWaitingForGrants)
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())

		newGrants(inst, fakes.VolumeContext)
		expectState("web", runtimev1alpha1.InstanceStateRunning)
	})

	It("waits, without calling the host, while a grant copy is at another epoch", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		inst.Spec.Epoch = 2 // the grant copies are created at epoch 2
		newGrants(inst, fakes.VolumeContext)

		expectReason("web", runtimev1alpha1.ReasonWaitingForGrants)
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("waits, without calling the host, while a grant copy is being deleted, and keeps holding it", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web", runtimev1alpha1.InstanceStateRunning)

		Expect(pool.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.eth0"}})).To(Succeed())
		expectReason("web", runtimev1alpha1.ReasonWaitingForGrants)
		settled := len(h.calls.all())
		Consistently(func(g Gomega) {
			g.Expect(h.calls.all()).To(HaveLen(settled))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerPoollet), "the interface is still attached")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(h.network.AttachmentIDs()).To(ConsistOf("cn-web-eth0"))
	})

	It("powers the machine off and back on through UpdatePower", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web", runtimev1alpha1.InstanceStateRunning)

		setPower("web", runtimev1alpha1.PowerOff)
		expectState("web", runtimev1alpha1.InstanceStateStopped)
		Expect(h.calls.last(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName).(*machinev1alpha1.UpdatePowerRequest).GetPower()).
			To(Equal(machinev1alpha1.Power_POWER_OFF))

		setPower("web", runtimev1alpha1.PowerOn)
		expectState("web", runtimev1alpha1.InstanceStateRunning)
		Expect(h.calls.last(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName).(*machinev1alpha1.UpdatePowerRequest).GetPower()).
			To(Equal(machinev1alpha1.Power_POWER_ON))
	})

	It("releases everything on delete, then drops its finalizers, leaving the host empty", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web", runtimev1alpha1.InstanceStateRunning)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))

		methods := h.calls.methods()
		deleted := slices.Index(methods, machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)
		detached := slices.Index(methods, networknodev1alpha1.NetworkNode_Detach_FullMethodName)
		Expect(deleted).To(BeNumerically(">=", 0))
		Expect(detached).To(BeNumerically(">", deleted), "the machine goes before its devices")
		detach := h.calls.last(networknodev1alpha1.NetworkNode_Detach_FullMethodName).(*networknodev1alpha1.DetachRequest)
		Expect(detach.GetAttachmentId()).To(Equal("cn-web-eth0"))
		Expect(detach.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(detach.GetEpoch()).To(Equal(int64(1)))

		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.eth0"), na)).To(Succeed())
		Expect(na.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerPoollet))
	})

	It("releases an instance without a central UID, which acquired nothing, with nothing but cleanup calls", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			delete(i.Labels, runtimev1alpha1.LabelCentralUID)
		})
		newGrants(inst, fakes.VolumeContext)
		expectReason("web", runtimev1alpha1.ReasonInvalid)
		Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
		Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerPoollet))

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		// Its grant copy carries an attachment id, so release detaches it
		// anyway: an extra Detach is safe, a missed one leaks.
		Expect(h.calls.methods()).To(HaveEach(networknodev1alpha1.NetworkNode_Detach_FullMethodName))
		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
	})

	It("drops its finalizer from a grant copy that lost its central UID, rather than holding it forever", func() {
		h := newFakeHost()
		h.start()
		By("a grant copy the poollet holds, whose central-uid label is gone")
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.eth0"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web", Interface: "eth0",
				PoolRef: &runtimev1alpha1.LocalObjectReference{Name: testPool},
				Epoch:   1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(pool.Create(ctx, na)).To(Succeed())
		Expect(pool.Apply(ctx, runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).
			WithFinalizers(runtimev1alpha1.FinalizerPoollet), client.FieldOwner(poollet.FieldManager))).To(Succeed())
		Expect(pool.Get(ctx, key(na.Name), na)).To(Succeed())
		na.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-net-context")}
		Expect(pool.Status().Update(ctx, na)).To(Succeed())

		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Volumes = i.Spec.Volumes[1:] // scratch only
		})
		expectReason("web", runtimev1alpha1.ReasonInvalid)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(pool.Get(ctx, key(na.Name), na)).To(Succeed())
		Expect(na.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerPoollet))
		Expect(h.calls.methods()).NotTo(ContainElement(networknodev1alpha1.NetworkNode_Detach_FullMethodName))
	})

	It("stops calling the host once it reports a stale epoch", func() {
		h := newFakeHost()
		By("a newer epoch of the same Machine already holding the host")
		_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref:  &machinev1alpha1.MachineRef{Id: "newer", MachineId: "m-web", Epoch: 2},
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
		})
		Expect(err).NotTo(HaveOccurred())
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectReason("web", runtimev1alpha1.ReasonSuperseded)
		settled := len(h.calls.all())
		Consistently(func() int { return len(h.calls.all()) }).WithTimeout(3 * time.Second).Should(Equal(settled))
	})

	It("reports Conflict, and keeps retrying, when the host holds a different machine under the instance's id", func() {
		h := newFakeHost()
		_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref:  &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-web", Epoch: 1},
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 2000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
		})
		Expect(err).NotTo(HaveOccurred())
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectReason("web", runtimev1alpha1.ReasonConflict)
		creates := func() int {
			n := 0
			for _, m := range h.calls.methods() {
				if m == machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName {
					n++
				}
			}
			return n
		}
		Eventually(creates).Should(BeNumerically(">=", 2), "a conflict is retried after the resync interval")
	})

	It("reports an undecodable volume context Invalid, without calling the host", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), func(string) []byte { return []byte("not a volume connection") })

		expectReason("web", runtimev1alpha1.ReasonInvalid)
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("reports a class without cpu Invalid, without attaching anything", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Class.Resources = resources("0", "1Gi")
		}), fakes.VolumeContext)

		expectReason("web", runtimev1alpha1.ReasonInvalid)
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("converges after a restart without duplicating anything", func() {
		h := newFakeHost()
		stop := h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web", runtimev1alpha1.InstanceStateRunning)

		stop()
		before := len(h.calls.all())
		h.start()
		Eventually(func() []string { return h.calls.methods()[before:] }).
			Should(ContainElement(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName))
		expectState("web", runtimev1alpha1.InstanceStateRunning)
		Expect(h.machineCount()).To(Equal(1))
		Expect(h.network.AttachmentIDs()).To(ConsistOf("cn-web-eth0"))
	})

	It("ignores instances bound to another host", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", "some-other-host"), fakes.VolumeContext)

		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(BeEmpty())
			g.Expect(inst.Status.Host).To(BeEmpty())
			g.Expect(h.calls.all()).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reports a MigrationTarget instance Unsupported and calls nothing", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role = runtimev1alpha1.RoleMigrationTarget
		}), fakes.VolumeContext)

		expectReason("web", runtimev1alpha1.ReasonUnsupported)
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("reconciles nothing while the host's endpoints fail their check", func() {
		h := newFakeHost(func(h *fakeHost) { h.machines.Services = nil })
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(BeEmpty())
			g.Expect(h.calls.all()).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})
})
