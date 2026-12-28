// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance reconciler", func() {
	ctx := context.Background()
	var ns *corev1.Namespace
	var volumeEpochs int64 // how much further a volume's epoch is than its Machine's

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	// hostOf is where each Machine's execution is to run.
	hostOf := map[string]string{}
	// idOf is the ERI id of the machine of the execution name.
	idOf := func(name string) string {
		GinkgoHelper()
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		return string(inst.UID)
	}

	// grantsOf are the grants of inst, with interfaces on the plugins given.
	grantsOf := func(inst *runtimev1alpha1.MachineInstance, plugins map[string]string) []client.Object {
		mode, machine := runtimev1alpha1.GrantModeActive, inst.Spec.MachineRef.Name
		if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
			mode = runtimev1alpha1.GrantModeMigrationTarget
		}
		var out []client.Object
		for _, iface := range inst.Spec.Interfaces {
			plugin := plugins[iface.Name]
			if plugin == "" {
				plugin = "evpn"
			}
			out = append(out, &runtimev1alpha1.NetworkAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: iface.AttachmentName, Labels: map[string]string{
					runtimev1alpha1.LabelCentralUID: "cn-" + machine + "-" + iface.Name}},
				Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID, Interface: iface.Name,
					PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, CellRef: inst.Spec.CellRef, Epoch: inst.Spec.Epoch, Mode: mode},
			})
		}
		for _, vol := range inst.Spec.Volumes {
			volume := machine + "-" + vol.Name
			out = append(out, &runtimev1alpha1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: vol.AttachmentName, Labels: map[string]string{
					runtimev1alpha1.LabelCentralUID: "cv-" + volume, storagev1alpha1.LabelVolumeUID: "vu-" + volume}},
				Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: volume}, InstanceName: inst.Name, InstanceUID: inst.UID,
					Volume: vol.Name, CellRef: inst.Spec.CellRef, Epoch: inst.Spec.Epoch + volumeEpochs, Mode: mode},
			})
		}
		return out
	}

	// newInstance creates, as the cell's controllers do, the execution <machine>.e2,
	// which newGrants binds to host:
	//   - at epoch 2, power On, class 1 cpu / 1Gi
	//   - interface eth0
	//   - volume root
	// The Machine's UID is m-<machine>. The ERI id of its machine is its own UID. Those of
	// its grants are cn-<machine>-eth0.2 and cv-<machine>-root.2, and the root Volume's
	// UID is vu-<machine>-root.
	newInstance := func(machine, host string, mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		name := testenv.ExecutionName(machine)
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + machine)},
				Epoch:      testenv.ExecutionEpoch,
				Role:       runtimev1alpha1.RoleExecution,
				Power:      runtimev1alpha1.PowerOn,
				Class:      runtimev1alpha1.InstanceClass{Name: "small", Resources: resources("1", "1Gi")},
				CellRef:    &runtimev1alpha1.CellObjectReference{Name: testCell, UID: "cell-uid"},
				Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: name + ".eth0"}},
				Volumes: []runtimev1alpha1.InstanceVolume{
					{Name: "root", AttachmentName: name + ".root"},
				},
			},
		}
		for _, m := range mutate {
			m(inst)
		}
		hostOf[machine] = host
		if inst.Spec.Role == runtimev1alpha1.RoleMigrationTarget {
			inst.Spec.Migration = &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "attempt-" + machine}
			inst.Spec.MigrationGroup = "group"
			Expect(testenv.CreateTarget(ctx, pool, inst, grantsOf(inst, nil)...)).To(Succeed())
			return inst
		}
		Expect(testenv.CreateExecution(ctx, pool, inst)).To(Succeed())
		return inst
	}

	// newGrantsVia creates inst's grants as the cell's controllers do, each interface's
	// pinned to its plugin from plugins ("evpn" when it names none), and has them Ready, as
	// their providers do, each volume's context given by volumeContext. Then it binds
	// inst and them to its host, as the scheduler does, which the volumes' provider
	// authorizes.
	newGrantsVia := func(inst *runtimev1alpha1.MachineInstance, plugins map[string]string, volumeContext func(volume string) []byte) {
		grants := grantsOf(inst, plugins)
		for _, g := range grants {
			Expect(testenv.CreateGrant(ctx, pool, g)).To(Succeed())
			switch g := g.(type) {
			case *runtimev1alpha1.NetworkAttachment:
				// Its provider commits it once it is bound (see takeOver).
				g.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("fake-net-context"), Conditions: handedOverNow()}
			case *runtimev1alpha1.VolumeAttachment:
				g.Status = runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: volumeContext(g.Spec.VolumeRef.Name), Conditions: handedOverNow()}
			}
			Expect(pool.Status().Update(ctx, g)).To(Succeed())
		}
		// Only then: a host acts on what is bound to it.
		Expect(testenv.BindReserved(ctx, pool, inst, hostOf[inst.Spec.MachineRef.Name])).To(Succeed())
		b := &runtimev1alpha1.HostBinding{Revision: 1, HostRef: *inst.Spec.HostRef, InstanceUID: inst.UID, MachineEpoch: inst.Spec.Epoch}
		for _, g := range grants {
			switch g := g.(type) {
			case *runtimev1alpha1.NetworkAttachment:
				g.Labels[runtimev1alpha1.LabelHost], g.Annotations = b.HostRef.Name, testenv.HostUIDAnnotation(inst)
				Expect(pool.Update(ctx, g)).To(Succeed())
				changeStatus(ctx, g, func() { g.Status.HostBinding = b })
			case *runtimev1alpha1.VolumeAttachment:
				Expect(testenv.LabelVolume(ctx, pool, g, b.HostRef)).To(Succeed())
				changeStatus(ctx, g, func() { g.Status.HostBinding = b })
				changeStatus(ctx, g, func() {
					g.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: b.HostRef, Credential: []byte("credential-of-" + g.Spec.VolumeRef.Name)}
				})
			}
		}
	}

	// newGrants is newGrantsVia with every interface on plugin evpn.
	newGrants := func(inst *runtimev1alpha1.MachineInstance, volumeContext func(volume string) []byte) {
		newGrantsVia(inst, nil, volumeContext)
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
	expectReadyWith := func(name, reason string) {
		Eventually(func(g Gomega) {
			c := ready(g, name)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(reason))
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
		// A cell has no Namespace objects (cell-apiserver spec §3.4): a namespace is a name.
		volumeEpochs = 0
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SimpleNameGenerator.GenerateName("computelet-")}}
	})

	It("attaches every interface before it creates the machine, with central ids, the Machine subject and the epoch", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		Expect(inst.Status.Host).To(Equal(h.name))
		Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))

		// Its machine is read first (an observation, ungated), to tell what
		// the host has from what the allocation must allow (design §4.8).
		calls := h.calls.butReads()
		Expect(len(calls)).To(BeNumerically(">=", 3))
		Expect(calls[0].Method).To(Equal(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName))
		Expect(calls[1].Method).To(Equal(volumepluginv1alpha1.VolumePlugin_Stage_FullMethodName))
		Expect(calls[2].Method).To(Equal(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName))

		attach := calls[0].Request.(*networkpluginv1alpha1.AttachRequest)
		Expect(attach.GetAttachmentId()).To(Equal("cn-web-eth0.2"))
		Expect(attach.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(attach.GetSubject().GetInterface()).To(Equal("eth0"))
		Expect(attach.GetEpoch()).To(Equal(int64(2)))
		Expect(attach.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		Expect(attach.GetContext()).To(Equal([]byte("fake-net-context")))
		Expect(attach.GetAcceptedDeviceKinds()).To(ConsistOf(corev1alpha1.DeviceKind_DEVICE_KIND_TAP))

		create := calls[2].Request.(*machinev1alpha1.CreateMachineRequest)
		Expect(create.GetRef().GetId()).To(Equal(string(inst.UID)))
		Expect(create.GetRef().GetMachineId()).To(Equal("m-web"))
		Expect(create.GetRef().GetEpoch()).To(Equal(int64(2)))
		Expect(create.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		Expect(create.GetSpec().GetPower()).To(Equal(machinev1alpha1.Power_POWER_ON))
		Expect(create.GetSpec().GetResources().GetCpuMillis()).To(Equal(int64(1000)))
		Expect(create.GetSpec().GetResources().GetMemoryBytes()).To(Equal(int64(1 << 30)))
		Expect(create.GetSpec().GetInterfaces()).To(HaveLen(1))
		Expect(create.GetSpec().GetInterfaces()[0].GetDevice().GetTap()).NotTo(BeNil())
		Expect(create.GetSpec().GetVolumes()).To(HaveLen(1))
		root := create.GetSpec().GetVolumes()[0]
		Expect(root.GetDevice().GetBlockPath()).To(Equal("/dev/fake/cv-web-root.2"))

		By("holding the attached interface's grant copy until it is detached")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
	})

	It("runs an instance whose volume grant carries its Volume's epoch, not the instance's", func() {
		h := newFakeHost()
		volumeEpochs = 5
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		h.start()
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(h.calls.last(volumepluginv1alpha1.VolumePlugin_Stage_FullMethodName).(*volumepluginv1alpha1.StageRequest).GetEpoch()).To(Equal(int64(7)))
	})

	// A copy labelled for another host while its owner is bound here is what
	// the cell refuses to store (I1: the label names its owner's binding);
	// an unlabelled one, as a takeback leaves it, is the state that remains.
	It("never reads a grant copy not labelled for its host, even one its instance names (§6)", func() {
		h := newFakeHost()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		By("removing the network grant copy's host label")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		delete(na.Labels, runtimev1alpha1.LabelHost)
		uid := na.Annotations[runtimev1alpha1.AnnotationHostUID]
		delete(na.Annotations, runtimev1alpha1.AnnotationHostUID)
		Expect(pool.Update(ctx, na)).To(Succeed())
		na.Labels[runtimev1alpha1.LabelHost] = "someone-else"
		na.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: uid}
		err := pool.Update(ctx, na)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "labelling it for a host its owner is not bound to: %v", err)
		By("starting the computelet only now, so it never saw the copy labelled for its host")
		h.start()
		expectReason("web.e2", runtimev1alpha1.ReasonWaitingForGrants)
		Consistently(h.calls.methods).WithTimeout(2 * time.Second).ShouldNot(ContainElement(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName))
	})

	It("waits for every grant copy to be Ready before calling the host", func() {
		h := newFakeHost()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		By("a grant that is no longer Ready, once the instance is bound")
		na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0"}}
		changeStatus(ctx, na, func() { na.Status.Phase = runtimev1alpha1.GrantPhasePending })
		h.start()
		expectReason("web.e2", runtimev1alpha1.ReasonWaitingForGrants)
		Consistently(h.calls.butReads).WithTimeout(2 * time.Second).Should(BeEmpty())

		changeStatus(ctx, na, func() { na.Status.Phase = runtimev1alpha1.GrantPhaseReady })
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("waits, without calling the host, while a grant copy is being deleted, and keeps holding it", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		Expect(pool.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0"}})).To(Succeed())
		expectReason("web.e2", runtimev1alpha1.ReasonWaitingForGrants)
		settled := len(h.calls.all())
		Consistently(func(g Gomega) {
			g.Expect(h.calls.all()).To(HaveLen(settled))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "the interface is still attached")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(h.network.AttachmentIDs()).To(ConsistOf("cn-web-eth0.2"))
	})

	It("powers the machine off and back on through UpdatePower", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		setPower("web.e2", runtimev1alpha1.PowerOff)
		expectState("web.e2", runtimev1alpha1.InstanceStateStopped)
		Expect(h.calls.last(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName).(*machinev1alpha1.UpdatePowerRequest).GetPower()).
			To(Equal(machinev1alpha1.Power_POWER_OFF))

		setPower("web.e2", runtimev1alpha1.PowerOn)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(h.calls.last(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName).(*machinev1alpha1.UpdatePowerRequest).GetPower()).
			To(Equal(machinev1alpha1.Power_POWER_ON))
	})

	It("releases everything on delete, then drops its finalizers, leaving the host empty", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))

		methods := h.calls.methods()
		deleted := slices.Index(methods, machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)
		detached := slices.Index(methods, networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName)
		Expect(deleted).To(BeNumerically(">=", 0))
		Expect(detached).To(BeNumerically(">", deleted), "the machine goes before its devices")
		detach := h.calls.last(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName).(*networkpluginv1alpha1.DetachRequest)
		Expect(detach.GetAttachmentId()).To(Equal("cn-web-eth0.2"))
		Expect(detach.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(detach.GetEpoch()).To(Equal(int64(2)))

		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		Expect(na.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
	})

	// A cell runs no garbage collector and adds no foregroundDeletion of its
	// own; one set by hand, as a collector would, must stay.
	It("drops only its own finalizer from a deleted instance, foregroundDeletion included", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		patch := client.MergeFrom(inst.DeepCopy())
		inst.Finalizers = append(inst.Finalizers, metav1.FinalizerDeleteDependents)
		Expect(pool.Patch(ctx, inst, patch)).To(Succeed())
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		DeferCleanup(func() {
			// Nothing removes foregroundDeletion here.
			got := &runtimev1alpha1.MachineInstance{}
			if err := pool.Get(ctx, key("web.e2"), got); err == nil {
				patch := client.MergeFrom(got.DeepCopy())
				got.Finalizers = nil
				Expect(client.IgnoreNotFound(pool.Patch(ctx, got, patch))).To(Succeed())
			}
		})
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed(), "the deletion ended before foregroundDeletion was removed")
			g.Expect(got.Finalizers).To(ConsistOf(metav1.FinalizerDeleteDependents))
		}).Should(Succeed())
		Expect(h.machineCount()).To(BeZero())
	})

	// running starts a computelet on a fresh fake host, and brings instance
	// web to Running on it.
	running := func(mutate ...func(*fakeHost)) (*fakeHost, *runtimev1alpha1.MachineInstance) {
		h := newFakeHost(mutate...)
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		return h, inst
	}
	// expectHeld expects the instance, its interface's grant copy and its
	// root volume's grant copy to keep the computelet's finalizer.
	expectHeld := func() {
		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.root"), va)).To(Succeed())
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "the machine may still use the disk")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	}
	expectReleased := func() {
		Eventually(pool.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(pool.Get(ctx, key("web.e2.root"), va)).To(Succeed())
		Expect(va.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
		Expect(na.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
	}
	unavailable := status.Error(codes.Unavailable, "injected")
	notFound := status.Error(codes.NotFound, "injected")

	// dropInterfaces removes every interface from instance web's spec, as
	// the cell agent does when they are removed from the Machine.
	dropInterfaces := func() {
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			inst.Spec.Interfaces = nil
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
	}
	deleteGrantCopy := func() {
		Expect(pool.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0"}})).To(Succeed())
	}
	// expectLetGo expects the computelet to let go of obj, a grant that is being deleted.
	// Its provider's finalizer, which nobody takes off here, keeps it.
	expectLetGo := func(obj client.Object, name string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(name), obj)).To(Succeed())
			g.Expect(obj.GetDeletionTimestamp()).NotTo(BeNil())
			g.Expect(obj.GetFinalizers()).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).Should(Succeed())
	}

	It("detaches an interface removed from a running instance, and drops its finalizer from the deleted grant copy", func() {
		h, _ := running()

		dropInterfaces()
		deleteGrantCopy()
		expectLetGo(&runtimev1alpha1.NetworkAttachment{}, "web.e2.eth0")
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
		detach := h.calls.last(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName).(*networkpluginv1alpha1.DetachRequest)
		Expect(detach.GetAttachmentId()).To(Equal("cn-web-eth0.2"))
		Expect(detach.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(detach.GetSubject().GetInterface()).To(Equal("eth0"))

		Expect(h.calls.count(machinev1alpha1.MachineRuntime_DetachInterface_FullMethodName)).To(BeNumerically(">", 0))

		By("keeping the machine")
		Expect(h.machineCount()).To(Equal(1))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("releases, on delete, an interface removed while the computelet was away", func() {
		h := newFakeHost()
		stop := h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		stop()
		dropInterfaces()
		deleteGrantCopy()
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		h.start()

		Eventually(pool.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		expectLetGo(&runtimev1alpha1.NetworkAttachment{}, "web.e2.eth0")
		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
	})

	It("keeps every finalizer while DeleteMachine fails, and detaches nothing before it succeeds", func() {
		h, inst := running()
		h.calls.failWith(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName, unavailable)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName) }).Should(BeNumerically(">=", 2))
		expectHeld()
		Expect(h.calls.methods()).NotTo(ContainElement(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName))

		h.calls.failWith(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName, nil)
		expectReleased()
		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
	})

	It("keeps every finalizer while Detach fails", func() {
		h, inst := running()
		h.calls.failWith(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName, unavailable)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func() int { return h.calls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName) }).Should(BeNumerically(">=", 2))
		expectHeld()

		h.calls.failWith(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName, nil)
		expectReleased()
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
	})

	It("hot-unplugs a volume removed from a running instance before it lets its grant copy go, and holds it while the unplug fails", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Volumes = append(i.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "data", AttachmentName: "web.e2.data"})
		})
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		plugged := func() []string {
			got, err := h.rawMachines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: idOf("web.e2")})
			Expect(err).NotTo(HaveOccurred())
			var names []string
			for _, v := range got.GetMachine().GetVolumes() {
				names = append(names, v.GetName())
			}
			return names
		}
		Expect(plugged()).To(ConsistOf("root", "data"))
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).Should(Succeed())

		By("removing the volume while the machine cannot unplug it")
		h.calls.failWith(machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName, unavailable)
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			got.Spec.Volumes = got.Spec.Volumes[:1]
			g.Expect(pool.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Expect(pool.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.data"}})).To(Succeed())
		expectReadyWith("web.e2", runtimev1alpha1.ReasonVolumeDetachFailed)
		Consistently(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "the disk is still plugged")
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(plugged()).To(ContainElement("data"))

		By("letting the unplug through")
		h.calls.failWith(machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName, nil)
		expectLetGo(&runtimev1alpha1.VolumeAttachment{}, "web.e2.data")
		Expect(plugged()).To(ConsistOf("root"))
		detach := h.calls.last(machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName).(*machinev1alpha1.DetachVolumeRequest)
		Expect(detach.GetName()).To(Equal("data"))
		Expect(detach.GetRef().GetId()).To(Equal(idOf("web.e2")))
		Expect(detach.GetRef().GetEpoch()).To(Equal(int64(2)))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	Describe("grant copies being deleted while the instance names their volumes", func() {
		volumes := []string{"web.e2.data", "web.e2.logs"}
		var h *fakeHost
		var inst *runtimev1alpha1.MachineInstance
		plugged := func() []string {
			got, err := h.rawMachines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: idOf("web.e2")})
			Expect(err).NotTo(HaveOccurred())
			var names []string
			for _, v := range got.GetMachine().GetVolumes() {
				names = append(names, v.GetName())
			}
			return names
		}
		// It ends with the grant copies being deleted, and the guest running on.
		BeforeEach(func() {
			h = newFakeHost()
			h.start()
			inst = newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
				i.Spec.Volumes = append(i.Spec.Volumes,
					runtimev1alpha1.InstanceVolume{Name: "data", AttachmentName: "web.e2.data"}, runtimev1alpha1.InstanceVolume{Name: "logs", AttachmentName: "web.e2.logs"})
			})
			newGrants(inst, fakes.VolumeContext)
			expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
			for _, name := range volumes {
				Expect(pool.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name}})).To(Succeed())
			}
			expectReason("web.e2", runtimev1alpha1.ReasonWaitingForGrants)
			Consistently(func(g Gomega) {
				for _, name := range volumes {
					va := &runtimev1alpha1.VolumeAttachment{}
					g.Expect(pool.Get(ctx, key(name), va)).To(Succeed())
					g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
				}
				g.Expect(plugged()).To(ConsistOf("root", "data", "logs"))
				got := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
				g.Expect(got.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
			}).WithTimeout(3 * time.Second).Should(Succeed())
		})
		expectVolumesLetGo := func() {
			GinkgoHelper()
			for _, name := range volumes {
				expectLetGo(&runtimev1alpha1.VolumeAttachment{}, name)
			}
		}

		It("ends the machine with all of its disks when the instance goes, and lets the volumes go after it", func() {
			Expect(pool.Delete(ctx, inst)).To(Succeed())
			expectReleased()
			expectVolumesLetGo()
			Expect(h.machineCount()).To(BeZero())
			methods := h.calls.methods()
			Expect(methods).NotTo(ContainElement(machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName))
			Expect(slices.Index(methods, volumepluginv1alpha1.VolumePlugin_Unstage_FullMethodName)).To(BeNumerically(">", slices.Index(methods, machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)))
			Expect(h.volumePlugin.AttachmentIDs()).To(BeEmpty())
		})

		It("lets the volumes go once the machine is powered off", func() {
			Eventually(func(g Gomega) {
				got := &runtimev1alpha1.MachineInstance{}
				g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
				got.Spec.Power = runtimev1alpha1.PowerOff
				g.Expect(pool.Update(ctx, got)).To(Succeed())
			}).Should(Succeed())
			expectVolumesLetGo()
			expectReason("web.e2", runtimev1alpha1.ReasonWaitingForGrants) // for the volumes to come again
			got := &runtimev1alpha1.MachineInstance{}
			Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			Expect(got.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
			Expect(plugged()).To(ConsistOf("root"))
			Expect(h.volumePlugin.AttachmentIDs()).To(ConsistOf("cv-web-root.2"))
			methods := h.calls.methods()
			Expect(slices.Index(methods, machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName)).To(
				BeNumerically(">", slices.Index(methods, machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName)))
		})
	})

	It("never hot-unplugs the boot volume, and holds its grant copy until the machine is deleted", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		By("deleting the boot volume's grant copy while the machine runs")
		Expect(pool.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.root"}})).To(Succeed())
		expectReason("web.e2", runtimev1alpha1.ReasonBootVolumeInUse)
		Consistently(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.root"), va)).To(Succeed())
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(h.calls.methods()).NotTo(ContainElement(machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName))

		By("deleting the instance, whose machine goes first")
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		expectLetGo(&runtimev1alpha1.VolumeAttachment{}, "web.e2.root")
		Expect(h.machineCount()).To(BeZero())
	})

	It("counts an ERI NotFound of DeleteMachine as done", func() {
		h, inst := running()
		h.calls.failWith(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName, notFound)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		expectReleased()
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)).To(BeNumerically(">=", 1))
	})

	It("keeps an interface held whose plugin attached it in this boot and now answers NotFound, until it answers OK", func() {
		h, inst := running()
		detach := networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName
		h.calls.failWith(detach, notFound)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(h.calls.count(detach)).To(BeNumerically(">=", 2))
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			i := slices.IndexFunc(host.Status.Conditions, func(c metav1.Condition) bool { return c.Reason == runtimev1alpha1.ReasonPluginStateLost })
			g.Expect(i).NotTo(Equal(-1), "%v", host.Status.Conditions)
			g.Expect(host.Status.Conditions[i].Status).To(Equal(metav1.ConditionFalse))
			g.Expect(host.Status.Conditions[i].Message).To(ContainSubstring("eth0"), "what is held")
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		h.calls.failWith(detach, nil)
		expectReleased()
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
	})

	It("retries a transient error with backoff, and says what the start waits for", func() {
		h := newFakeHost()
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, unavailable)
		h.start()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		Eventually(func(g Gomega) {
			c := ready(g, "web.e2")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPending))
			g.Expect(c.Message).To(ContainSubstring("creating machine"))
			g.Expect(c.Message).To(ContainSubstring(status.Convert(unavailable).Message()))
		}).Should(Succeed())
		Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		before := inst.Status.DeepCopy()

		// Nothing changes the instance after its grants are Ready, so
		// repeated creates come from the error's backoff.
		Eventually(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName) }).Should(BeNumerically(">=", 3))
		Consistently(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Status).To(Equal(*before))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, nil)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	hostReady := func(g Gomega, h *fakeHost) *metav1.Condition {
		host := &runtimev1alpha1.Host{}
		g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
		c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
		g.Expect(c).NotTo(BeNil())
		return c
	}

	It("gives up a hanging call about one VM after CallTimeout, and its Host stays Ready and takes another VM", func() {
		h := newFakeHost()
		h.start(func(o *computelet.Options) { o.CallTimeout, o.RuntimeStallThreshold = 200*time.Millisecond, 1 })
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		setPower("web.e2", runtimev1alpha1.PowerOff)
		expectState("web.e2", runtimev1alpha1.InstanceStateStopped)

		power := machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName
		h.calls.hang(power, true)
		before := h.calls.count(power)
		setPower("web.e2", runtimev1alpha1.PowerOn)
		Eventually(func(g Gomega) {
			g.Expect(hostReady(g, h).Status).To(Equal(metav1.ConditionTrue))
			g.Expect(h.calls.count(power)-before).To(BeNumerically(">=", 4), "each hanging call is given up")
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			c := ready(g, "web.e2")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Message).To(ContainSubstring("updating power"))
		}).Should(Succeed(), "the VM says what it waits for")
		newGrants(newInstance("db", h.name), fakes.VolumeContext)
		expectState("db.e2", runtimev1alpha1.InstanceStateRunning)
		// A beat is a second.
		Consistently(func(g Gomega) {
			g.Expect(hostReady(g, h).Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(3 * time.Second).Should(Succeed())

		h.calls.hang(power, false)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("reports its Host not Ready while the runtime does not list its machines, until it answers again", func() {
		h := newFakeHost()
		h.start(func(o *computelet.Options) { o.CallTimeout = 200 * time.Millisecond })
		Eventually(func(g Gomega) {
			g.Expect(hostReady(g, h).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
		list := machinev1alpha1.MachineRuntime_ListMachines_FullMethodName
		h.calls.hang(list, true)
		Eventually(func(g Gomega) {
			c := hostReady(g, h)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonEndpointsUnavailable))
			g.Expect(c.Message).To(ContainSubstring("ListMachines calls timed out"))
		}).Should(Succeed())

		h.calls.hang(list, false)
		Eventually(func(g Gomega) {
			g.Expect(hostReady(g, h).Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})

	It("observes the machine again every resync interval", func() {
		h, _ := running(func(h *fakeHost) { h.machines.StateDelay = 2 * time.Second })

		By("powering the machine off behind the computelet's back")
		_, err := h.rawMachines.UpdatePower(ctx, &machinev1alpha1.UpdatePowerRequest{
			Ref:   &machinev1alpha1.MachineRef{Id: idOf("web.e2"), MachineId: "m-web", Epoch: 2},
			Power: machinev1alpha1.Power_POWER_OFF,
		})
		Expect(err).NotTo(HaveOccurred())
		// No event reaches the computelet: only its resync sees the machine stop.
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
		}).Should(Succeed())
		By("powering it back on, as the instance wants")
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("attaches each interface through its own plugin's socket, with the device kinds the runtime and the plugin share", func() {
		routed := fake.NewNetworkPlugin()
		routed.Provider = "routed.test"
		routedCalls := &callLog{}
		routedConn := &recorder{ClientConnInterface: fake.Serve(GinkgoT(), routed.Register), log: routedCalls}
		h := newFakeHost()
		h.start(func(o *computelet.Options) {
			o.Plugins = append(o.Plugins, computelet.PluginEndpoint{Endpoint: "routed", Conn: routedConn})
		})
		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: "web.e2.eth1"})
		})
		newGrantsVia(inst, map[string]string{"eth1": "routed.test"}, fakes.VolumeContext)

		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(h.network.AttachmentIDs()).To(ConsistOf("cn-web-eth0.2"))
		Expect(routed.AttachmentIDs()).To(ConsistOf("cn-web-eth1.2"))
		attach := routedCalls.last(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName).(*networkpluginv1alpha1.AttachRequest)
		Expect(attach.GetAcceptedDeviceKinds()).To(ConsistOf(corev1alpha1.DeviceKind_DEVICE_KIND_TAP))

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func() int { return len(routed.AttachmentIDs()) + len(h.network.AttachmentIDs()) }).Should(BeZero())
		Expect(routedCalls.last(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName).(*networkpluginv1alpha1.DetachRequest).GetAttachmentId()).To(Equal("cn-web-eth1.2"))
		for _, c := range h.calls.all() {
			if d, ok := c.Request.(*networkpluginv1alpha1.DetachRequest); ok {
				Expect(d.GetAttachmentId()).To(Equal("cn-web-eth0.2"), "nothing is detached through another plugin's socket")
			}
		}
	})

	It("reports PluginUnavailable for an interface whose plugin the host does not have, and attaches nothing through another socket", func() {
		h := newFakeHost()
		h.start()
		newGrantsVia(newInstance("web", h.name), map[string]string{"eth0": "ovn.test"}, fakes.VolumeContext)

		Eventually(func(g Gomega) {
			c := ready(g, "web.e2")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("ovn.test"), ContainSubstring(h.name)))
		}).Should(Succeed())
		Consistently(func() int { return h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName) }).WithTimeout(3 * time.Second).Should(BeZero())
		Expect(h.machineCount()).To(BeZero())
	})

	// runningOnRouted runs instance web on a fresh host whose second socket
	// serves plugin routed.test, its eth0 on evpn and its eth1 on routed.test.
	runningOnRouted := func() (*fakeHost, *fake.NetworkPlugin, *callLog, *runtimev1alpha1.MachineInstance) {
		routed := fake.NewNetworkPlugin()
		routed.Provider = "routed.test"
		routedCalls := &callLog{}
		routedConn := &recorder{ClientConnInterface: fake.Serve(GinkgoT(), routed.Register), log: routedCalls}
		h := newFakeHost()
		h.start(func(o *computelet.Options) {
			o.Plugins = append(o.Plugins, computelet.PluginEndpoint{Endpoint: "routed", Conn: routedConn})
		})
		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Interfaces = append(i.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: "web.e2.eth1"})
		})
		newGrantsVia(inst, map[string]string{"eth1": "routed.test"}, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(routed.AttachmentIDs()).To(ConsistOf("cn-web-eth1.2"))
		return h, routed, routedCalls, inst
	}
	// dropPlugin makes routed's socket fail its contract check (it serves no
	// NetworkPlugin), or pass it again (back), and waits for host to show it.
	dropPlugin := func(h *fakeHost, routed *fake.NetworkPlugin, back bool) {
		var services []string
		if back {
			services = []string{networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName}
		}
		routed.SetIdentity("routed.test", services)
		routed.Restart() // what a process answers GetInfo stands
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			g.Expect(slices.ContainsFunc(host.Status.NetworkPlugins, func(p runtimev1alpha1.NetworkPlugin) bool {
				return p.Name == "routed.test" && p.Ready == back
			})).To(BeTrue(), "it stays listed")
		}).Should(Succeed())
	}
	pluginsCondition := func(g Gomega) *metav1.Condition {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionNetworkPluginsReady)
	}
	detachesOf := func(calls *callLog, id string) int {
		n := 0
		for _, c := range calls.all() {
			if d, ok := c.Request.(*networkpluginv1alpha1.DetachRequest); ok && d.GetAttachmentId() == id {
				n++
			}
		}
		return n
	}

	// Spec §4.1: a plugin dropped while in use leaves running machines their
	// NICs; the host only takes no new NIC of it.
	It("keeps observing a running machine whose interface's plugin the host drops, reports that apart from Ready, and detaches nothing", func() {
		h, routed, routedCalls, _ := runningOnRouted()

		dropPlugin(h, routed, false)
		Eventually(func(g Gomega) {
			c := pluginsCondition(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("eth1"), ContainSubstring("routed.test"), ContainSubstring(h.name)))
			g.Expect(ready(g, "web.e2").Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())

		By("the machine is still observed: a power-off it did not ask for is corrected")
		powers := h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName)
		_, err := h.rawMachines.UpdatePower(ctx, &machinev1alpha1.UpdatePowerRequest{
			Ref:   &machinev1alpha1.MachineRef{Id: idOf("web.e2"), MachineId: "m-web", Epoch: 2},
			Power: machinev1alpha1.Power_POWER_OFF,
		})
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName) }).Should(BeNumerically(">", powers))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(routedCalls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName)).To(BeZero())
		Expect(detachesOf(h.calls, "cn-web-eth1.2")).To(BeZero(), "nothing is detached through another plugin's socket")
		Expect(routed.AttachmentIDs()).To(ConsistOf("cn-web-eth1.2"))

		By("the plugin is back: the condition goes")
		dropPlugin(h, routed, true)
		Eventually(func(g Gomega) { g.Expect(pluginsCondition(g)).To(BeNil()) }).Should(Succeed())
		Expect(ready(Default, "web.e2").Status).To(Equal(metav1.ConditionTrue))
	})

	It("holds an interface whose plugin is gone while its instance is deleted, says how to free it, and detaches it once the plugin is back", func() {
		h, routed, routedCalls, inst := runningOnRouted()
		dropPlugin(h, routed, false)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func(g Gomega) {
			c := pluginsCondition(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonPluginUnavailable))
			g.Expect(c.Message).To(And(ContainSubstring("eth1"), ContainSubstring("routed.test"), ContainSubstring(h.name),
				ContainSubstring("restore"), ContainSubstring(runtimev1alpha1.FinalizerComputelet)))
		}).Should(Succeed())
		Eventually(h.network.AttachmentIDs).Should(BeEmpty(), "the other interface is released")
		Expect(h.machineCount()).To(BeZero())
		Consistently(func(g Gomega) {
			g.Expect(routedCalls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName)).To(BeZero())
			g.Expect(detachesOf(h.calls, "cn-web-eth1.2")).To(BeZero(), "nothing is detached through another plugin's socket")
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth1"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			g.Expect(got.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(routed.AttachmentIDs()).To(ConsistOf("cn-web-eth1.2"))

		By("the plugin is back: the interface is detached through it, and the deletion completes")
		dropPlugin(h, routed, true)
		Eventually(func() error { return pool.Get(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}) }).Should(Satisfy(apierrors.IsNotFound))
		Expect(routed.AttachmentIDs()).To(BeEmpty())
		Expect(detachesOf(routedCalls, "cn-web-eth1.2")).To(BeNumerically(">=", 1))
	})

	// supersededHost is a started fake host on which a newer epoch of the
	// Machine m-web already holds the machine, so instance web is
	// superseded. Its record is cleared first: once the machine runs there,
	// no inventory clears it (a foreign machine).
	supersededHost := func() *fakeHost {
		h := newFakeHost()
		h.start()
		Expect(testenv.ReadyHost(ctx, pool, h.name)).To(Succeed())
		_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref:  &machinev1alpha1.MachineRef{Id: "newer", MachineId: "m-web", Epoch: 3},
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
		})
		Expect(err).NotTo(HaveOccurred())
		return h
	}
	poke := func(obj client.Object) {
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
			labels := obj.GetLabels()
			labels["poked"] = time.Now().Format("150405.000000")
			obj.SetLabels(labels)
			g.Expect(pool.Update(ctx, obj)).To(Succeed())
		}).Should(Succeed())
	}

	It("stops calling the host once it reports a stale epoch, whatever changes then", func() {
		h := supersededHost()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)
		// A pass queued before the computelet's cache showed Superseded may
		// still call the host. The settling point is the first time the
		// count holds for longer than the resync interval: by then the
		// status write's own event has been reconciled from a cache that
		// shows Superseded. An instance that kept calling never settles.
		calls := func() int { return len(h.calls.all()) }
		var settled int
		Eventually(func(g Gomega) {
			settled = calls()
			g.Consistently(calls).WithTimeout(1500 * time.Millisecond).Should(Equal(settled))
		}).Should(Succeed())
		By("changing the instance and its grant copies, which enqueues the instance")
		poke(&runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2"}})
		poke(&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0"}})
		poke(&runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.root"}})
		Consistently(calls).WithTimeout(3 * time.Second).Should(Equal(settled))
		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)
	})

	It("releases a superseded instance on delete", func() {
		h := supersededHost()
		inst := newInstance("web", h.name)
		newGrants(inst, fakes.VolumeContext)
		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		del := h.calls.last(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)
		Expect(del).NotTo(BeNil())
		Expect(del.(*machinev1alpha1.DeleteMachineRequest).GetRef().GetId()).To(Equal(string(inst.UID)))
		Expect(h.calls.last(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName)).NotTo(BeNil())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
		By("leaving the newer epoch's machine alone")
		Expect(h.machineCount()).To(Equal(1))
	})

	It("reports Conflict, and keeps retrying, when the host holds a different machine under the instance's id", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name)
		// The record clears before the machine runs: a foreign machine keeps it
		// quarantined.
		Expect(testenv.ReadyHost(ctx, pool, h.name)).To(Succeed())
		_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
			Ref:  &machinev1alpha1.MachineRef{Id: string(inst.UID), MachineId: "m-web", Epoch: 2},
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE,
			Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 2000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
		})
		Expect(err).NotTo(HaveOccurred())
		newGrants(inst, fakes.VolumeContext)

		expectReason("web.e2", runtimev1alpha1.ReasonConflict)
		creates := func() int { return h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName) }
		// Once Conflict is written, the events still queued (the status
		// write, the grant finalizer) cause at most two more creates. Every
		// one after those comes from the resync.
		seen := creates()
		Eventually(creates).Should(BeNumerically(">=", seen+4), "a conflict is retried after the resync interval")
	})

	It("reports an undecodable volume context Invalid, without calling the host", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), func(string) []byte { return []byte("not a volume connection") })

		expectReason("web.e2", runtimev1alpha1.ReasonInvalid)
		Consistently(h.calls.butReads).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("is never given an instance of a class without cpu: its reservation is refused, so the host is not called", func() {
		h := newFakeHost()
		h.start()
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Role: runtimev1alpha1.RoleExecution, Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: resources("0", "1Gi")},
				HostRef: &runtimev1alpha1.HostReference{Name: h.name}},
		}
		// An allocation entry holds a positive cpu and memory (design §4.2):
		// no such instance is bound, and the computelet's own Invalid check
		// stays a defence only.
		Expect(testenv.CreateBound(ctx, pool, inst)).To(MatchError(ContainSubstring("must be present and positive")))
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())
	})

	It("converges after a restart without duplicating anything", func() {
		h := newFakeHost()
		slow := func(o *computelet.Options) { o.ResyncInterval = time.Hour }
		stop := h.start(slow)
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		stop()
		before := len(h.calls.all())
		h.start(slow)
		Eventually(func() []string { return h.calls.methods()[before:] }).
			Should(ContainElement(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName))
		methods := h.calls.methods()[before:]
		staged := slices.Index(methods, volumepluginv1alpha1.VolumePlugin_Stage_FullMethodName)
		Expect(staged).To(BeNumerically(">=", 0))
		Expect(staged).To(BeNumerically("<", slices.Index(methods, machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(h.machineCount()).To(Equal(1))
		Expect(h.network.AttachmentIDs()).To(ConsistOf("cn-web-eth0.2"))
	})

	It("ignores instances bound to another host", func() {
		h := newFakeHost()
		h.start()
		// Another registered host, whose computelet does not run here: a copy
		// is bound only to a Host that exists (B-bind).
		other := newFakeHost()
		newGrants(newInstance("web", other.name), fakes.VolumeContext)

		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(BeEmpty())
			g.Expect(inst.Status.Host).To(BeEmpty())
			g.Expect(h.calls.all()).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("realizes a MigrationTarget instance as a target: attaches and creates it in that mode, prepares it, and reports its endpoint", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name, asTarget)
		newGrants(inst, fakes.VolumeContext)

		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			g.Expect(got.Status.Migration).NotTo(BeNil())
			g.Expect(got.Status.Migration.Endpoint).To(Equal("fake://" + string(got.UID)))
			g.Expect(got.Status.State).To(Equal(runtimev1alpha1.InstanceStatePending), "AWAITING_MIGRATION")
			c := ready(g, "web.e2")
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonAwaitingMigration))
			g.Expect(got.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).Should(Succeed())

		attach := h.calls.last(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName).(*networkpluginv1alpha1.AttachRequest)
		Expect(attach.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET))
		Expect(attach.GetEpoch()).To(Equal(int64(2)))
		create := h.calls.last(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName).(*machinev1alpha1.CreateMachineRequest)
		Expect(create.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET))
		methods := h.calls.methods()
		Expect(slices.Index(methods, machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)).
			To(BeNumerically("<", slices.Index(methods, machinev1alpha1.MachineRuntime_PrepareMigration_FullMethodName)))
		Consistently(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName) }).
			WithTimeout(2*time.Second).Should(BeZero(), "a target's power waits for its promotion")

		By("releasing it on delete, which tombstones its target epoch on the host")
		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(pool.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(h.machineCount()).To(BeZero())
		Expect(h.network.AttachmentIDs()).To(BeEmpty())
		target := func(id string) error {
			_, err := h.rawMachines.CreateMachine(ctx, &machinev1alpha1.CreateMachineRequest{
				Ref:  &machinev1alpha1.MachineRef{Id: id, MachineId: "m-web", Epoch: 2},
				Mode: corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET,
				Spec: &machinev1alpha1.MachineSpec{Resources: &machinev1alpha1.Resources{CpuMillis: 1000, MemoryBytes: 1 << 30}, Power: machinev1alpha1.Power_POWER_ON},
			})
			return err
		}
		Expect(eristatus.Reason(target(string(inst.UID)))).To(Equal(eristatus.ReasonConflict), "the released id is never acquired again")
		Expect(eristatus.Reason(target("zombie"))).To(Equal(eristatus.ReasonModeConflict), "nor is the released target epoch, under a new id")
	})

	It("prepares a MigrationTarget once, across resyncs and a restart", func() {
		h := newFakeHost()
		stop := h.start()
		newGrants(newInstance("web", h.name, asTarget), fakes.VolumeContext)
		expectReason("web.e2", runtimev1alpha1.ReasonAwaitingMigration)
		prepare := machinev1alpha1.MachineRuntime_PrepareMigration_FullMethodName
		creates := func() int { return h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName) }
		prepares := func() int { return h.calls.count(prepare) }

		seen := creates()
		Eventually(creates).Should(BeNumerically(">=", seen+3), "the target is reconciled every resync")
		Expect(prepares()).To(Equal(1), "a repeated PrepareMigration may tear down the receiver")

		stop()
		seen = creates()
		h.start()
		Eventually(creates).Should(BeNumerically(">=", seen+3))
		Expect(prepares()).To(Equal(1), "the endpoint the target reported outlives the restart")
	})

	It("reconciles soon after the host's endpoints pass their check, without waiting for a resync", func() {
		h := newFakeHost()
		probe := identityv1alpha1.Identity_Probe_FullMethodName
		h.calls.failWith(probe, status.Error(codes.Unavailable, "injected"))
		h.start(func(o *computelet.Options) { o.ResyncInterval = time.Hour })
		Eventually(func(g Gomega) {
			host := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, host)).To(Succeed())
			c := meta.FindStatusCondition(host.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonEndpointsUnavailable))
		}).Should(Succeed())
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		// Every event of the instance and its grants is reconciled, and put
		// off, while the endpoints fail.
		Consistently(h.calls.all).WithTimeout(2 * time.Second).Should(BeEmpty())

		h.calls.failWith(probe, nil)
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
		}).WithTimeout(10 * time.Second).Should(Succeed())
	})

	It("reconciles nothing while the host's endpoints fail their check", func() {
		h := newFakeHost(func(h *fakeHost) { h.machines.Services = nil })
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		Consistently(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Finalizers).To(BeEmpty())
			g.Expect(h.calls.all()).To(BeEmpty())
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	// sendTo has the cell send the guest of web.e2 to endpoint, in another cell: central
	// orders it, the cell gives the Machine up on its record, and tells the source.
	sendTo := func(endpoint string) {
		GinkgoHelper()
		order := &runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: "attempt-1"}
		asg, inst := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web.e1"), asg)).To(Succeed())
		asg.Spec.Migration = order
		Expect(pool.Update(ctx, asg)).To(Succeed())
		asg.Status.Execution.Handover = &runtimev1alpha1.ExecutionHandover{AttemptID: order.AttemptID, State: runtimev1alpha1.HandoverSending, Endpoint: endpoint}
		Expect(pool.Status().Update(ctx, asg)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			inst.Spec.Migration = order
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
	}
	// withdraw asks the source not to send the guest any more.
	withdraw := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			inst.Spec.Migration.Withdrawn = true
			g.Expect(pool.Update(ctx, inst)).To(Succeed())
		}).Should(Succeed())
	}
	migrationOf := func(g Gomega, name string) *runtimev1alpha1.InstanceMigrationStatus {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key(name), inst)).To(Succeed())
		return inst.Status.Migration
	}
	expectMigration := func(name, endpoint string, phase runtimev1alpha1.InstanceMigrationPhase) {
		Eventually(func(g Gomega) {
			m := migrationOf(g, name)
			g.Expect(m).NotTo(BeNil())
			g.Expect(m.TargetEndpoint).To(Equal(endpoint))
			g.Expect(m.Phase).To(Equal(phase))
		}).Should(Succeed())
	}
	hooked := func(outcome fake.MigrationOutcome) func(*fakeHost) {
		return func(h *fakeHost) {
			h.machines.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome { return outcome }
		}
	}

	It("migrates a source to the endpoint it is given, once, and reports the phase", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationSucceeded)
		migrate := h.calls.last(machinev1alpha1.MachineRuntime_Migrate_FullMethodName).(*machinev1alpha1.MigrateRequest)
		Expect(migrate.GetRef().GetId()).To(Equal(idOf("web.e2")))
		Expect(migrate.GetTargetEndpoint()).To(Equal("fake://target"))
		Consistently(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_Migrate_FullMethodName) }).
			WithTimeout(3*time.Second).Should(Equal(1), "a migration to the endpoint is not started again")
	})

	It("observes a running migration every migration poll interval, not every resync, and stops once it ended", func() {
		// The migration takes a second; the resync interval is a minute. No
		// event reaches the computelet when the transfer completes: only the
		// migration poll sees it, so the lifecycle controller can switch
		// over, and the target's routes be promoted, without waiting a
		// resync.
		h := newFakeHost(func(h *fakeHost) { h.machines.StateDelay = time.Second })
		h.start(func(o *computelet.Options) {
			o.ResyncInterval = time.Minute
			o.MigrationPollInterval = 200 * time.Millisecond
		})
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		Eventually(h.calls.count).WithArguments(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName).Should(BeNumerically(">=", 1))

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationRunning)
		Eventually(func(g Gomega) {
			m := migrationOf(g, "web.e2")
			g.Expect(m).NotTo(BeNil())
			g.Expect(m.Phase).To(Equal(runtimev1alpha1.InstanceMigrationSucceeded))
		}).WithTimeout(3*time.Second).Should(Succeed(), "the poll sees the migration succeed within its interval of the transfer's end")

		By("falling back to the resync interval once the migration ended")
		create := machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName
		time.Sleep(500 * time.Millisecond) // the events of the report's write settle
		observed := h.calls.count(create)
		Consistently(h.calls.count).WithArguments(create).WithTimeout(3*time.Second).Should(Equal(observed),
			"a migration that ended is not polled")
	})

	It("never powers a source on again once its migration succeeded, its target endpoint set or withdrawn", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationSucceeded)

		By("stopping the source behind the computelet's back, as its hypervisor does once the Machine moved")
		_, err := h.rawMachines.UpdatePower(ctx, &machinev1alpha1.UpdatePowerRequest{
			Ref:   &machinev1alpha1.MachineRef{Id: idOf("web.e2"), MachineId: "m-web", Epoch: 2},
			Power: machinev1alpha1.Power_POWER_OFF,
		})
		Expect(err).NotTo(HaveOccurred())
		stopped := func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
			g.Expect(h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName)).To(BeZero(), "a second copy of the Machine would run")
		}
		Eventually(stopped).Should(Succeed())
		Consistently(stopped).WithTimeout(3 * time.Second).Should(Succeed())

		By("withdrawing the target endpoint, which leaves the source to its prune")
		withdraw()
		Consistently(stopped).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("reports a failed migration, and does not start it again", func() {
		h := newFakeHost(hooked(fake.MigrationFails))
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationFailed)
		Consistently(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_Migrate_FullMethodName) }).
			WithTimeout(3*time.Second).Should(Equal(1), "a Failed migration waits for the lifecycle controller's rollback")
	})

	It("reports a refused Migrate Failed, and does not call it again once the refusal clears", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		migrate := machinev1alpha1.MachineRuntime_Migrate_FullMethodName
		h.calls.failWith(migrate, eristatus.Conflict("injected"))

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationFailed)
		refused := h.calls.count(migrate)
		h.calls.failWith(migrate, nil)
		Consistently(func() int { return h.calls.count(migrate) }).
			WithTimeout(3*time.Second).Should(Equal(refused), "a Failed migration waits for the lifecycle controller's rollback")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationFailed)
	})

	It("reports a Migrate answered STALE_EPOCH Failed and the instance Superseded, and calls the host no more", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		h.calls.failWith(machinev1alpha1.MachineRuntime_Migrate_FullMethodName, eristatus.StaleEpoch("injected"))

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationFailed)
		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)
		settled := len(h.calls.all())
		Consistently(func() int { return len(h.calls.all()) }).WithTimeout(3 * time.Second).Should(Equal(settled))
	})

	It("cancels a running migration once its target endpoint is withdrawn, and keeps the machine running", func() {
		h := newFakeHost(hooked(fake.MigrationNeverFinishes))
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationRunning)
		withdraw()
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationCancelled)
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_CancelMigration_FullMethodName)).To(BeNumerically(">=", 1))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	// newTarget creates web.e2 on h as the target of a live migration from another cell,
	// with its grants, and waits for its endpoint.
	newTarget := func(h *fakeHost) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		inst := newInstance("web", h.name, asTarget)
		newGrants(inst, fakes.VolumeContext)
		Eventually(func(g Gomega) {
			m := migrationOf(g, "web.e2")
			g.Expect(m).NotTo(BeNil())
			g.Expect(m.Endpoint).NotTo(BeEmpty())
		}).Should(Succeed())
		return inst
	}

	// receive makes inst's host receive its attempt, paused, as a source's successful
	// transfer to it does, and waits until it says so.
	receive := func(h *fakeHost, inst *runtimev1alpha1.MachineInstance) {
		GinkgoHelper()
		Expect(h.machines.Receive(string(inst.UID), inst.Spec.Migration.ReceiveAttemptID)).To(BeTrue(), "the target is prepared for its attempt")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonGuestReceived))
		}).Should(Succeed())
	}

	// takeOver makes inst, which received its guest, the execution, as the cell's
	// controllers do. Its grants' providers promote its volumes and commit its networks as
	// they are bound there (see handoffPending).
	takeOver := func(inst *runtimev1alpha1.MachineInstance) {
		GinkgoHelper()
		Expect(testenv.TakeOver(ctx, pool, inst, func(obj client.Object) error {
			changeStatus(ctx, obj, func() {
				switch g := obj.(type) {
				case *runtimev1alpha1.NetworkAttachment:
					Expect(g.Status.Binding).NotTo(BeNil())
					g.Status.CommittedEpoch, g.Status.CommittedBinding = g.Spec.Epoch, g.Status.Binding.DeepCopy()
				case *runtimev1alpha1.VolumeAttachment:
					g.Status.PromotedEpoch = g.Spec.Epoch
					g.Status.Handover = &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverReleased, Complete: true}
				}
			})
			return nil
		})).To(Succeed())
	}
	// takenOver has web.e2 on h receive its guest and take its Machine over.
	takenOver := func(h *fakeHost) {
		GinkgoHelper()
		inst := newTarget(h)
		receive(h, inst)
		takeOver(inst)
	}
	promoted := func(g Gomega) bool {
		got := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
		return computelet.Promoted(got)
	}
	machinePromote := machinev1alpha1.MachineRuntime_Promote_FullMethodName

	It("holds a target whose Promote is answered STALE_EPOCH Superseded, and calls the host no more, across a restart", func() {
		h := newFakeHost()
		h.calls.failWith(machinePromote, eristatus.StaleEpoch("injected"))
		stop := h.start()
		takenOver(h)

		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)
		settled := len(h.calls.all())
		Consistently(func() int { return len(h.calls.all()) }).WithTimeout(3 * time.Second).Should(Equal(settled))
		stop()
		h.start()
		Consistently(func(g Gomega) {
			g.Expect(h.calls.all()).To(HaveLen(settled))
			g.Expect(promoted(g)).To(BeFalse())
		}).WithTimeout(3 * time.Second).Should(Succeed())
		expectReason("web.e2", runtimev1alpha1.ReasonSuperseded)
	})

	It("retries a Promote that fails transiently, across a restart, until the target is promoted", func() {
		h := newFakeHost()
		h.calls.failWith(machinePromote, unavailable)
		stop := h.start()
		takenOver(h)

		Eventually(func() int { return h.calls.count(machinePromote) }).Should(BeNumerically(">=", 3))
		Consistently(promoted).WithTimeout(time.Second).Should(BeFalse())
		stop()
		seen := h.calls.count(machinePromote)
		h.start()
		Eventually(func() int { return h.calls.count(machinePromote) }).Should(BeNumerically(">=", seen+2), "the restarted computelet promotes it still")

		h.calls.failWith(machinePromote, nil)
		Eventually(promoted).Should(BeTrue())
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("promotes a target that becomes the execution: its interfaces first, then its machine, then reports Promoted and runs it", func() {
		h := newFakeHost()
		h.start()
		takenOver(h)
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionPromoted)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(got.Generation))
		}).Should(Succeed())
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		methods := h.calls.methods()
		interfaces := slices.Index(methods, networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName)
		machine := slices.Index(methods, machinev1alpha1.MachineRuntime_Promote_FullMethodName)
		Expect(interfaces).To(BeNumerically(">=", 0))
		Expect(machine).To(BeNumerically(">", interfaces), "the interfaces go first: a pass stopped between finds the machine still a target")
		promote := h.calls.last(networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName).(*networkpluginv1alpha1.PromoteRequest)
		Expect(promote.GetAttachmentId()).To(Equal("cn-web-eth0.2"))
		Expect(promote.GetSubject().GetMachineId()).To(Equal("m-web"))
		Expect(promote.GetEpoch()).To(Equal(int64(2)))
		got, err := h.rawMachines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: idOf("web.e2")})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetMachine().GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))

		promoted := h.calls.count(machinev1alpha1.MachineRuntime_Promote_FullMethodName)
		Consistently(func() int { return h.calls.count(machinev1alpha1.MachineRuntime_Promote_FullMethodName) }).
			WithTimeout(3*time.Second).Should(Equal(promoted), "a promoted instance is not promoted again")
	})

	stageMethod := volumepluginv1alpha1.VolumePlugin_Stage_FullMethodName

	It("stages every volume grant on its VolumePlugin before it creates the machine, and gives the machine the staged device", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		methods := h.calls.methods()
		staged := slices.Index(methods, stageMethod)
		created := slices.Index(methods, machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)
		Expect(staged).To(BeNumerically(">=", 0))
		Expect(created).To(BeNumerically(">", staged), "the volume is staged before the machine is created")
		for _, c := range h.calls.all() {
			if c.Method == stageMethod {
				Expect(c.Request.(*volumepluginv1alpha1.StageRequest).GetAttachmentId()).To(Equal("cv-web-root.2"))
			}
		}
		stage := h.calls.last(stageMethod).(*volumepluginv1alpha1.StageRequest)
		Expect(stage.GetVolumeId()).To(Equal("vu-web-root"))
		Expect(stage.GetEpoch()).To(Equal(int64(2)))
		Expect(stage.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_ACTIVE))
		Expect(stage.GetConnection().GetHandle()).To(Equal("web-root"))

		create := h.calls.all()[created].Request.(*machinev1alpha1.CreateMachineRequest)
		root := create.GetSpec().GetVolumes()[0]
		Expect(root.GetDevice().GetBlockPath()).To(Equal("/dev/fake/cv-web-root.2"))
		Expect(root.GetBootOrder()).To(BeEquivalentTo(computelet.BootOrder))
		Expect(h.volumePlugin.AttachmentIDs()).To(Equal([]string{"cv-web-root.2"}))
	})

	It("holds every grant copy while Stage fails, and creates the machine once it succeeds", func() {
		h := newFakeHost()
		h.calls.failWith(stageMethod, unavailable)
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		Eventually(func() int { return h.calls.count(stageMethod) }).Should(BeNumerically(">=", 2))
		expectHeld()
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)).To(BeZero())

		h.calls.failWith(stageMethod, nil)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	unstageMethod := volumepluginv1alpha1.VolumePlugin_Unstage_FullMethodName

	It("unstages a volume only once its machine is deleted, and holds the grant copy until Unstage succeeds", func() {
		h, inst := running()
		h.calls.failWith(unstageMethod, unavailable)

		Expect(pool.Delete(ctx, inst)).To(Succeed())
		Eventually(func() int { return h.calls.count(unstageMethod) }).Should(BeNumerically(">=", 1))
		Consistently(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.root"), va)).To(Succeed())
			g.Expect(va.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet), "the volume is still staged")
		}).WithTimeout(3 * time.Second).Should(Succeed())

		h.calls.failWith(unstageMethod, nil)
		expectReleased()
		methods := h.calls.methods()
		deleted := slices.Index(methods, machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)
		Expect(deleted).To(BeNumerically(">=", 0))
		Expect(slices.Index(methods, unstageMethod)).To(BeNumerically(">", deleted), "Unstage waits for the machine to go")
		unstage := h.calls.last(unstageMethod).(*volumepluginv1alpha1.UnstageRequest)
		Expect(unstage.GetAttachmentId()).To(Equal("cv-web-root.2"))
		Expect(unstage.GetVolumeId()).To(Equal("vu-web-root"))
		Expect(h.volumePlugin.AttachmentIDs()).To(BeEmpty())
	})

	It("unstages a hot-unplugged volume after DetachVolume, then lets its grant copy go", func() {
		h := newFakeHost()
		h.start()
		inst := newInstance("web", h.name, func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Volumes = append(i.Spec.Volumes, runtimev1alpha1.InstanceVolume{Name: "data", AttachmentName: "web.e2.data"})
		})
		newGrants(inst, fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		Expect(h.volumePlugin.AttachmentIDs()).To(ConsistOf("cv-web-root.2", "cv-web-data.2"))

		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			got.Spec.Volumes = got.Spec.Volumes[:1]
			g.Expect(pool.Update(ctx, got)).To(Succeed())
		}).Should(Succeed())
		Expect(pool.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.data"}})).To(Succeed())
		expectLetGo(&runtimev1alpha1.VolumeAttachment{}, "web.e2.data")

		methods := h.calls.methods()
		detached := slices.Index(methods, machinev1alpha1.MachineRuntime_DetachVolume_FullMethodName)
		Expect(detached).To(BeNumerically(">=", 0))
		Expect(slices.Index(methods, unstageMethod)).To(BeNumerically(">", detached), "Unstage waits for the unplug")
		Expect(h.calls.last(unstageMethod).(*volumepluginv1alpha1.UnstageRequest).GetAttachmentId()).To(Equal("cv-web-data.2"))
		Expect(h.volumePlugin.AttachmentIDs()).To(Equal([]string{"cv-web-root.2"}))
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("stages a target's volumes as a migration target, and promotes them on the flip after its interfaces and before its machine", func() {
		h := newFakeHost()
		h.start()
		inst := newTarget(h)
		stage := h.calls.last(stageMethod).(*volumepluginv1alpha1.StageRequest)
		Expect(stage.GetMode()).To(Equal(corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET))
		Expect(stage.GetEpoch()).To(Equal(int64(2)))
		receive(h, inst)
		takeOver(inst)
		Eventually(promoted).Should(BeTrue())
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		methods := h.calls.methods()
		iface := slices.Index(methods, networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName)
		volume := slices.Index(methods, volumepluginv1alpha1.VolumePlugin_Promote_FullMethodName)
		machine := slices.Index(methods, machinev1alpha1.MachineRuntime_Promote_FullMethodName)
		Expect(iface).To(BeNumerically(">=", 0))
		Expect(volume).To(BeNumerically(">", iface))
		Expect(machine).To(BeNumerically(">", volume))
		promote := h.calls.last(volumepluginv1alpha1.VolumePlugin_Promote_FullMethodName).(*volumepluginv1alpha1.PromoteRequest)
		Expect(promote.GetAttachmentId()).To(Equal("cv-web-root.2"))
		Expect(promote.GetEpoch()).To(Equal(int64(2)))
	})

	It("inventories a paused received target as explained, and one whose received state is lost too, deleting and powering neither (B7.4b.16 Step 3b)", func() {
		h := newFakeHost()
		h.start()
		receive(h, newTarget(h))
		explainedOnly := func(g Gomega) {
			hh := &runtimev1alpha1.Host{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: h.name}, hh)).To(Succeed())
			inv := hh.Status.Inventory
			g.Expect(inv).NotTo(BeNil())
			g.Expect(inv.Machines).To(Equal(int32(1)))
			g.Expect(inv.Explained).To(Equal(int32(1)))
			g.Expect(inv.ForeignMachines).To(BeEmpty())
		}
		got, err := h.rawMachines.GetMachine(ctx, &machinev1alpha1.GetMachineRequest{Id: idOf("web.e2")})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetMachine().GetState()).To(Equal(machinev1alpha1.MachineState_MACHINE_STATE_PAUSED))
		Eventually(explainedOnly).Should(Succeed())

		By("losing its received state, before central's commit")
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), got)).To(Succeed())
			c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionMigrationTargetReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonExecutionStateLost))
		}).Should(Succeed())
		Consistently(explainedOnly).WithTimeout(3 * time.Second).Should(Succeed())
		Expect(h.machineCount()).To(Equal(1), "a lost target is left for recovery, never deleted")
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_DeleteMachine_FullMethodName)).To(BeZero())
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName)).To(BeZero())
		Expect(h.calls.count(machinev1alpha1.MachineRuntime_Promote_FullMethodName)).To(BeZero())
	})

	// The terminated-recovery spec §1: a machine whose VM died is reported to
	// central once it stayed TERMINATED longer than the grace period, while
	// it should run and is not known to have migrated away.
	const terminatedGrace = 3 * time.Second
	withGrace := func(o *computelet.Options) { o.TerminatedGrace = terminatedGrace }
	recoveryRequested := func(g Gomega) *metav1.Condition {
		inst := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		return meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
	}
	notRequested := func(g Gomega) { g.Expect(recoveryRequested(g)).To(BeNil()) }
	updatePowers := func(h *fakeHost) func() int {
		return func() int { return h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName) }
	}
	runningWithGrace := func(mutate ...func(*fakeHost)) *fakeHost {
		h := newFakeHost(mutate...)
		h.start(withGrace)
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		return h
	}

	It("asks central to recover an instance whose machine stays TERMINATED past the grace, and never powers it on", func() {
		h := runningWithGrace()
		// The grace runs from the computelet's first observation of the
		// machine TERMINATED, which cannot come before this. Its report of
		// the state may become visible later (an apiserver write that
		// stalls), so "not before the grace ends" is anchored here, never at
		// the state's visibility.
		terminatedAt := time.Now()
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateTerminated))
		}).Should(Succeed())
		powers := updatePowers(h)()
		if wait := time.Until(terminatedAt.Add(terminatedGrace / 2)); wait > 0 {
			Consistently(notRequested).WithTimeout(wait).Should(Succeed(), "not before the grace period ends")
		}

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonTerminated))
			g.Expect(c.ObservedGeneration).To(Equal(inst.Generation), "current for the instance")
			// The request's time is the computelet's, at second precision.
			g.Expect(c.LastTransitionTime.Time).NotTo(BeTemporally("<", terminatedAt.Add(terminatedGrace).Truncate(time.Second)),
				"not before the grace period ends")
		}).WithTimeout(2 * terminatedGrace).Should(Succeed())
		Consistently(updatePowers(h)).WithTimeout(2*time.Second).Should(Equal(powers), "a TERMINATED machine is never powered on")
		Consistently(func(g Gomega) {
			g.Expect(recoveryRequested(g).Reason).To(Equal(runtimev1alpha1.ReasonTerminated))
		}).WithTimeout(2*time.Second).Should(Succeed(), "the computelet's own status writes leave the request alone")
	})

	It("does not report a machine that leaves TERMINATED within the grace", func() {
		h := runningWithGrace()
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		time.Sleep(terminatedGrace / 3)
		Expect(h.machines.SetTerminated(idOf("web.e2"), false)).To(BeTrue())
		Consistently(notRequested).WithTimeout(2 * terminatedGrace).Should(Succeed())
	})

	It("does not report a powered-off machine that terminates", func() {
		h := runningWithGrace()
		setPower("web.e2", runtimev1alpha1.PowerOff)
		expectState("web.e2", runtimev1alpha1.InstanceStateStopped)
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		Consistently(notRequested).WithTimeout(2 * terminatedGrace).Should(Succeed())
	})

	// A live migration that nobody can speak for has failed: the Machine starts anew once
	// its backends took the source's epoch back. No answer would ever end the wait.
	It("asks for the recovery of a source that ended while its guest was sent, and says that nobody knows where that is", func() {
		h := runningWithGrace(hooked(fake.MigrationNeverFinishes))
		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationRunning)
		terminatedAt := time.Now()
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		if wait := time.Until(terminatedAt.Add(terminatedGrace / 2)); wait > 0 {
			Consistently(notRequested).WithTimeout(wait).Should(Succeed(), "an answer may still come")
		}
		Eventually(func(g Gomega) {
			c := recoveryRequested(g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonTerminated))
			g.Expect(c.Message).To(ContainSubstring("nobody can say whether its guest left"))
		}).WithTimeout(2 * terminatedGrace).Should(Succeed())
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationRunning)
	})

	It("does not report a source that migrated away", func() {
		h := runningWithGrace()
		sendTo("fake://target")
		expectMigration("web.e2", "fake://target", runtimev1alpha1.InstanceMigrationSucceeded)
		withdraw()
		Expect(h.machines.SetTerminated(idOf("web.e2"), true)).To(BeTrue())
		Consistently(notRequested).WithTimeout(2 * terminatedGrace).Should(Succeed())
	})

	// The terminated-recovery spec §3: a host that cannot fit a machine
	// answers CreateMachine INSUFFICIENT_CAPACITY; the computelet gives the copy
	// back to its host scheduler, having released everything it acquired.
	noRoom := eristatus.InsufficientCapacity("the scratch filesystem is full")
	finalizers := func(g Gomega) (inst, na, va []string) {
		i := &runtimev1alpha1.MachineInstance{}
		g.Expect(pool.Get(ctx, key("web.e2"), i)).To(Succeed())
		n := &runtimev1alpha1.NetworkAttachment{}
		g.Expect(pool.Get(ctx, key("web.e2.eth0"), n)).To(Succeed())
		v := &runtimev1alpha1.VolumeAttachment{}
		g.Expect(pool.Get(ctx, key("web.e2.root"), v)).To(Succeed())
		return i.Finalizers, n.Finalizers, v.Finalizers
	}

	It("rejects a machine its host cannot fit: reports NoFit, releases what it acquired and keeps the copy", func() {
		h := newFakeHost()
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, noRoom)
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)

		expectReason("web.e2", runtimev1alpha1.ReasonNoFit)
		Eventually(func(g Gomega) {
			inst, na, va := finalizers(g)
			g.Expect(inst).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet), "the host scheduler waits for it to go")
			g.Expect(na).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
			g.Expect(va).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).Should(Succeed())
		Expect(h.calls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName)).To(BeNumerically(">=", 1), "the attached interface is detached")
		Expect(h.machineCount()).To(BeZero())
		creates := h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)
		Consistently(func(g Gomega) {
			g.Expect(h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName)).To(Equal(creates))
			g.Expect(h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName)).To(Equal(1))
			c := ready(g, "web.e2")
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoFit))
			g.Expect(c.Message).To(ContainSubstring(h.name))
		}).WithTimeout(3*time.Second).Should(Succeed(), "a rejected copy acquires nothing again")
	})

	It("reports a running machine its host answers INSUFFICIENT_CAPACITY for in place, and keeps it", func() {
		// The host gives this answer on the next repeat of CreateMachine,
		// which needs a full pass over the disks.
		h := newFakeHost()
		h.start(func(o *computelet.Options) { o.RestageInterval = time.Second })
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, noRoom)
		expectReason("web.e2", runtimev1alpha1.ReasonInsufficientCapacity)
		Consistently(func(g Gomega) {
			inst, na, va := finalizers(g)
			g.Expect(inst).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			g.Expect(na).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
			g.Expect(va).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).WithTimeout(2 * time.Second).Should(Succeed())
		Expect(h.machineCount()).To(Equal(1), "a machine the host has is never released for want of room")

		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, nil)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
	})

	It("keeps a rejected copy released when its spec changes before its host scheduler takes the binding back", func() {
		h := newFakeHost()
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, noRoom)
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectReason("web.e2", runtimev1alpha1.ReasonNoFit)
		Eventually(func(g Gomega) {
			inst, _, _ := finalizers(g)
			g.Expect(inst).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).Should(Succeed())
		attaches := h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName)

		By("a power toggle bumping the copy's generation, and the host room again")
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, nil)
		setPower("web.e2", runtimev1alpha1.PowerOff)
		Consistently(func(g Gomega) {
			inst, na, _ := finalizers(g)
			g.Expect(inst).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
			g.Expect(na).NotTo(ContainElement(runtimev1alpha1.FinalizerComputelet))
			g.Expect(h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName)).To(Equal(attaches),
				"the host tombstoned the copy's ids: nothing is acquired there again")
			g.Expect(h.machineCount()).To(BeZero())
		}).WithTimeout(4 * time.Second).Should(Succeed())
	})

	// The network-provider spec §3: once the machine is created, each grant
	// copy shows where its interface was plumbed, which the network provider commits.
	It("reports each interface's binding on its grant copy once the machine is created", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		create := h.calls.last(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName).(*machinev1alpha1.CreateMachineRequest)
		id := create.GetSpec().GetInterfaces()[0].GetAttachmentId()
		Expect(id).NotTo(BeEmpty())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).To(Equal(&runtimev1alpha1.NetworkBinding{Data: h.network.Binding(id), Epoch: 2}))
			g.Expect(na.ManagedFields).To(ContainElement(SatisfyAll(
				HaveField("Manager", computelet.FieldManager),
				HaveField("Subresource", "status"),
			)), "the binding is the computelet's")
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady), "the cell agent's status stays")
		}).Should(Succeed())
	})

	It("reports no binding for a machine its host cannot create", func() {
		h := newFakeHost()
		h.calls.failWith(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName, noRoom)
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectReason("web.e2", runtimev1alpha1.ReasonNoFit)
		Consistently(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).To(BeNil(), "a host that rejected the machine is never where its interface is committed")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// The review's I1: a binding is part of an attachment; a host that
	// answers another one than was written at the epoch is never trusted to
	// overwrite it, and the Machine moves on to a new epoch.
	It("asks for the recovery of an instance whose host answers another binding than the one at the epoch, and keeps the binding", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)

		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil())
		}).Should(Succeed())
		By("a binding the host wrote at the epoch before it came back answering another")
		earlier := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).WithStatus(runtimeac.NetworkAttachmentStatus().
			WithBinding(runtimeac.NetworkBinding().WithData([]byte("vtep-before")...).WithEpoch(2)))
		Expect(pool.Status().Apply(ctx, earlier, client.FieldOwner(computelet.FieldManager), client.ForceOwnership)).To(Succeed())

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonBindingChanged))
			g.Expect(c.Message).To(SatisfyAll(ContainSubstring("eth0"), Not(ContainSubstring("vtep-before")), Not(ContainSubstring(h.network.Node))))
			g.Expect(c.ObservedGeneration).To(Equal(inst.Generation))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding.Data).To(Equal([]byte("vtep-before")), "the binding committed at the backend is never overwritten")
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// A binding is compared, never interpreted: the fake's is no text, and
	// the passes that repeat Attach find it equal.
	It("asks for no recovery while its host answers the same binding again and again", func() {
		h := newFakeHost()
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil())
		}).Should(Succeed())
		bound := na.Status.Binding.DeepCopy()

		attaches := h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName)
		for _, power := range []runtimev1alpha1.Power{runtimev1alpha1.PowerOff, runtimev1alpha1.PowerOn} {
			setPower("web.e2", power)
			Eventually(func() int { return h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName) }).Should(BeNumerically(">", attaches))
			attaches = h.calls.count(networkpluginv1alpha1.NetworkPlugin_Attach_FullMethodName)
		}
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web.e2"), inst)).To(Succeed())
		Expect(meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionRecoveryRequested)).To(BeNil())
		Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
		Expect(na.Status.Binding).To(Equal(bound))
	})

	It("runs an instance whose provider answers no mac, no mtu and no binding, bound at its epoch with none", func() {
		h := newFakeHost(func(h *fakeHost) { h.network.Bare = true })
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectState("web.e2", runtimev1alpha1.InstanceStateRunning)
		create := h.calls.last(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName).(*machinev1alpha1.CreateMachineRequest)
		iface := create.GetSpec().GetInterfaces()[0]
		Expect(iface.GetAttachmentId()).NotTo(BeEmpty())
		Expect(iface.GetMac()).To(BeEmpty())
		Expect(iface.GetMtu()).To(BeZero())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).NotTo(BeNil())
			g.Expect(na.Status.Binding.Epoch).To(Equal(int64(2)))
			g.Expect(na.Status.Binding.Data).To(BeEmpty())
		}).Should(Succeed())
	})

	It("refuses an oversized binding: the instance is Invalid, no machine is created and no binding written", func() {
		h := newFakeHost(func(h *fakeHost) { h.network.Node = strings.Repeat("n", runtimev1alpha1.MaxNetworkBindingSize) })
		h.start()
		newGrants(newInstance("web", h.name), fakes.VolumeContext)
		expectReason("web.e2", runtimev1alpha1.ReasonInvalid)
		Consistently(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e2.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Binding).To(BeNil())
			g.Expect(h.machineCount()).To(BeZero())
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	// A measurement, not a check. ECTOBASE_CELL_MEASURE=1 runs it;
	// ECTOBASE_CELL_MEASURE_FOR says how long the machines run, and
	// ECTOBASE_CELL_MEASURE_AGED how many passes, 10 s apart, they ran before that.
	It("measures what its journal keeps of machines that run and that nobody changes", func() {
		if os.Getenv("ECTOBASE_CELL_MEASURE") == "" {
			Skip("set ECTOBASE_CELL_MEASURE=1 to measure")
		}
		const vms = 4
		runs, aged := time.Minute, 0
		var err error
		if v := os.Getenv("ECTOBASE_CELL_MEASURE_FOR"); v != "" {
			runs, err = time.ParseDuration(v)
			Expect(err).NotTo(HaveOccurred())
		}
		if v := os.Getenv("ECTOBASE_CELL_MEASURE_AGED"); v != "" {
			aged, err = strconv.Atoi(v)
			Expect(err).NotTo(HaveOccurred())
		}
		say := func(format string, args ...any) { _, _ = fmt.Fprintf(GinkgoWriter, "MEASURED "+format+"\n", args...) }

		h, dir := newFakeHost(), GinkgoT().TempDir()
		_, err = computelet.InitJournal(dir, "", "installer", "boot")
		Expect(err).NotTo(HaveOccurred())
		options := func(o *computelet.Options) {
			o.JournalDir, o.ResyncInterval, o.LeaseDuration = dir, 200*time.Millisecond, computelet.DefaultLeaseDuration
		}
		stop := h.start(options)
		for i := range vms {
			newGrants(newInstance(fmt.Sprintf("web-%d", i), h.name), fakes.VolumeContext)
		}
		for i := range vms {
			expectState(fmt.Sprintf("web-%d", i), runtimev1alpha1.InstanceStateRunning)
		}
		if aged > 0 {
			stop()
			entries, err := computelet.AgeJournal(dir, aged, computelet.DefaultResyncInterval)
			Expect(err).NotTo(HaveOccurred())
			say("aged by %d passes of each machine: %d entries", aged, entries)
			h.start(options)
		}

		// The longest time between two renewals of the host's Lease.
		renewed, watched, over := time.Duration(0), make(chan struct{}), make(chan struct{})
		go func() {
			defer close(watched)
			var last time.Time
			for {
				select {
				case <-over:
					return
				case <-time.After(100 * time.Millisecond):
				}
				l := &coordinationv1.Lease{}
				if pool.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, l) != nil || l.Spec.RenewTime == nil {
					continue
				}
				if !last.IsZero() {
					renewed = max(renewed, l.Spec.RenewTime.Sub(last), time.Since(l.Spec.RenewTime.Time))
				}
				last = l.Spec.RenewTime.Time
			}
		}()
		report := func(at string) {
			entries, kinds := computelet.OpenJournal(dir).Entries(), map[string]int{}
			for _, e := range entries {
				kind := string(e.Op)
				if e.Open {
					kind += " (open)"
				}
				kinds[kind]++
			}
			st, err := os.Stat(filepath.Join(dir, "journal"))
			Expect(err).NotTo(HaveOccurred())
			say("%s: %d entries, file %d bytes, %v", at, len(entries), st.Size(), kinds)
		}
		made := func() int { return h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName) }
		report("at the start")
		before, start := made(), time.Now()
		for range 4 {
			time.Sleep(runs / 4)
			say("after %v: %d CreateMachine calls for %d machines", time.Since(start).Round(time.Second), made()-before, vms)
		}
		report("at the end")

		start = time.Now()
		Expect(pool.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web-0.e2"}})).To(Succeed())
		Eventually(func(g Gomega) {
			err := pool.Get(ctx, key("web-0.e2"), &runtimev1alpha1.MachineInstance{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}).WithTimeout(8 * time.Minute).WithPolling(20 * time.Millisecond).Should(Succeed())
		say("deleting one machine, until its copy is gone: %v", time.Since(start).Round(time.Millisecond))
		report("after that")
		close(over)
		<-watched
		say("the longest time between two renewals of the Lease: %v (one is due every %v)", renewed.Round(100*time.Millisecond), computelet.DefaultLeaseDuration/4)
	})
})

// handedOverNow is a grant copy's Ready once its provider took it as an
// active holder's (computelet's handoffPending), as an apiserver takes it.
func handedOverNow() []metav1.Condition {
	return []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
		LastTransitionTime: metav1.Now()}}
}

// asTarget makes an instance the target of a live migration from another cell.
func asTarget(i *runtimev1alpha1.MachineInstance) { i.Spec.Role = runtimev1alpha1.RoleMigrationTarget }

// changeStatus reads obj and writes its status with change, which changes obj, again if
// another wrote it meanwhile.
func changeStatus(ctx context.Context, obj client.Object, change func()) {
	GinkgoHelper()
	Expect(retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		if err := pool.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return err
		}
		change()
		return pool.Status().Update(ctx, obj)
	})).To(Succeed())
}
