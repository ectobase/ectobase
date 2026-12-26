// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("scheduler", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey {
		return client.ObjectKey{Namespace: ns.Name, Name: name}
	}

	// cellName scopes cluster-scoped cells to this spec's namespace.
	cellName := func(name string) string { return ns.Name + "-" + name }

	// serving are the providers that serve every cell here.
	serving := func() []*computeac.CellServingProviderApplyConfiguration {
		return []*computeac.CellServingProviderApplyConfiguration{
			computeac.CellServingProvider().WithKind(string(runtimev1alpha1.ProviderNetworkPlugin)).WithName("evpn"),
			computeac.CellServingProvider().WithKind(string(runtimev1alpha1.ProviderVolumePool)).WithName(volumePool),
		}
	}

	// report sets the cell's capacity for class "small", as its broker would.
	report := func(name string, allocatable, allocated int64) {
		status := computeac.ComputeCell(cellName(name)).WithStatus(computeac.ComputeCellStatus().WithClasses(
			computeac.CellClassStatus().WithName("small").WithAllocatable(allocatable).WithAllocated(allocated)).WithNetworkProfiles(testenv.EvpnProfile()).
			WithServingProviders(serving()...))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-cell"), client.ForceOwnership)).To(Succeed())
	}

	// cellUIDs are the UIDs of this spec's cells, by short name.
	cellUIDs := map[string]types.UID{}

	// newCell creates a cell labeled for this spec (plus extra labels) and reports its capacity.
	newCell := func(name string, extra map[string]string, allocatable, allocated int64) {
		lbls := map[string]string{"test": ns.Name}
		for k, v := range extra {
			lbls[k] = v
		}
		cellUIDs[name] = testenv.CreatePlaceableCell(ctx, k8sClient, cellName(name), lbls).UID
		report(name, allocatable, allocated)
	}

	// newMachine creates a Machine of class "small", restricted to this spec's cells,
	// with a root volume and the given interfaces, of the network class network.
	newMachineOn := func(name, network string, interfaces ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name + "-root"}},
				},
			},
		}
		for _, i := range interfaces {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: i, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: network},
			})
		}
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name + "-root"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name+"-root", ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(volumePool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}
	newMachine := func(name string, interfaces ...string) *computev1alpha1.Machine {
		return newMachineOn(name, "evpn", interfaces...)
	}

	instanceCell := func(instance string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := k8sClient.Get(ctx, key(instance), inst); err != nil || inst.Spec.CellRef == nil {
			return ""
		}
		return inst.Spec.CellRef.Name
	}

	networkCell := func(grant string) string {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := k8sClient.Get(ctx, key(grant), na); err != nil || na.Spec.CellRef == nil {
			return ""
		}
		return na.Spec.CellRef.Name
	}

	volumeCell := func(grant string) string {
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := k8sClient.Get(ctx, key(grant), va); err != nil || va.Spec.CellRef == nil {
			return ""
		}
		return va.Spec.CellRef.Name
	}

	scheduledReason := func(instance string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := k8sClient.Get(ctx, key(instance), inst); err != nil {
			return ""
		}
		if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled); c != nil {
			return c.Reason
		}
		return ""
	}

	// scheduledObservedCurrent reports whether the Scheduled condition's
	// ObservedGeneration matches the instance's current Generation.
	scheduledObservedCurrent := func(instance string) bool {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := k8sClient.Get(ctx, key(instance), inst); err != nil {
			return false
		}
		c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
		return c != nil && c.ObservedGeneration == inst.Generation
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "scheduler-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)

		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})

	It("places an instance and all its grants on a cell", func() {
		newCell("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("a")))
		Eventually(networkCell).WithArguments("web.e1.eth0").Should(Equal(cellName("a")))
		Eventually(volumeCell).WithArguments("web.e1.root").Should(Equal(cellName("a")))
		Eventually(scheduledReason).WithArguments("web.e1").Should(Equal(runtimev1alpha1.ReasonScheduled))
		Eventually(scheduledObservedCurrent).WithArguments("web.e1").Should(BeTrue(),
			"the Scheduled condition's ObservedGeneration should catch up to the generation the cellRef apply bumped")
	})

	It("respects the topology a provider allows for a grant", func() {
		newCell("roomy", map[string]string{"zone": "1"}, 10, 0)
		newCell("tight", map[string]string{"zone": "2"}, 1, 0)
		provider.SetTopology(key("web.e1.eth0"), metav1.LabelSelector{MatchLabels: map[string]string{"zone": "2"}})
		newMachine("web", "eth0")

		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("tight")))
	})

	It("places an instance only on a cell one of whose network profiles realizes its interfaces", func() {
		newCell("routed", nil, 10, 0)
		routed := computeac.ComputeCell(cellName("routed")).WithStatus(computeac.ComputeCellStatus().
			WithClasses(computeac.CellClassStatus().WithName("small").WithAllocatable(10).WithAllocated(0)).
			WithNetworkProfiles(computeac.CellNetworkProfile().WithPlugins(
				computeac.CellNetworkPlugin().WithName("routed.test").WithDeviceKinds("TAP"))).
			WithServingProviders(serving()...))
		Expect(k8sClient.Status().Apply(ctx, routed, client.FieldOwner("test-cell"), client.ForceOwnership)).To(Succeed())
		newMachine("web", "eth0")

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("1 without a network profile that realizes every interface"))
			g.Expect(c.Message).To(ContainSubstring("; cell " + cellName("routed") + ": interface eth0: plugin evpn is not offered"))
		}).Should(Succeed())

		By("a cell with less room whose profile has the class's plugin")
		newCell("evpn", nil, 1, 0)
		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("evpn")))
	})

	It("does not overbook a cell and places once the cell reports room", func() {
		newCell("a", nil, 1, 0)
		newMachine("one", "eth0")
		Eventually(instanceCell).WithArguments("one.e1").Should(Equal(cellName("a")))

		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))
		Consistently(instanceCell).WithArguments("two.e1").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("the cell accounting for the first instance and reporting room for one more")
		report("a", 1, 1)
		Eventually(instanceCell).WithArguments("two.e1").Should(Equal(cellName("a")))
	})

	It("places a waiting instance once a placed instance is deleted before its cell accounted for it", func() {
		newCell("a", nil, 1, 0)
		one := newMachine("one", "eth0")
		Eventually(instanceCell).WithArguments("one.e1").Should(Equal(cellName("a")))

		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))

		By("deleting the first Machine and, as the suite runs no lifecycle controller, ending its delegation as that does")
		Expect(k8sClient.Delete(ctx, one)).To(Succeed())
		inst := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "one.e1"}}
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		for _, phase := range []runtimev1alpha1.DelegationPhase{runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.DelegationPhaseRevoked} {
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("one.e1"), inst)).To(Succeed())
				if inst.Status.Delegation == nil {
					inst.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{}
				}
				inst.Status.Delegation.Phase = phase
				if phase == runtimev1alpha1.DelegationPhaseRevoked {
					inst.Status.Delegation.Subjects = nil // each was released
				}
				g.Expect(k8sClient.Status().Update(ctx, inst)).To(Succeed())
			}).Should(Succeed())
		}
		Eventually(func(g Gomega) {
			err := k8sClient.Get(ctx, key("one.e1"), inst)
			if err == nil {
				inst.Finalizers = nil
				err = k8sClient.Update(ctx, inst)
			}
			g.Expect(err).To(Satisfy(apierrors.IsNotFound))
		}).Should(Succeed())

		By("the waiting instance being placed without any cell change")
		Eventually(instanceCell).WithArguments("two.e1").Should(Equal(cellName("a")))
	})

	It("waits until every grant is constrained", func() {
		provider.Hold(key("web.e1.eth0"))
		newCell("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Consistently(instanceCell).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("the provider constraining the held grant")
		constrained := runtimeac.NetworkAttachment("web.e1.eth0", ns.Name).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseConstrained))
		Expect(k8sClient.Status().Apply(ctx, constrained, client.FieldOwner(fakes.ProviderFieldManager), client.ForceOwnership)).To(Succeed())
		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("a")))
	})

	It("keeps a placement sticky and places later interfaces on the same cell", func() {
		newCell("a", nil, 5, 0)
		m := newMachine("web", "eth0")
		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("a")))

		By("adding a roomier cell and an interface")
		newCell("b", nil, 50, 0)
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())

		Eventually(networkCell).WithArguments("web.e1.eth1").Should(Equal(cellName("a")))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(2), "the instance controller re-applied the spec")
		}).Should(Succeed())
		Consistently(instanceCell).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(Equal(cellName("a")))
		Eventually(scheduledObservedCurrent).WithArguments("web.e1").Should(BeTrue(),
			"the Scheduled condition should be re-stamped after the instance controller's later spec change bumped the generation again")
	})

	It("restores lost cell labels on a placed instance and its grants without churning it", func() {
		newCell("a", nil, 5, 0)
		newMachine("web", "eth0")

		inst := &runtimev1alpha1.MachineInstance{}
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
			g.Expect(scheduledObservedCurrent("web.e1")).To(BeTrue())
			g.Expect(instance.DelegationPhaseOf(inst)).To(Equal(runtimev1alpha1.DelegationPhaseActive), "the instance controller has nothing to write any more")
		}).Should(Succeed())

		By("removing the cell label from the placed instance and its grant")
		unlabeledGrant := na.DeepCopy()
		delete(unlabeledGrant.Labels, runtimev1alpha1.LabelCell)
		Expect(k8sClient.Patch(ctx, unlabeledGrant, client.MergeFrom(na))).To(Succeed())
		unlabeledInst := inst.DeepCopy()
		delete(unlabeledInst.Labels, runtimev1alpha1.LabelCell)
		Expect(k8sClient.Patch(ctx, unlabeledInst, client.MergeFrom(inst))).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
			g.Expect(inst.Spec.CellRef).NotTo(BeNil())
			g.Expect(inst.Spec.CellRef.Name).To(Equal(cellName("a")))
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
		}).Should(Succeed())

		By("reconciling the placed instance again, through touches of its grant")
		Eventually(scheduledObservedCurrent).WithArguments("web.e1").Should(BeTrue())
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		settled := inst.ResourceVersion
		for _, v := range []string{"1", "2"} {
			Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			touched := na.DeepCopy()
			if touched.Annotations == nil {
				touched.Annotations = map[string]string{}
			}
			touched.Annotations["test/touch"] = v
			Expect(k8sClient.Patch(ctx, touched, client.MergeFrom(na))).To(Succeed())
		}
		Consistently(func() string {
			got := &runtimev1alpha1.MachineInstance{}
			if err := k8sClient.Get(ctx, key("web.e1"), got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2*time.Second).Should(Equal(settled), "re-applying an unchanged placement must not write")
	})

	It("labels the placement with its cell and lets providers make placed grants Ready", func() {
		newCell("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(instanceCell).WithArguments("web.e1").Should(Equal(cellName("a")))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))

			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(string(na.Status.Context)).To(Equal("fake-context:" + cellName("a")))

			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCell, cellName("a")))
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
	})

	// newRecovered creates, as the instance controller expands a Machine's
	// next epoch, an assignment of class "small" restricted to this spec's
	// cells, with no grants, whose previous epoch ran on the cell previous.
	newRecovered := func(name, previous string, avoid ...string) {
		machine := strings.TrimSuffix(name, ".e2")
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:      runtimev1alpha1.MachineReference{Name: machine, UID: "m-" + types.UID(machine)},
				Epoch:           2,
				Role:            runtimev1alpha1.RoleAssignment,
				Delegation:      &runtimev1alpha1.EpochDelegation{UpToEpoch: 2 + runtimev1alpha1.DelegatedEpochs},
				Power:           runtimev1alpha1.PowerOn,
				Class:           runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				PreviousCellRef: &runtimev1alpha1.CellObjectReference{Name: cellName(previous), UID: cellUIDs[previous]},
				AvoidCells:      avoid,
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
	}

	It("places a recovered instance back on its previous cell when it fits there, over a roomier one", func() {
		newCell("roomy", nil, 10, 0)
		newCell("previous", nil, 2, 0)
		newRecovered("web.e2", "previous")
		Eventually(instanceCell).WithArguments("web.e2").Should(Equal(cellName("previous")))

		By("placing it elsewhere when it is to avoid its previous cell")
		newRecovered("avoid.e2", "previous", cellName("previous"))
		Eventually(instanceCell).WithArguments("avoid.e2").Should(Equal(cellName("roomy")))

		By("placing it elsewhere when its previous cell is full")
		newCell("full", nil, 0, 0)
		newRecovered("db.e2", "full")
		Eventually(instanceCell).WithArguments("db.e2").Should(Equal(cellName("roomy")))
	})

	It("gives a place to an instance that only holds one, by what it says it will ask", func() {
		newCell("roomy", map[string]string{"zone": "1"}, 10, 0)
		newCell("tight", map[string]string{"zone": "2"}, 1, 0)
		evpn := &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "next.e2"},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:   runtimev1alpha1.MachineReference{Name: "next", UID: "m-next"},
				Epoch:        2,
				Role:         runtimev1alpha1.RoleReservation,
				Power:        runtimev1alpha1.PowerOn,
				Class:        runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Interfaces:   []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "next.e2.eth0"}},
				Volumes:      []runtimev1alpha1.InstanceVolume{{Name: "root", AttachmentName: "next.e2.root"}},
				Reservation: &runtimev1alpha1.InstanceReservation{
					Interfaces: []runtimev1alpha1.ReservedInterface{{Name: "eth0", PluginRef: evpn, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP}}},
					Volumes: []runtimev1alpha1.ReservedVolume{{Name: "root",
						AllowedTopology: []metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "2"}}}}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		Eventually(instanceCell).WithArguments("next.e2").Should(Equal(cellName("tight")), "the only one that its volume can go to")
		Eventually(scheduledReason).WithArguments("next.e2").Should(Equal(runtimev1alpha1.ReasonScheduled))

		By("the place being taken")
		newRecovered("late.e2", "tight")
		Eventually(instanceCell).WithArguments("late.e2").Should(Equal(cellName("roomy")), "though it would rather go to its previous cell")

		By("one whose interfaces no cell realizes")
		other := inst.DeepCopy()
		other.ObjectMeta = metav1.ObjectMeta{Namespace: ns.Name, Name: "other.e2"}
		other.Spec.MachineRef = runtimev1alpha1.MachineReference{Name: "other", UID: "m-other"}
		other.Spec.CellRef, other.Spec.Volumes, other.Spec.Reservation.Volumes = nil, nil, nil
		other.Spec.Interfaces[0].AttachmentName = "other.e2.eth0"
		other.Spec.Reservation.Interfaces[0].PluginRef = &runtimev1alpha1.NetworkPluginReference{Name: "routed.test", UID: "routed-uid"}
		Expect(k8sClient.Create(ctx, other)).To(Succeed())
		Eventually(scheduledReason).WithArguments("other.e2").Should(Equal(runtimev1alpha1.ReasonUnschedulable))
	})

	It("does not count a terminating instance against its cell, and places a waiting one once it starts terminating", func() {
		newCell("a", nil, 1, 0)
		one := newMachine("one", "eth0")
		Eventually(instanceCell).WithArguments("one.e1").Should(Equal(cellName("a")))
		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))

		By("deleting the first instance before its cell accounted for it: nobody here ends its delegation, so it stays")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("one.e1"), inst)).To(Succeed())
		// The instance controller would re-create it once it is gone.
		Expect(k8sClient.Delete(ctx, one)).To(Succeed())
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
		Expect(k8sClient.Get(ctx, key("one.e1"), inst)).To(Succeed())
		Expect(inst.DeletionTimestamp).NotTo(BeNil())

		By("placing the waiting instance on the room the terminating one no longer takes, without any cell change")
		Eventually(instanceCell).WithArguments("two.e1").Should(Equal(cellName("a")))
	})

	It("marks a Pending grant whose plugin no networkprovider serves NoProvider, on the grant and on the Machine, and clears it once one does", func() {
		ghost := "ghost-" + ns.Name
		servePlugin(ghost)
		provider.Hold(key("ghosted.e1.eth0"))
		m := newMachineOn("ghosted", ghost, "eth0")
		Eventually(k8sClient.Get).WithArguments(ctx, key("ghosted.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		By("its networkprovider gone before it saw the grant")
		Expect(k8sClient.Delete(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
			Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: runtimev1alpha1.ProviderLeaseName(ghost)}})).To(Succeed())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("ghosted.e1.eth0"), na)).To(Succeed())
			c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonNoProvider))
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			nr := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionNetworkReady)
			g.Expect(nr).NotTo(BeNil())
			g.Expect(nr.Reason).To(Equal(computev1alpha1.ReasonNoProvider))
			g.Expect(nr.Message).To(ContainSubstring(fmt.Sprintf("plugin %q", ghost)))
		}).Should(Succeed())

		By("a networkprovider of the plugin renewing its Lease")
		Expect(k8sClient.Apply(ctx, fakes.ProviderLease(ghost), client.FieldOwner("test-networkprovider"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("ghosted.e1.eth0"), na)).To(Succeed())
			g.Expect(meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionProviderAvailable)).To(BeNil())
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionNetworkReady)).To(BeNil())
		}).Should(Succeed())
	})
})
