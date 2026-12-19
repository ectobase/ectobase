// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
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

	// poolName scopes cluster-scoped pools to this spec's namespace.
	poolName := func(name string) string { return ns.Name + "-" + name }

	// report sets the pool's capacity for class "small", as the pool would.
	report := func(name string, allocatable, allocated int64) {
		status := computeac.MachinePool(poolName(name)).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(allocatable).WithAllocated(allocated)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
	}

	// newPool creates a pool labeled for this spec (plus extra labels) and reports its capacity.
	newPool := func(name string, extra map[string]string, allocatable, allocated int64) {
		lbls := map[string]string{"test": ns.Name}
		for k, v := range extra {
			lbls[k] = v
		}
		p := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{Name: poolName(name), Labels: lbls}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(testenv.DeletePool, ctx, k8sClient, p)
		report(name, allocatable, allocated)
	}

	// newMachine creates a Machine of class "small", restricted to this spec's pools,
	// with a root volume and the given interfaces.
	newMachine := func(name string, interfaces ...string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name + "-root"}},
				},
			},
		}
		for _, i := range interfaces {
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: i, Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
		}
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name + "-root"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}

	instancePool := func(instance string) string {
		inst := &runtimev1alpha1.MachineInstance{}
		if err := k8sClient.Get(ctx, key(instance), inst); err != nil || inst.Spec.PoolRef == nil {
			return ""
		}
		return inst.Spec.PoolRef.Name
	}

	networkPool := func(grant string) string {
		na := &runtimev1alpha1.NetworkAttachment{}
		if err := k8sClient.Get(ctx, key(grant), na); err != nil || na.Spec.PoolRef == nil {
			return ""
		}
		return na.Spec.PoolRef.Name
	}

	volumePool := func(grant string) string {
		va := &runtimev1alpha1.VolumeAttachment{}
		if err := k8sClient.Get(ctx, key(grant), va); err != nil || va.Spec.PoolRef == nil {
			return ""
		}
		return va.Spec.PoolRef.Name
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

	It("places an instance and all its grants on a pool", func() {
		newPool("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("a")))
		Eventually(networkPool).WithArguments("web.e1.eth0").Should(Equal(poolName("a")))
		Eventually(volumePool).WithArguments("web.e1.root").Should(Equal(poolName("a")))
		Eventually(scheduledReason).WithArguments("web.e1").Should(Equal(runtimev1alpha1.ReasonScheduled))
		Eventually(scheduledObservedCurrent).WithArguments("web.e1").Should(BeTrue(),
			"the Scheduled condition's ObservedGeneration should catch up to the generation the poolRef apply bumped")
	})

	It("respects the topology a provider allows for a grant", func() {
		newPool("roomy", map[string]string{"zone": "1"}, 10, 0)
		newPool("tight", map[string]string{"zone": "2"}, 1, 0)
		provider.SetTopology(key("web.e1.eth0"), metav1.LabelSelector{MatchLabels: map[string]string{"zone": "2"}})
		newMachine("web", "eth0")

		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("tight")))
	})

	It("places an instance only on a pool one of whose network profiles realizes its interfaces", func() {
		newPool("routed", nil, 10, 0)
		routed := computeac.MachinePool(poolName("routed")).WithStatus(computeac.MachinePoolStatus().
			WithClasses(computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(10).WithAllocated(0)).
			WithNetworkProfiles(computeac.MachinePoolNetworkProfile().WithPlugins(
				computeac.MachinePoolNetworkPlugin().WithName("routed.test").WithDeviceKinds("TAP"))))
		Expect(k8sClient.Status().Apply(ctx, routed, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
		newMachine("web", "eth0")

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonUnschedulable))
			g.Expect(c.Message).To(ContainSubstring("1 without a network profile that realizes every interface"))
			g.Expect(c.Message).To(ContainSubstring("; pool " + poolName("routed") + ": interface eth0: plugin evpn is not offered"))
		}).Should(Succeed())

		By("a pool with less room whose profile has the class's plugin")
		newPool("evpn", nil, 1, 0)
		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("evpn")))
	})

	It("does not overbook a pool and places once the pool reports room", func() {
		newPool("a", nil, 1, 0)
		newMachine("one", "eth0")
		Eventually(instancePool).WithArguments("one.e1").Should(Equal(poolName("a")))

		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))
		Consistently(instancePool).WithArguments("two.e1").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("the pool accounting for the first instance and reporting room for one more")
		report("a", 1, 1)
		Eventually(instancePool).WithArguments("two.e1").Should(Equal(poolName("a")))
	})

	It("places a waiting instance once a placed instance is deleted before its pool accounted for it", func() {
		newPool("a", nil, 1, 0)
		one := newMachine("one", "eth0")
		Eventually(instancePool).WithArguments("one.e1").Should(Equal(poolName("a")))

		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))

		By("deleting the first Machine and, as envtest runs no garbage collector, its instance")
		Expect(k8sClient.Delete(ctx, one)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(one), &computev1alpha1.Machine{}))
		}).Should(BeTrue())
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("one.e1"), inst)).To(Succeed())
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())

		By("the waiting instance being placed without any pool change")
		Eventually(instancePool).WithArguments("two.e1").Should(Equal(poolName("a")))
	})

	It("waits until every grant is constrained", func() {
		provider.Hold(key("web.e1.eth0"))
		newPool("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Consistently(instancePool).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeEmpty())

		By("the provider constraining the held grant")
		constrained := runtimeac.NetworkAttachment("web.e1.eth0", ns.Name).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseConstrained))
		Expect(k8sClient.Status().Apply(ctx, constrained, client.FieldOwner(fakes.ProviderFieldManager), client.ForceOwnership)).To(Succeed())
		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("a")))
	})

	It("keeps a placement sticky and places later interfaces on the same pool", func() {
		newPool("a", nil, 5, 0)
		m := newMachine("web", "eth0")
		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("a")))

		By("adding a roomier pool and an interface")
		newPool("b", nil, 50, 0)
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Interfaces = append(m.Spec.Interfaces, computev1alpha1.MachineInterface{
				Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"},
			})
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())

		Eventually(networkPool).WithArguments("web.e1.eth1").Should(Equal(poolName("a")))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Interfaces).To(HaveLen(2), "the instance controller re-applied the spec")
		}).Should(Succeed())
		Consistently(instancePool).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(Equal(poolName("a")))
		Eventually(scheduledObservedCurrent).WithArguments("web.e1").Should(BeTrue(),
			"the Scheduled condition should be re-stamped after the instance controller's later spec change bumped the generation again")
	})

	It("restores lost pool labels on a placed instance and its grants without churning it", func() {
		newPool("a", nil, 5, 0)
		newMachine("web", "eth0")

		inst := &runtimev1alpha1.MachineInstance{}
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
			g.Expect(scheduledObservedCurrent("web.e1")).To(BeTrue())
		}).Should(Succeed())

		By("removing the pool label from the placed instance and its grant")
		unlabeledGrant := na.DeepCopy()
		delete(unlabeledGrant.Labels, runtimev1alpha1.LabelPool)
		Expect(k8sClient.Patch(ctx, unlabeledGrant, client.MergeFrom(na))).To(Succeed())
		unlabeledInst := inst.DeepCopy()
		delete(unlabeledInst.Labels, runtimev1alpha1.LabelPool)
		Expect(k8sClient.Patch(ctx, unlabeledInst, client.MergeFrom(inst))).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
			g.Expect(inst.Spec.PoolRef).NotTo(BeNil())
			g.Expect(inst.Spec.PoolRef.Name).To(Equal(poolName("a")))
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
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

	It("labels the placement with its pool and lets providers make placed grants Ready", func() {
		newPool("a", nil, 5, 0)
		newMachine("web", "eth0")

		Eventually(instancePool).WithArguments("web.e1").Should(Equal(poolName("a")))
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))

			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(string(na.Status.Context)).To(Equal("fake-context:" + poolName("a")))

			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			g.Expect(va.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelPool, poolName("a")))
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
	})

	// newRecovered creates, as the instance controller expands a Machine's
	// next epoch, an instance of class "small" restricted to this spec's
	// pools, with no grants, whose previous epoch ran on the pool previous.
	newRecovered := func(name, previous string) {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:      runtimev1alpha1.MachineReference{Name: name, UID: "m-" + types.UID(name)},
				Epoch:           2,
				Role:            runtimev1alpha1.RoleActive,
				Power:           runtimev1alpha1.PowerOn,
				Class:           runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				PoolSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				PreviousPoolRef: &runtimev1alpha1.LocalObjectReference{Name: poolName(previous)},
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
	}

	It("places a recovered instance back on its previous pool when it fits there, over a roomier one", func() {
		newPool("roomy", nil, 10, 0)
		newPool("previous", nil, 2, 0)
		newRecovered("web.e2", "previous")
		Eventually(instancePool).WithArguments("web.e2").Should(Equal(poolName("previous")))

		By("placing it elsewhere when its previous pool is full")
		newPool("full", nil, 0, 0)
		newRecovered("db.e2", "full")
		Eventually(instancePool).WithArguments("db.e2").Should(Equal(poolName("roomy")))
	})

	It("does not count a terminating instance against its pool, and places a waiting one once it starts terminating", func() {
		newPool("a", nil, 1, 0)
		one := newMachine("one", "eth0")
		Eventually(instancePool).WithArguments("one.e1").Should(Equal(poolName("a")))
		newMachine("two", "eth0")
		Eventually(scheduledReason).WithArguments("two.e1").Should(Equal(runtimev1alpha1.ReasonUnschedulable))

		By("deleting the first instance, held by a finalizer, before its pool accounted for it")
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("one.e1"), inst)).To(Succeed())
		hold := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithFinalizers("test.ectobase.dev/hold")
		Expect(k8sClient.Apply(ctx, hold, client.FieldOwner("test-holder"), client.ForceOwnership)).To(Succeed())
		DeferCleanup(func() {
			release := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID)
			Expect(client.IgnoreNotFound(k8sClient.Apply(ctx, release, client.FieldOwner("test-holder"), client.ForceOwnership))).To(Succeed())
		})
		// The instance controller would re-create it once it is gone.
		Expect(k8sClient.Delete(ctx, one)).To(Succeed())
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())

		By("placing the waiting instance on the room the terminating one no longer takes, without any pool change")
		Eventually(instancePool).WithArguments("two.e1").Should(Equal(poolName("a")))
	})

	It("marks a Pending grant whose plugin no networkprovider serves NoProvider, on the grant and on the Machine, and clears it once one does", func() {
		testenv.CreateNetworkClass(ctx, k8sClient, "ghost-"+ns.Name, "ghost.test")
		provider.Hold(key("ghosted.e1.eth0"))
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "ghosted"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "ghost-" + ns.Name}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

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
			g.Expect(nr.Message).To(ContainSubstring(`plugin "ghost.test"`))
		}).Should(Succeed())

		By("a networkprovider of the plugin renewing its Lease")
		lease := coordinationv1ac.Lease(runtimev1alpha1.ProviderLeaseName("ghost.test"), runtimev1alpha1.DefaultProviderLeaseNamespace).
			WithSpec(coordinationv1ac.LeaseSpec().WithHolderIdentity("ghost.test").WithLeaseDurationSeconds(40).WithRenewTime(metav1.NewMicroTime(time.Now())))
		Expect(k8sClient.Apply(ctx, lease, client.FieldOwner("test-networkprovider"), client.ForceOwnership)).To(Succeed())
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
