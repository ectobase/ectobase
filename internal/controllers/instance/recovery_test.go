// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance_test

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("instance controller across epochs", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	ensureClass := func(name string, recovery *computev1alpha1.MachineClassRecovery) {
		class := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  recovery,
			},
		}
		if err := k8sClient.Create(ctx, class); err != nil && !apierrors.IsAlreadyExists(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	}

	// newMachine creates the Machine web of class, with interface eth0 and
	// the volume data naming the Volume data.
	newMachine := func(class string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
				Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "data"}}},
			},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}

	// advance moves m to epoch as the lifecycle controller does.
	advance := func(m *computev1alpha1.Machine, epoch int64) {
		obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}

	epochOf := func(g Gomega, m *computev1alpha1.Machine) int64 {
		got := &computev1alpha1.Machine{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		return got.Status.Epoch
	}

	BeforeEach(func() {
		ensureClass("small", nil)
		ensureClass("careful", &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyWait})
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "epochs-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "data"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
	})

	It("initialises the epoch to 1 under its own field manager, and leaves it alone afterwards", func() {
		m := newMachine("small")
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(1)))
			g.Expect(slices.ContainsFunc(got.ManagedFields, func(f metav1.ManagedFieldsEntry) bool {
				return f.Manager == instance.EpochFieldManager && f.Subresource == "status"
			})).To(BeTrue(), "the epoch is initialised under %s", instance.EpochFieldManager)
		}).Should(Succeed())

		advance(m, 2)
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2"), &runtimev1alpha1.MachineInstance{}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(epochOf(g, m)).To(Equal(int64(2)), "the instance controller's status applies leave the epoch to its owner")
		}).WithTimeout(3 * time.Second).Should(Succeed())
	})

	It("copies the class's recovery policy into the instance", func() {
		newMachine("careful")
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.Class.Recovery).NotTo(BeNil())
			g.Expect(inst.Spec.Class.Recovery.Policy).To(Equal(runtimev1alpha1.RecoveryPolicyWait))
		}).Should(Succeed())
	})

	It("expands the next epoch with the previous pool, then prunes the earlier epoch whole", func() {
		m := newMachine("small")
		e1 := &runtimev1alpha1.MachineInstance{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), e1).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		e1Grant := &runtimev1alpha1.VolumeAttachment{}
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1.data"), e1Grant).Should(Succeed())
		Expect(e1Grant.Spec.Epoch).To(Equal(int64(1)))

		By("placing epoch 1 on pool-a, as the scheduler does")
		place := runtimeac.MachineInstance(e1.Name, ns.Name).WithUID(e1.UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithPoolRef(runtimeac.LocalObjectReference().WithName("pool-a")))
		Expect(k8sClient.Apply(ctx, place, client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) { g.Expect(epochOf(g, m)).To(Equal(int64(1))) }).Should(Succeed())

		advance(m, 2)

		Eventually(func(g Gomega) {
			e2 := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e2"), e2)).To(Succeed())
			g.Expect(e2.Spec.Epoch).To(Equal(int64(2)))
			g.Expect(e2.Spec.PreviousPoolRef).NotTo(BeNil())
			g.Expect(e2.Spec.PreviousPoolRef.Name).To(Equal("pool-a"))
			g.Expect(e2.Spec.PoolRef).To(BeNil(), "the scheduler places the new epoch")
		}).Should(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e2.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())
		Eventually(func(g Gomega) {
			va := &runtimev1alpha1.VolumeAttachment{}
			g.Expect(k8sClient.Get(ctx, key("web.e2.data"), va)).To(Succeed())
			g.Expect(va.Spec.Epoch).To(Equal(int64(2)), "the Volume's next epoch: the Machine's own earlier attachment does not hold the Volume")
		}).Should(Succeed())

		for name, obj := range map[string]client.Object{
			"web.e1":      &runtimev1alpha1.MachineInstance{},
			"web.e1.eth0": &runtimev1alpha1.NetworkAttachment{},
			"web.e1.data": &runtimev1alpha1.VolumeAttachment{},
		} {
			Eventually(k8sClient.Get).WithArguments(ctx, key(name), obj).Should(Satisfy(apierrors.IsNotFound), name)
		}

		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(int64(2)))
			c := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).Should(Succeed())
	})
})
