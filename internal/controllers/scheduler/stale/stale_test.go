// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("scheduler under a stale cache", func() {
	ctx := context.Background()
	var (
		ns     *corev1.Namespace
		reader *staleClient
		r      *scheduler.Reconciler
	)

	key := func(name string) client.ObjectKey {
		return client.ObjectKey{Namespace: ns.Name, Name: name}
	}
	poolName := func(name string) string { return ns.Name + "-" + name }

	// newPool creates a pool labeled for this spec and reports its capacity for class "small".
	newPool := func(name string, allocatable int64) {
		p := &computev1alpha1.MachinePool{ObjectMeta: metav1.ObjectMeta{
			Name: poolName(name), Labels: map[string]string{"test": ns.Name},
		}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(testenv.DeletePool, ctx, k8sClient, p)
		status := computeac.MachinePool(p.Name).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(allocatable).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
	}

	// newInstance creates an instance of class "small" restricted to this spec's
	// pools, with one interface whose grant is Constrained. A non-empty pool
	// pre-places the instance; a non-empty grantPool pre-sets the grant's
	// poolRef. The instance comes first: a grant names its UID.
	newInstance := func(name, pool, grantPool string) *runtimev1alpha1.MachineInstance {
		grantName := name + ".eth0"
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:   runtimev1alpha1.MachineReference{Name: name},
				Epoch:        1,
				Role:         runtimev1alpha1.RoleActive,
				Class:        runtimev1alpha1.InstanceClass{Name: "small"},
				PoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Interfaces:   []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: grantName}},
			},
		}
		if pool != "" {
			inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: poolName(pool)}
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())

		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: grantName},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: name, InstanceUID: inst.UID, Interface: "eth0", Plugin: "evpn", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		if grantPool != "" {
			na.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: poolName(grantPool)}
		}
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		constrained := runtimeac.NetworkAttachment(grantName, ns.Name).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseConstrained))
		Expect(k8sClient.Status().Apply(ctx, constrained, client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
		return inst
	}

	reconcile := func(name string) error {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key(name)})
		return err
	}

	instance := func(name string) *runtimev1alpha1.MachineInstance {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), inst)).To(Succeed())
		return inst
	}

	instancePool := func(name string) string {
		if inst := instance(name); inst.Spec.PoolRef != nil {
			return inst.Spec.PoolRef.Name
		}
		return ""
	}

	grantPool := func(name string) string {
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key(name), na)).To(Succeed())
		if na.Spec.PoolRef != nil {
			return na.Spec.PoolRef.Name
		}
		return ""
	}

	scheduled := func(name string) *metav1.Condition {
		return meta.FindStatusCondition(instance(name).Status.Conditions, runtimev1alpha1.ConditionScheduled)
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		reader = newStaleClient(k8sClient)
		r = &scheduler.Reconciler{Client: reader}
	})

	It("keeps a placement and Scheduled=True when the cache has not seen the poolRef yet", func() {
		newPool("a", 1)
		inst := newInstance("web", "", "")
		reader.Freeze(inst)

		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))

		By("reconciling again before the cache shows the placement")
		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))
		Expect(grantPool("web.eth0")).To(Equal(poolName("a")))
		c := scheduled("web")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonScheduled))

		By("reconciling once the cache has caught up")
		reader.Thaw()
		Expect(reconcile("web")).To(Succeed())
		c = scheduled("web")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonScheduled))
	})

	It("does not move a placement when the cache has not seen the poolRef yet", func() {
		newPool("a", 2)
		newPool("b", 2)
		inst := newInstance("web", "", "")
		reader.Freeze(inst)

		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))

		By("reconciling again before the cache shows the placement")
		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))
		Expect(grantPool("web.eth0")).To(Equal(poolName("a")))
	})

	It("keeps a placement sticky across a new reconciler with a stale cache", func() {
		newPool("a", 1)
		inst := newInstance("web", "", "")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.eth0"), na)).To(Succeed())
		reader.Freeze(inst)
		reader.Freeze(na)
		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))

		By("reconciling with a scheduler that has no assumption, a stale cache, and only pool b with room")
		status := computeac.MachinePool(poolName("a")).WithStatus(computeac.MachinePoolStatus().WithClasses(
			computeac.MachinePoolClassStatus().WithName("small").WithAllocatable(0).WithAllocated(1)).WithNetworkProfiles(testenv.EvpnProfile()))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-pool"), client.ForceOwnership)).To(Succeed())
		newPool("b", 1)
		r = &scheduler.Reconciler{Client: reader}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the conflict of the stale placement is retried")
		Expect(instancePool("web")).To(Equal(poolName("a")), "placement is sticky")
		Expect(grantPool("web.eth0")).To(Equal(poolName("a")), "a grant does not move either")

		By("reconciling once the cache has caught up")
		reader.Thaw()
		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(poolName("a")))
		Expect(grantPool("web.eth0")).To(Equal(poolName("a")))
	})

	It("commits the instance before any grant, with its placement time", func() {
		newPool("a", 2)
		newInstance("web", "", "")
		var order []string
		at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
		r = &scheduler.Reconciler{Client: &orderRecorder{Client: k8sClient, order: &order}, Now: func() time.Time { return at }}
		Expect(reconcile("web")).To(Succeed())
		Expect(order).To(Equal([]string{"MachineInstance", "NetworkAttachment"}), "the instance's poolRef is the commit point and comes first")
		Expect(instance("web").Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationPlacedAt, "2026-12-18T10:00:00Z"))
		Expect(instancePool("web")).To(Equal(poolName("a")))
		Expect(grantPool("web.eth0")).To(Equal(poolName("a")))

		By("a re-applied placement keeps the commit's time")
		r = &scheduler.Reconciler{Client: k8sClient, Now: func() time.Time { return at.Add(time.Hour) }}
		Expect(reconcile("web")).To(Succeed())
		Expect(instance("web").Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationPlacedAt, "2026-12-18T10:00:00Z"))
	})

	It("resumes an interrupted placement on the committed pool after a failover, counting it at the commit", func() {
		newPool("a", 1)
		newPool("b", 1)
		newInstance("web", "", "")

		By("a scheduler that commits the instance and dies before any grant is assigned")
		r = &scheduler.Reconciler{Client: &failingGrantApplies{Client: k8sClient}}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).To(HaveOccurred())
		committed := instancePool("web")
		Expect(committed).NotTo(BeEmpty(), "the instance is committed")
		Expect(grantPool("web.eth0")).To(BeEmpty(), "no grant is assigned yet")

		By("a new leader, without the old one's assumptions: the committed pool's only slot is taken")
		other := poolName("a")
		if committed == other {
			other = poolName("b")
		}
		newInstance("db", "", "")
		r = &scheduler.Reconciler{Client: k8sClient}
		Expect(reconcile("db")).To(Succeed())
		Expect(instancePool("db")).To(Equal(other), "capacity was counted at the commit, not at Scheduled")

		By("the interrupted placement resumes on its committed pool")
		Expect(reconcile("web")).To(Succeed())
		Expect(instancePool("web")).To(Equal(committed))
		Expect(grantPool("web.eth0")).To(Equal(committed), "the grant follows the commit; it never moves")
		c := scheduled("web")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
	})

	It("does not recreate an instance deleted while the cache still shows it", func() {
		newPool("a", 1)
		inst := newInstance("web", "", "")
		reader.Freeze(inst)
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())

		Expect(reconcile("web")).To(Succeed())
		err := k8sClient.Get(ctx, key("web"), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})

	It("does not recreate a grant deleted while the cache still shows it", func() {
		newPool("a", 1)
		inst := newInstance("web", "", "")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.eth0"), na)).To(Succeed())
		reader.Freeze(inst)
		reader.Freeze(na)
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())

		Expect(reconcile("web")).To(Succeed())
		err := k8sClient.Get(ctx, key("web.eth0"), &runtimev1alpha1.NetworkAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
		Expect(instancePool("web")).To(Equal(poolName("a")), "the instance is committed first; its grant is gone and no grant is recreated")
	})

	It("does not recreate an instance through its status when it was deleted", func() {
		// No pool fits, so the reconcile only writes the Unschedulable condition.
		inst := newInstance("web", "", "")
		reader.Freeze(inst)
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())

		Expect(reconcile("web")).To(Succeed())
		err := k8sClient.Get(ctx, key("web"), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})

	It("does not recreate a placed instance through its status when it was deleted", func() {
		newPool("a", 1)
		inst := newInstance("web", "a", "a")
		reader.Freeze(inst)
		Expect(k8sClient.Delete(ctx, inst)).To(Succeed())

		Expect(reconcile("web")).To(Succeed())
		err := k8sClient.Get(ctx, key("web"), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})
})

// orderRecorder records the kind of each Apply.
type orderRecorder struct {
	client.Client
	order *[]string
}

func (o *orderRecorder) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	switch obj.(type) {
	case *runtimeac.MachineInstanceApplyConfiguration:
		*o.order = append(*o.order, "MachineInstance")
	case *runtimeac.NetworkAttachmentApplyConfiguration:
		*o.order = append(*o.order, "NetworkAttachment")
	case *runtimeac.VolumeAttachmentApplyConfiguration:
		*o.order = append(*o.order, "VolumeAttachment")
	}
	return o.Client.Apply(ctx, obj, opts...)
}

// failingGrantApplies fails every grant apply: a scheduler that dies right
// after its instance commit.
type failingGrantApplies struct{ client.Client }

func (f *failingGrantApplies) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	switch obj.(type) {
	case *runtimeac.NetworkAttachmentApplyConfiguration, *runtimeac.VolumeAttachmentApplyConfiguration:
		return errors.New("the scheduler died")
	}
	return f.Client.Apply(ctx, obj, opts...)
}
