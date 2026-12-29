// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"errors"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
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
	cellName := func(name string) string { return ns.Name + "-" + name }
	// cellUIDs are this spec's cells' UIDs, by short name.
	cellUIDs := map[string]types.UID{}
	cellRef := func(name string) *runtimev1alpha1.CellObjectReference {
		return &runtimev1alpha1.CellObjectReference{Name: cellName(name), UID: cellUIDs[name]}
	}

	// serving is the provider of the grants, which serves every cell here.
	serving := computeac.CellServingProvider().WithKind(string(runtimev1alpha1.ProviderNetworkPlugin)).WithName("evpn")

	// newCell creates a cell labeled for this spec and reports its capacity for class "small".
	newCell := func(name string, allocatable int64) {
		p := testenv.CreatePlaceableCell(ctx, k8sClient, cellName(name), map[string]string{"test": ns.Name})
		cellUIDs[name] = p.UID
		status := computeac.ComputeCell(p.Name).WithStatus(computeac.ComputeCellStatus().WithClasses(
			computeac.CellClassStatus().WithName("small").WithAllocatable(allocatable).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile()).
			WithServingProviders(serving))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-cell"), client.ForceOwnership)).To(Succeed())
	}

	// newInstance creates an assignment (<machine>.e1) of class "small" restricted to this spec's
	// cells, with one interface whose grant is Constrained. A non-empty cell
	// pre-places the instance; a non-empty grantCell pre-sets the grant's
	// cellRef. The instance comes first: a grant names its UID.
	newInstance := func(name, cell, grantCell string) *runtimev1alpha1.MachineInstance {
		grantName := name + ".eth0"
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name, Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef:   runtimev1alpha1.MachineReference{Name: strings.TrimSuffix(name, ".e1")},
				Epoch:        1,
				Role:         runtimev1alpha1.RoleAssignment,
				Delegation:   testenv.DelegatedRange(1),
				Class:        runtimev1alpha1.InstanceClass{Name: "small"},
				CellSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"test": ns.Name}},
				Interfaces:   []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: grantName}},
			},
		}
		if cell != "" {
			inst.Spec.CellRef = cellRef(cell)
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		inst.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing, Subjects: &runtimev1alpha1.DelegatedSubjects{
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: inst.Spec.Delegation.UpToEpoch}}}}}}
		Expect(k8sClient.Status().Update(ctx, inst)).To(Succeed())

		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: grantName},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: name, InstanceUID: inst.UID, Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-uid"}, Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
				Delegation: inst.Spec.Delegation,
			},
		}
		if grantCell != "" {
			na.Spec.CellRef = cellRef(grantCell)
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

	instanceCell := func(name string) string {
		if inst := instance(name); inst.Spec.CellRef != nil {
			return inst.Spec.CellRef.Name
		}
		return ""
	}

	grantCell := func(name string) string {
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key(name), na)).To(Succeed())
		if na.Spec.CellRef != nil {
			return na.Spec.CellRef.Name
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
		r = &scheduler.Reconciler{Client: indexed(reader)}
	})

	It("keeps a placement and Scheduled=True when the cache has not seen the cellRef yet", func() {
		newCell("a", 1)
		inst := newInstance("web.e1", "", "")
		reader.Freeze(inst)

		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))

		By("reconciling again before the cache shows the placement")
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))
		Expect(grantCell("web.e1.eth0")).To(Equal(cellName("a")))
		c := scheduled("web.e1")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonScheduled))

		By("reconciling once the cache has caught up")
		reader.Thaw()
		Expect(reconcile("web.e1")).To(Succeed())
		c = scheduled("web.e1")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonScheduled))
	})

	It("does not move a placement when the cache has not seen the cellRef yet", func() {
		newCell("a", 2)
		newCell("b", 2)
		inst := newInstance("web.e1", "", "")
		reader.Freeze(inst)

		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))

		By("reconciling again before the cache shows the placement")
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))
		Expect(grantCell("web.e1.eth0")).To(Equal(cellName("a")))
	})

	It("keeps a placement sticky across a new reconciler with a stale cache", func() {
		newCell("a", 1)
		inst := newInstance("web.e1", "", "")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		reader.Freeze(inst)
		reader.Freeze(na)
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))

		By("reconciling with a scheduler that has no assumption, a stale cache, and only cell b with room")
		status := computeac.ComputeCell(cellName("a")).WithStatus(computeac.ComputeCellStatus().WithClasses(
			computeac.CellClassStatus().WithName("small").WithAllocatable(0).WithAllocated(1)).WithNetworkProfiles(testenv.EvpnProfile()).
			WithServingProviders(serving))
		Expect(k8sClient.Status().Apply(ctx, status, client.FieldOwner("test-cell"), client.ForceOwnership)).To(Succeed())
		newCell("b", 1)
		r = &scheduler.Reconciler{Client: indexed(reader)}
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the conflict of the stale placement is retried")
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")), "placement is sticky")
		Expect(grantCell("web.e1.eth0")).To(Equal(cellName("a")), "a grant does not move either")

		By("reconciling once the cache has caught up")
		reader.Thaw()
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))
		Expect(grantCell("web.e1.eth0")).To(Equal(cellName("a")))
	})

	It("commits the instance before any grant, with its placement time", func() {
		newCell("a", 2)
		newInstance("web.e1", "", "")
		var order []string
		at := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
		r = &scheduler.Reconciler{Client: indexed(&orderRecorder{Client: k8sClient, order: &order}), Now: func() time.Time { return at }}
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(order).To(Equal([]string{"MachineInstance", "NetworkAttachment"}), "the instance's cellRef is the commit point and comes first")
		Expect(instance("web.e1").Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationPlacedAt, "2026-12-18T10:00:00Z"))
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")))
		Expect(grantCell("web.e1.eth0")).To(Equal(cellName("a")))

		By("a re-applied placement keeps the commit's time")
		r = &scheduler.Reconciler{Client: indexed(k8sClient), Now: func() time.Time { return at.Add(time.Hour) }}
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instance("web.e1").Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationPlacedAt, "2026-12-18T10:00:00Z"))
	})

	It("resumes an interrupted placement on the committed cell after a failover, counting it at the commit", func() {
		newCell("a", 1)
		newCell("b", 1)
		newInstance("web.e1", "", "")

		By("a scheduler that commits the instance and dies before any grant is assigned")
		r = &scheduler.Reconciler{Client: indexed(&failingGrantApplies{Client: k8sClient})}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		Expect(err).To(HaveOccurred())
		committed := instanceCell("web.e1")
		Expect(committed).NotTo(BeEmpty(), "the instance is committed")
		Expect(grantCell("web.e1.eth0")).To(BeEmpty(), "no grant is assigned yet")

		By("a new leader, without the old one's assumptions: the committed cell's only slot is taken")
		other := cellName("a")
		if committed == other {
			other = cellName("b")
		}
		newInstance("db.e1", "", "")
		r = &scheduler.Reconciler{Client: indexed(k8sClient)}
		Expect(reconcile("db.e1")).To(Succeed())
		Expect(instanceCell("db.e1")).To(Equal(other), "capacity was counted at the commit, not at Scheduled")

		By("the interrupted placement resumes on its committed cell")
		Expect(reconcile("web.e1")).To(Succeed())
		Expect(instanceCell("web.e1")).To(Equal(committed))
		Expect(grantCell("web.e1.eth0")).To(Equal(committed), "the grant follows the commit; it never moves")
		c := scheduled("web.e1")
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
	})

	It("does not recreate an instance deleted while the cache still shows it", func() {
		newCell("a", 1)
		inst := newInstance("web.e1", "", "")
		reader.Freeze(inst)
		Expect(testenv.EndAssignment(ctx, k8sClient, inst)).To(Succeed())

		Expect(reconcile("web.e1")).To(Succeed())
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})

	It("does not recreate a grant deleted while the cache still shows it", func() {
		newCell("a", 1)
		inst := newInstance("web.e1", "", "")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		reader.Freeze(inst)
		reader.Freeze(na)
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())

		Expect(reconcile("web.e1")).To(Succeed())
		err := k8sClient.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
		Expect(instanceCell("web.e1")).To(Equal(cellName("a")), "the instance is committed first; its grant is gone and no grant is recreated")
	})

	It("does not recreate an instance through its status when it was deleted", func() {
		// No cell fits, so the reconcile only writes the Unschedulable condition.
		inst := newInstance("web.e1", "", "")
		reader.Freeze(inst)
		Expect(testenv.EndAssignment(ctx, k8sClient, inst)).To(Succeed())

		Expect(reconcile("web.e1")).To(Succeed())
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected NotFound, got %v", err)
	})

	It("does not recreate a placed instance through its status when it was deleted", func() {
		newCell("a", 1)
		inst := newInstance("web.e1", "a", "a")
		reader.Freeze(inst)
		Expect(testenv.EndAssignment(ctx, k8sClient, inst)).To(Succeed())

		Expect(reconcile("web.e1")).To(Succeed())
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{})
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

// indexed is c, which has no cache, for a controller that lists by an index.
func indexed(c client.Client) client.Client { return indextest.Client(c, index.MachineUID) }
