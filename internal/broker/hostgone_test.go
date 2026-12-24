// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/hostwatch"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// That a Host is deleted says that the host does not come back under that name, not
// that its VM is off the network (M5 contracts, 13.17). Here the cell's hostwatch and
// central's lifecycle controller run beside the broker.
var _ = Describe("a network grant whose Host is deleted before the host let go", Ordered, ContinueOnFailure, func() {
	ctx := context.Background()
	var (
		ns      *corev1.Namespace
		key     func(string) client.ObjectKey
		watched *hostwatch.Reconciler
		network *testnetwork.Network
	)

	BeforeAll(func() {
		network = testnetwork.Start(central, centralCfg, "gone", func(b *fake.NetworkRuntime) { b.FenceByGeneration(fake.NewGenerations()) })
		testenv.CreateNetworkClass(ctx, central, "gone", "gone", networkingv1alpha1.HostFencingRequired)
		status := computeac.ComputeCell(servedCell).WithStatus(computeac.ComputeCellStatus().WithClasses(
			computeac.CellClassStatus().WithName("manual").WithAllocatable(1000).WithAllocated(0)).WithNetworkProfiles(testenv.EvpnProfile(),
			computeac.CellNetworkProfile().WithPlugins(computeac.CellNetworkPlugin().WithName("gone").WithDeviceKinds("TAP"))))
		Expect(central.Status().Apply(ctx, status, client.FieldOwner("test-gone"), client.ForceOwnership)).To(Succeed())
		Expect(central.Create(ctx, &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{Name: "manual"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Recovery:  &computev1alpha1.MachineClassRecovery{Policy: computev1alpha1.RecoveryPolicyManual},
			},
		})).To(Succeed())
		c, err := client.New(cellEnv.Fenced(ctx, cellEnv.ControllerManagerConfig(), policy.GroupCellControllerManager), client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())
		watched = &hostwatch.Reconciler{Client: c, LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
			Config: func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
				return runtimev1alpha1.CellConfigurationSpec{}, nil
			}}
	})

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "hostgone-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
		key = func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
		mgr, err := ctrl.NewManager(centralCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns.Name: {}}},
			Controller: config.Controller{SkipNameValidation: ptr.To(true)}})
		Expect(err).NotTo(HaveOccurred())
		Expect((&lifecycle.Reconciler{Client: mgr.GetClient(), AdvanceBackoff: time.Millisecond}).SetupWithManager(mgr)).To(Succeed())
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			Expect(mgr.Start(run)).To(Succeed())
		}()
		DeferCleanup(func() { stop(); <-done })
	})

	machine := func(g Gomega) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{}
		g.Expect(central.Get(ctx, key("web"), m)).To(Succeed())
		return m
	}

	// released runs the Machine web of class with one interface on a host of its own,
	// which holds the instance and the grant, has its epoch 1 released, and deletes the
	// Host before it let go. It returns the host's name.
	released := func(class string) string {
		GinkgoHelper()
		Expect(central.Create(ctx, &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": servedCell}},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "gone"}}},
			},
		})).To(Succeed())
		host := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: ns.Name},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(pool.Create(ctx, host)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, host)) })
		inst, na := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
			g.Expect(pool.Get(ctx, key("web.e1"), inst)).To(Succeed())
		}).Should(Succeed())
		Expect(testenv.Bind(ctx, pool, inst, host.Name)).To(Succeed())
		cellLists(ctx, *inst.Spec.HostRef)
		Expect(cellEnv.Hold(ctx, pool, scheme, inst)).To(Succeed())
		// As the host scheduler labels it.
		Expect(pool.Patch(ctx, na, client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"metadata":{"labels":{%q:%q},"annotations":{%q:%q}}}`,
			runtimev1alpha1.LabelHost, host.Name, runtimev1alpha1.AnnotationHostUID, host.UID)))).To(Succeed())
		Expect(cellEnv.Hold(ctx, pool, scheme, na)).To(Succeed())

		By("releasing the epoch: a live migration left the guest without its memory")
		Expect(pool.Get(ctx, key("web.e1"), inst)).To(Succeed())
		Expect(pool.Status().Apply(ctx, runtimeac.MachineInstance("web.e1", ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHost(host.Name).WithState(runtimev1alpha1.InstanceStateTerminated).WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
			WithReason(runtimev1alpha1.ReasonMemoryDropped).WithMessage("test").
			WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now()))),
			client.FieldOwner(testenv.FieldManagerComputelet), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(machine(g).Status.Release).NotTo(BeNil())
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())

		By("deleting the Host")
		Expect(pool.Delete(ctx, host)).To(Succeed())
		return host.Name
	}

	// looks is one pass of the hostwatch at host, and at the order about it.
	looks := func(g Gomega, host string) {
		_, err := watched.ReconcileOrder(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		g.Expect(err).NotTo(HaveOccurred())
		_, err = watched.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Name: host}})
		g.Expect(err).NotTo(HaveOccurred())
	}
	cutOff := func(g Gomega) {
		f := &runtimev1alpha1.Fence{}
		g.Expect(central.Get(ctx, key("web.e1"), f)).To(Succeed())
		g.Expect(lifecycle.Complete(f)).To(BeTrue())
	}
	// settled: the next epoch runs behind a Complete Fence, and the cell has nothing
	// left of the first.
	settled := func(host string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			looks(g, host)
			if machine(g).Status.Epoch != 1 {
				cutOff(Default)
			}
			g.Expect(machine(g).Status.Epoch).To(Equal(int64(2)))
			g.Expect(apierrors.IsNotFound(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(pool.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}))).To(BeTrue())
		}).Should(Succeed())
	}

	It("is cut off before the next epoch starts", func() { settled(released("small")) })

	It("waits for the operator under Manual, and is then cut off", func() {
		host := released("manual")
		Eventually(func(g Gomega) {
			looks(g, host)
			c := meta.FindStatusCondition(machine(g).Status.Conditions, computev1alpha1.ConditionRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Message).To(ContainSubstring("which is lost"))
			g.Expect(c.Message).To(ContainSubstring(computev1alpha1.AnnotationRecover + "=1"))
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			looks(g, host)
			g.Expect(machine(g).Status.Epoch).To(Equal(int64(1)))
			g.Expect(central.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		By("the operator ordering the recovery")
		m := machine(Default)
		Expect(central.Patch(ctx, m, client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"metadata":{"annotations":{%q:"1"}}}`, computev1alpha1.AnnotationRecover)))).To(Succeed())
		settled(host)
	})

	It("is cut off when the Machine is deleted, and goes", func() {
		network.HoldFence(key("web.e1"))
		DeferCleanup(network.ReleaseFence, key("web.e1"))
		host := released("small")
		Expect(central.Delete(ctx, machine(Default))).To(Succeed())
		Eventually(func(g Gomega) {
			looks(g, host)
			g.Expect(network.Holds(key("web.e1"))).To(BeTrue())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			looks(g, host)
			g.Expect(central.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerComputelet))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		network.ReleaseFence(key("web.e1"))
		Eventually(func(g Gomega) {
			looks(g, host)
			g.Expect(apierrors.IsNotFound(central.Get(ctx, key("web"), &computev1alpha1.Machine{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}))).To(BeTrue())
			g.Expect(apierrors.IsNotFound(pool.Get(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}))).To(BeTrue())
		}).Should(Succeed())
	})
})

// The broker drops a computelet's hold on a network grant copy only if its host is gone
// and central answers that the grant is gone.
func TestTheHoldOfAGoneHost(t *testing.T) {
	ctx := context.Background()
	ref := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
	grant := func(uid types.UID, finalizers ...string) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5.eth0", UID: uid, Finalizers: finalizers, DeletionTimestamp: &metav1.Time{Time: time.Now()},
				Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "c-inst", Interface: "eth0", Epoch: 5, CellRef: ref},
		}
	}
	original := func(uid types.UID) *runtimev1alpha1.NetworkAttachment {
		return grant(uid, runtimev1alpha1.FinalizerNetworkProvider)
	}
	host := func(uid types.UID) *runtimev1alpha1.Host {
		return &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: uid}}
	}
	for _, tt := range []struct {
		name string
		// central is the grant that central has, cached the one that the broker's
		// cache of it shows, if they differ.
		central, cached *runtimev1alpha1.NetworkAttachment
		unreachable     bool
		host            *runtimev1alpha1.Host
		own             bool
		held            bool
	}{
		{name: "central's grant is gone"},
		{name: "central has another grant of that name", central: original("c-later")},
		{name: "the Host was made anew", host: host("a-uid-2")},
		{name: "central has the grant", central: original("c-eth0"), held: true},
		{name: "central has the grant, which the cache does not show yet", central: original("c-eth0"), cached: original("c-later"), held: true},
		{name: "central does not answer", unreachable: true, held: true},
		{name: "the Host is there: it lets go itself", host: host("a-uid"), held: true},
		{name: "a grant of the cell's own", own: true, held: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Held, so that it stays for the broker to see.
			inst := &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "c-inst", Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"},
					Finalizers: []string{"test.ectobase.dev/held"}, DeletionTimestamp: &metav1.Time{Time: time.Now()}},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 5, CellRef: ref}}
			copied := grant("cell-eth0", runtimev1alpha1.FinalizerComputelet)
			copied.Labels[runtimev1alpha1.LabelCentralUID], copied.Labels[runtimev1alpha1.LabelHost] = "c-eth0", "a"
			copied.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "a-uid"}
			if tt.own {
				copied.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-inst", GrantUID: "c-base"}
			}
			has := func(na *runtimev1alpha1.NetworkAttachment) client.WithWatch {
				if na == nil {
					return fakeCell(inst.DeepCopy())
				}
				return fakeCell(inst.DeepCopy(), na.DeepCopy())
			}
			if tt.cached == nil {
				tt.cached = tt.central
			}
			central := has(tt.cached)
			live := interceptor.NewClient(has(tt.central), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, o ...client.GetOption) error {
				if _, ok := obj.(*runtimev1alpha1.NetworkAttachment); ok && tt.unreachable {
					return apierrors.NewServerTimeout(runtimev1alpha1.Resource("networkattachments"), "get", 1)
				}
				return c.Get(ctx, key, obj, o...)
			}})
			objs := []client.Object{copied}
			if tt.host != nil {
				objs = append(objs, tt.host)
			}
			cell := fakeCell(objs...)
			r := &broker.Reconciler{Central: central, CentralReader: live, Pool: cell, PoolReader: cell, CellName: "cell-a"}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			if (err != nil) != tt.unreachable {
				t.Errorf("the pass ended with %v", err)
			}
			err = cell.Get(ctx, client.ObjectKeyFromObject(copied), &runtimev1alpha1.NetworkAttachment{})
			if client.IgnoreNotFound(err) != nil {
				t.Fatal(err)
			}
			if held := err == nil; held != tt.held {
				t.Errorf("held: %t, want %t", held, tt.held)
			}
		})
	}
}
