// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/fakes"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("broker", func() {
	ctx := context.Background()
	var ns *corev1.Namespace

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

	// newMachine creates a Machine of class "small" with interface eth0 (carrying
	// a backendRef and parameters, which must stay in central) and a root volume,
	// restricted to the given pool.
	newMachine := func(name, onPool string) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef:     computev1alpha1.LocalObjectReference{Name: "small"},
				MachinePoolSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": onPool}},
				Interfaces: []computev1alpha1.MachineInterface{{
					Name: "eth0",
					Attachment: computev1alpha1.NetworkAttachmentSource{
						ClassName:  "evpn",
						Ref:        &computev1alpha1.TypedObjectReference{Kind: "FabricNIC", Name: name + "-nic"},
						Parameters: &runtime.RawExtension{Raw: []byte(`{"vni":42}`)},
					},
				}},
				Volumes: []computev1alpha1.MachineVolume{
					{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: name + "-root"}},
				},
			},
		}
		Expect(central.Create(ctx, m)).To(Succeed())
		return m
	}

	replicaExists := func(name string) bool {
		return pool.Get(ctx, key(name), &runtimev1alpha1.MachineInstance{}) == nil
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
	})

	It("delivers a placed instance whose grants are Ready", func() {
		newMachine("web", servedPool)

		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())
		centralInst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
		Expect(replica.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(centralInst.UID)))
		Expect(replica.Spec.PoolRef.Name).To(Equal(servedPool))
		Expect(replica.OwnerReferences).To(BeEmpty())

		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Expect(na.Spec.BackendRef).To(BeNil(), "backendRef stays in central")
		Expect(na.Spec.Parameters).To(BeNil(), "parameters stay in central")
		Expect(string(na.Status.Context)).To(Equal("fake-context:" + servedPool))
		Expect(metav1.IsControlledBy(na, replica)).To(BeTrue(), "grants are owned by the pool-local instance")

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.root"), va).Should(Succeed())
		Expect(metav1.IsControlledBy(va, replica)).To(BeTrue())

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			c := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(centralInst.Generation))
		}).Should(Succeed())
	})

	It("does not deliver while a grant is not Ready", func() {
		provider.HoldReady(key("web.e1.eth0"))
		newMachine("web", servedPool)

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.PoolRef).NotTo(BeNil())
		}).Should(Succeed())
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())

		By("the provider making the held grant Ready")
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		ready := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPhase(runtimev1alpha1.GrantPhaseReady))
		Expect(central.Status().Apply(ctx, ready, client.FieldOwner(fakes.ProviderFieldManager), client.ForceOwnership)).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
	})

	It("never delivers an instance placed on a pool it does not serve", func() {
		newMachine("web", otherPool)
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())
	})

	It("deletes the copy once the central instance is gone", func() {
		m := newMachine("web", servedPool)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		By("deleting the Machine and, since envtest has no garbage collector, its instance")
		Expect(central.Delete(ctx, m)).To(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())

		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	})

	It("replaces the copy of an earlier incarnation", func() {
		newMachine("web", servedPool)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		old := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), old)).To(Succeed())

		By("deleting the central instance and its grants, as garbage collection would")
		Expect(central.Delete(ctx, old)).To(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0"}})).To(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root"}})).To(Succeed())

		By("the instance controller re-expanding the Machine into a new incarnation")
		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(old.UID))
			replica := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e1"), replica)).To(Succeed())
			g.Expect(replica.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(fresh.UID)))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})

	It("re-creates a copy deleted in the pool cluster", func() {
		newMachine("web", servedPool)
		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())

		Expect(pool.Delete(ctx, replica)).To(Succeed())
		Eventually(func(g Gomega) {
			fresh := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e1"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(replica.UID))
		}).Should(Succeed())
	})

	It("keeps copies while central cannot be read", func() {
		newMachine("web", servedPool)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())

		unreachable := &broker.Reconciler{
			Central: failingClient{Client: central},
			Pool:    pool,
			Pools:   sets.New(servedPool),
		}
		_, err := unreachable.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		Expect(err).To(HaveOccurred(), "an unreadable central is an error, never absence")
		Expect(replicaExists("web.e1")).To(BeTrue())
	})
})

// failingClient stands in for a central that cannot be reached: every read fails.
type failingClient struct{ client.Client }

var errUnreachable = apierrors.NewServiceUnavailable("central unreachable")

func (failingClient) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errUnreachable
}

func (failingClient) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errUnreachable
}
