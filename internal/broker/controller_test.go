// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"google.golang.org/protobuf/proto"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/testenv"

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
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"broker-test": onPool}},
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
		Expect(central.Create(ctx, &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name + "-root"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("1Gi"),
			},
		})).To(Succeed())
		Expect(central.Create(ctx, m)).To(Succeed())
		return m
	}

	replicaExists := func(name string) bool {
		return pool.Get(ctx, key(name), &runtimev1alpha1.MachineInstance{}) == nil
	}

	// bindCopy binds the instance copy name to host, as the host scheduler
	// does: the cell labels a grant copy for a host only while its owner is
	// bound there. Each spec binds to a host of its own: a deleted
	// Host's record is retired by the cell scheduler, which this suite does
	// not run.
	bindCopy := func(name, host string) types.UID {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		if err := pool.Create(ctx, h); err == nil {
			DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		} else {
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)
		}
		replica := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name), replica)).To(Succeed())
		Expect(testenv.Bind(ctx, pool, replica, host)).To(Succeed())
		listHost(ctx, *replica.Spec.HostRef)
		return replica.Spec.HostRef.UID
	}

	// replicaUID returns the UID of the instance's copy, or "" if there is none.
	replicaUID := func(name string) types.UID {
		replica := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, key(name), replica); err != nil {
			return ""
		}
		return replica.UID
	}

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "broker-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		DeferCleanup(central.Delete, ctx, ns)
	})

	// Cell allocation and fencing design §4.17 (B7.4b.12 Step 5b).
	It("neither delivers nor reflects while the cell's restore barrier is Establishing, and resumes once it is Established", func() {
		setRestore := func(r *runtimev1alpha1.CellRestore) {
			GinkgoHelper()
			Eventually(func() error {
				cfg := &runtimev1alpha1.CellConfiguration{}
				if err := pool.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
					return err
				}
				cfg.Spec.Restore = r
				return pool.Update(ctx, cfg)
			}).Should(Succeed())
		}
		setRestore(&runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablishing, StartedAt: metav1.Now(), Reason: "test"})
		DeferCleanup(func() { setRestore(nil) })
		// The broker's cache shows the marker before the delivery is made.
		Eventually(func(g Gomega) {
			cfg, err := cellconfig.NewReader(pool).Get(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(cfg.Restore).NotTo(BeNil())
		}).Should(Succeed())
		time.Sleep(time.Second)

		newMachine("web", servedCell)
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(3*time.Second).Should(BeFalse(), "delivered while Establishing")
		centralInst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
		Expect(meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)).To(BeNil(), "reflected while Establishing")

		setRestore(&runtimev1alpha1.CellRestore{Phase: runtimev1alpha1.CellRestoreEstablished, StartedAt: metav1.Now(), Reason: "test"})
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue(), "delivered once Established")
	})

	It("delivers a placed instance whose grants are Ready", func() {
		newMachine("web", servedCell)

		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())
		centralInst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
		Expect(replica.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(centralInst.UID)))
		Expect(replica.Spec.CellRef.Name).To(Equal(servedCell))
		Expect(replica.OwnerReferences).To(BeEmpty())

		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Expect(na.Spec.BackendRef).To(BeNil(), "backendRef stays in central")
		Expect(na.Spec.Parameters).To(BeNil(), "parameters stay in central")
		Expect(string(na.Status.Context)).To(Equal("fake-context:" + servedCell))
		Expect(metav1.IsControlledBy(na, replica)).To(BeTrue(), "grants are owned by the pool-local instance")

		va := &runtimev1alpha1.VolumeAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			g.Expect(va.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Expect(metav1.IsControlledBy(va, replica)).To(BeTrue())
		centralVA := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("web.e1.root"), centralVA)).To(Succeed())
		Expect(centralVA.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
		vol := &storagev1alpha1.Volume{}
		Expect(central.Get(ctx, key("web-root"), vol)).To(Succeed())
		Expect(centralVA.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, string(vol.UID)))
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumeUID, centralVA.Labels[storagev1alpha1.LabelVolumeUID]))
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, "vpool-broker"))
		Expect(va.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerBroker), "the volumeprovider's finalizer stays in central; the broker holds the copy")
		conn := &corev1alpha1.VolumeConnection{}
		Expect(proto.Unmarshal(va.Status.Context, conn)).To(Succeed(), "a volume context is an encoded ERI VolumeConnection")
		Expect(conn.GetDriver()).To(Equal("fake"))
		Expect(conn.GetHandle()).To(Equal(centralVA.Labels[storagev1alpha1.LabelVolumeUID]), "the published handle is the Volume's UID")

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			c := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(centralInst.Generation))
		}).Should(Succeed())
	})

	// B-frozen (cell allocation and fencing design §4.16, N5): central
	// changing a bound copy's class is a delivery the cell refuses. The
	// broker reports it (DeliveryHealthy on the CellIdentity), counts it,
	// backs the copy off, and goes on reflecting its status; the copy's
	// deletion is never held back.
	It("reports, counts and backs off a delivery the cell refuses for a bound copy's frozen fields, and still reflects and deletes it", func() {
		// A central instance of no Machine: no instance controller re-applies
		// its spec, so central's change below stands until the spec takes it
		// back.
		Expect(central.Create(ctx, &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1", Labels: map[string]string{runtimev1alpha1.LabelCell: servedCell}},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-frozen"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
				CellRef: cellRef(ctx, servedCell)},
		})).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		bindCopy("web.e1", "h-frozen")
		delivery := func(g Gomega) *metav1.Condition {
			local := &runtimev1alpha1.CellIdentity{}
			g.Expect(pool.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, local)).To(Succeed())
			c := meta.FindStatusCondition(local.Status.Conditions, computev1alpha1.ConditionDeliveryHealthy)
			g.Expect(c).NotTo(BeNil())
			return c
		}

		By("central changing the bound copy's class resources")
		before := testutil.ToFloat64(broker.DeliveryRefusedCounter())
		resize := func(cpu string) {
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			patch := client.MergeFrom(inst.DeepCopy())
			inst.Spec.Class.Resources[corev1.ResourceCPU] = resource.MustParse(cpu)
			Expect(central.Patch(ctx, inst, patch)).To(Succeed())
		}
		resize("3")
		Eventually(func(g Gomega) {
			c := delivery(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(c.Reason).To(Equal(computev1alpha1.ReasonFrozenFieldChange))
			g.Expect(c.Message).To(And(ContainSubstring(ns.Name+"/web.e1"), ContainSubstring("spec.class.resources")))
		}).Should(Succeed())
		refused := testutil.ToFloat64(broker.DeliveryRefusedCounter()) - before
		Expect(refused).To(BeNumerically(">=", 1))
		copied := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
		Expect(copied.Spec.Class.Resources.Cpu().String()).To(Equal("1"), "the copy keeps the class it was bound with")

		By("no hot loop: central's own writes do not bring the copy back before its back-off")
		Consistently(func() float64 { return testutil.ToFloat64(broker.DeliveryRefusedCounter()) - before }).
			WithTimeout(3 * time.Second).Should(BeNumerically("<=", refused+1))

		By("the copy's status is still reflected")
		Expect(pool.Status().Patch(ctx, copied, client.RawPatch(types.MergePatchType, []byte(`{"status":{"state":"Running"}}`)))).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
		}).Should(Succeed())

		By("central taking the change back: the delivery goes through, and DeliveryHealthy turns True")
		resize("1")
		Eventually(func(g Gomega) {
			c := delivery(g)
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
		}).WithTimeout(broker.DeliveryBackoffBase + 20*time.Second).Should(Succeed())

		By("a refused copy is still deleted with its central original")
		resize("4")
		Eventually(func(g Gomega) { g.Expect(delivery(g).Status).To(Equal(metav1.ConditionFalse)) }).Should(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
		Eventually(func(g Gomega) { g.Expect(delivery(g).Status).To(Equal(metav1.ConditionTrue)) }).Should(Succeed())
	})

	It("keeps the cell's host label on a grant copy across a re-sync, whatever central labels (§4.4)", func() {
		newMachine("web", servedCell)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), na).Should(Succeed())

		By("the host scheduler binding the instance copy, and the binding controller labelling the grant copy with its host")
		h1 := bindCopy("web.e1", "h-keep")
		label := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: "h-keep"}).WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(h1)})
		Expect(pool.Apply(ctx, label, client.FieldOwner("ectobase-host-binding"), client.ForceOwnership)).To(Succeed())

		By("central changing an unrelated label, and setting a host label of its own")
		centralNA := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("web.e1.eth0"), centralNA)).To(Succeed())
		patched := centralNA.DeepCopy()
		if patched.Labels == nil {
			patched.Labels = map[string]string{}
		}
		patched.Labels["broker-test/resync"] = "1"
		patched.Labels[runtimev1alpha1.LabelHost] = "mallory"
		Expect(central.Patch(ctx, patched, client.MergeFrom(centralNA))).To(Succeed())

		hostLabel := func(g Gomega) string {
			got := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), got)).To(Succeed())
			return got.Labels[runtimev1alpha1.LabelHost]
		}
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), got)).To(Succeed())
			g.Expect(got.Labels).To(HaveKeyWithValue("broker-test/resync", "1"))
		}).Should(Succeed(), "the broker re-applied the copy")
		Consistently(hostLabel).WithTimeout(2*time.Second).Should(Equal("h-keep"), "the broker never replaces or removes the host label")
	})

	It("does not deliver while a grant is not Ready", func() {
		provider.HoldReady(key("web.e1.eth0"))
		newMachine("web", servedCell)

		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Spec.CellRef).NotTo(BeNil())
		}).Should(Succeed())
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())

		By("releasing the held grant, and touching it so the provider makes it Ready")
		provider.Release(key("web.e1.eth0"))
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		touched := na.DeepCopy()
		if touched.Annotations == nil {
			touched.Annotations = map[string]string{}
		}
		touched.Annotations["broker-test/touch"] = "release"
		Expect(central.Patch(ctx, touched, client.MergeFrom(na))).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
	})

	It("never delivers an instance placed on a pool it does not serve", func() {
		newMachine("web", otherCell)
		Eventually(func(g Gomega) {
			na := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady))
		}).Should(Succeed())
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())
	})

	It("deletes the copy once the central instance is gone", func() {
		m := newMachine("web", servedCell)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

		By("deleting the Machine and, since envtest has no garbage collector, its instance")
		Expect(central.Delete(ctx, m)).To(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())

		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{}).Should(Satisfy(apierrors.IsNotFound))
	})

	// Central is authoritative: a copy without its original is retired, also
	// when central was restored from an older backup, which the broker cannot
	// tell and does not try to (docs/operations.md, "Restoring central's
	// database"). This shows that the copy goes, not that the host stopped the
	// VM or that the network was torn down.
	It("retires a running copy that central does not know, as after a restore from an older backup", func() {
		m := newMachine("web", servedCell)
		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())
		running := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(replica.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning))
		Expect(pool.Status().Apply(ctx, running, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())
		Eventually(func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			g.Expect(inst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
		}).Should(Succeed())

		Expect(central.Delete(ctx, m)).To(Succeed())
		Expect(central.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
	})

	It("replaces the copy of an earlier incarnation", func() {
		newMachine("web", servedCell)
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

	DescribeTable("never adopts the held copy of a grant's earlier incarnation, and delivers the new one once it is gone",
		func(name string, newObj func() client.Object) {
			newMachine("web", servedCell)
			copied := newObj()
			Eventually(pool.Get).WithArguments(ctx, key(name), copied).Should(Succeed())
			oldUID := copied.GetLabels()[runtimev1alpha1.LabelCentralUID]
			Expect(oldUID).NotTo(BeEmpty())

			By("holding the copy with a finalizer, as the computelet does")
			const hold = "broker-test/hold"
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(append(copied.GetFinalizers(), hold))
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())

			By("deleting the central grant, which the instance controller re-creates under the same name")
			original := newObj()
			Expect(central.Get(ctx, key(name), original)).To(Succeed())
			Expect(central.Delete(ctx, original)).To(Succeed())
			By("dropping the broker's finalizer from it, as a grant delivered before the broker held its grants has none")
			Eventually(func(g Gomega) {
				held := newObj()
				err := central.Get(ctx, key(name), held)
				if apierrors.IsNotFound(err) || (err == nil && held.GetUID() != original.GetUID()) {
					return
				}
				g.Expect(err).NotTo(HaveOccurred())
				held.SetFinalizers(slices.DeleteFunc(held.GetFinalizers(), func(f string) bool { return f == runtimev1alpha1.FinalizerBroker }))
				g.Expect(central.Update(ctx, held)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				fresh := newObj()
				g.Expect(central.Get(ctx, key(name), fresh)).To(Succeed())
				g.Expect(string(fresh.GetUID())).NotTo(Equal(oldUID))
			}).Should(Succeed())

			By("deleting the old copy, and keeping its label while the finalizer holds it")
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				g.Expect(copied.GetDeletionTimestamp()).NotTo(BeNil())
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				got := newObj()
				g.Expect(pool.Get(ctx, key(name), got)).To(Succeed())
				g.Expect(got.GetUID()).To(Equal(copied.GetUID()))
				g.Expect(got.GetLabels()).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, oldUID))
			}).WithTimeout(3 * time.Second).Should(Succeed())

			By("releasing the old copy, after which the new incarnation is delivered")
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(nil)
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				fresh, got := newObj(), newObj()
				g.Expect(central.Get(ctx, key(name), fresh)).To(Succeed())
				g.Expect(pool.Get(ctx, key(name), got)).To(Succeed())
				g.Expect(got.GetUID()).NotTo(Equal(copied.GetUID()))
				g.Expect(got.GetDeletionTimestamp()).To(BeNil())
				g.Expect(got.GetLabels()).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(fresh.GetUID())))
			}).Should(Succeed())
		},
		Entry("NetworkAttachment", "web.e1.eth0", func() client.Object { return &runtimev1alpha1.NetworkAttachment{} }),
		Entry("VolumeAttachment", "web.e1.root", func() client.Object { return &runtimev1alpha1.VolumeAttachment{} }),
	)

	// A central instance stays until its grants are gone (FinalizerGrants), and
	// they wait for the host, which lets go once the copy is being deleted.
	It("deletes the copy of an instance that central deletes, and reports it until it is gone", func() {
		newMachine("web", servedCell)
		const hold = "broker-test/hold"
		held := func(c client.Client, finalizer string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				inst := &runtimev1alpha1.MachineInstance{}
				g.Expect(c.Get(ctx, key("web.e1"), inst)).To(Succeed())
				inst.Finalizers = append(inst.Finalizers, finalizer)
				g.Expect(c.Update(ctx, inst)).To(Succeed())
			}).Should(Succeed())
		}
		held(pool, hold)
		held(central, hold) // beyond its grants, which nobody keeps here
		original, copied := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), original)).To(Succeed())
		Expect(central.Delete(ctx, original)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
			g.Expect(copied.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())

		By("reporting what its host says of it meanwhile")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
			copied.Status.State = runtimev1alpha1.InstanceStateStopped
			g.Expect(pool.Status().Update(ctx, copied)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), original)).To(Succeed())
			g.Expect(original.Status.State).To(Equal(runtimev1alpha1.InstanceStateStopped))
		}).Should(Succeed())

		By("delivering no other copy once this one is gone")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
			copied.Finalizers = nil
			g.Expect(pool.Update(ctx, copied)).To(Succeed())
		}).Should(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
		Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), original)).To(Succeed())
			original.Finalizers = nil
			g.Expect(central.Update(ctx, original)).To(Succeed())
		}).Should(Succeed())
	})

	DescribeTable("holds a central grant it delivered until its copy is gone from the pool cluster",
		func(name string, newObj func() client.Object) {
			newMachine("web", servedCell)
			original := newObj()
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), newObj())).To(Succeed())
				g.Expect(central.Get(ctx, key(name), original)).To(Succeed())
				g.Expect(original.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerBroker))
			}).Should(Succeed())

			By("holding the copy with a finalizer, as the computelet does while its machine uses it")
			const hold = "broker-test/hold"
			copied := newObj()
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(append(copied.GetFinalizers(), hold))
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())

			By("deleting the central grant, whose copy is deleted and its central original kept")
			Expect(central.Delete(ctx, original)).To(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				g.Expect(copied.GetDeletionTimestamp()).NotTo(BeNil())
			}).Should(Succeed())
			Consistently(func(g Gomega) {
				held := newObj()
				g.Expect(central.Get(ctx, key(name), held)).To(Succeed())
				g.Expect(held.GetUID()).To(Equal(original.GetUID()))
				g.Expect(held.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerBroker))
			}).WithTimeout(3 * time.Second).Should(Succeed())

			By("a broker whose pool cache no longer shows the copy, while the pool cluster still has it")
			blind := &broker.Reconciler{
				Central:       central,
				CentralReader: central,
				Pool:          poolAbsentClient{Client: pool},
				PoolReader:    pool,
				CellName:      servedCell,
			}
			_, err := blind.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
			Expect(err).NotTo(HaveOccurred())
			held := newObj()
			Expect(central.Get(ctx, key(name), held)).To(Succeed())
			Expect(held.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerBroker), "only an uncached read decides that the copy is gone")

			By("letting the copy go, after which the central grant is released")
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(slices.DeleteFunc(copied.GetFinalizers(), func(f string) bool { return f == hold }))
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				got := newObj()
				err := central.Get(ctx, key(name), got)
				if err == nil {
					g.Expect(got.GetUID()).NotTo(Equal(original.GetUID()), "the central grant is still there")
					return
				}
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
			}).Should(Succeed())
		},
		Entry("NetworkAttachment", "web.e1.eth0", func() client.Object { return &runtimev1alpha1.NetworkAttachment{} }),
		Entry("VolumeAttachment", "web.e1.root", func() client.Object { return &runtimev1alpha1.VolumeAttachment{} }),
	)

	It("releases a central grant deleted with propagationPolicy=Orphan, and keeps its orphan finalizer", func() {
		newMachine("web", servedCell)
		original := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
			g.Expect(central.Get(ctx, key("web.e1.eth0"), original)).To(Succeed())
			g.Expect(original.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerBroker))
		}).Should(Succeed())

		Expect(central.Delete(ctx, original, client.PropagationPolicy(metav1.DeletePropagationOrphan))).To(Succeed())
		DeferCleanup(func() {
			// No garbage collector runs here to remove the orphan finalizer.
			got := &runtimev1alpha1.NetworkAttachment{}
			if err := central.Get(ctx, key("web.e1.eth0"), got); err == nil && got.UID == original.UID {
				patch := client.MergeFrom(got.DeepCopy())
				got.Finalizers = nil
				Expect(client.IgnoreNotFound(central.Patch(ctx, got, patch))).To(Succeed())
			}
		})
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(central.Get(ctx, key("web.e1.eth0"), got)).To(Succeed(), "the orphaning deletion ended before its dependents were orphaned")
			g.Expect(got.UID).To(Equal(original.UID))
			g.Expect(got.Finalizers).To(ConsistOf(metav1.FinalizerOrphanDependents), "the broker's hold is released, and only it")
		}).Should(Succeed())
	})

	It("puts no finalizer on a grant it never delivered, so nothing waits for it", func() {
		newMachine("db", otherCell)
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("db.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Spec.CellRef).NotTo(BeNil())
		}).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, key("db.e1.eth0"), na)).To(Succeed())
			g.Expect(na.Finalizers).NotTo(ContainElement(runtimev1alpha1.FinalizerBroker))
		}).WithTimeout(2 * time.Second).Should(Succeed())

		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.NetworkAttachment{}
			err := central.Get(ctx, key("db.e1.eth0"), got)
			if err == nil {
				g.Expect(got.UID).NotTo(Equal(na.UID))
				return
			}
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}).Should(Succeed())
	})

	It("replaces, never re-owns, a labelled grant copy when its instance copy is re-created (the binding invariant)", func() {
		newMachine("web", servedCell)
		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), na).Should(Succeed())
		h1 := bindCopy("web.e1", "h-reown")
		Expect(pool.Get(ctx, key("web.e1"), replica)).To(Succeed())
		label := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: "h-reown"}).WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(h1)})
		Expect(pool.Apply(ctx, label, client.FieldOwner("ectobase-host-binding"), client.ForceOwnership)).To(Succeed())

		By("the instance copy going, and the broker re-creating it under a new UID")
		Expect(pool.Delete(ctx, replica)).To(Succeed())
		fresh := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), fresh)).To(Succeed())
			g.Expect(fresh.UID).NotTo(Equal(replica.UID))
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			copied := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(pool.Get(ctx, key("web.e1.eth0"), copied)).To(Succeed())
			g.Expect(copied.UID).NotTo(Equal(na.UID), "the labelled copy was re-owned, not replaced")
			g.Expect(metav1.GetControllerOf(copied).UID).To(Equal(fresh.UID))
			g.Expect(copied.Labels).NotTo(HaveKey(runtimev1alpha1.LabelHost))
		}).Should(Succeed())
	})

	It("re-creates a copy deleted in the pool cluster", func() {
		newMachine("web", servedCell)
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
		newMachine("web", servedCell)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())

		unreachable := &broker.Reconciler{
			Central:       failingClient{Client: central},
			CentralReader: failingClient{Client: central},
			Pool:          pool,
			PoolReader:    pool,
			CellName:      servedCell,
		}
		_, err := unreachable.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		Expect(err).To(HaveOccurred(), "an unreadable central is an error, never absence")
		Expect(replicaExists("web.e1")).To(BeTrue())

		By("a cache that shows nothing and a central that cannot be read live")
		unconfirmed := &broker.Reconciler{
			Central:       absentClient{Client: central},
			CentralReader: failingClient{Client: central},
			Pool:          pool,
			PoolReader:    pool,
			CellName:      servedCell,
		}
		_, err = unconfirmed.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
		Expect(err).To(HaveOccurred(), "a failed live read is an error, never evidence of deletion")
		Expect(replicaExists("web.e1")).To(BeTrue())
		Expect(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
	})

	// The central cache holds only objects labeled with a served pool, so a
	// live object without that label reads as absent there. Only a live read
	// showing the original gone, or replaced, is evidence for deleting a copy.
	Context("when the central cache does not show a live original", func() {
		It("keeps the copy of an instance whose pool label was removed", func() {
			newMachine("web", servedCell)
			replica := &runtimev1alpha1.MachineInstance{}
			Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())

			inst := &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, key("web.e1"), inst)).To(Succeed())
			unlabeled := inst.DeepCopy()
			delete(unlabeled.Labels, runtimev1alpha1.LabelCell)
			Expect(central.Patch(ctx, unlabeled, client.MergeFrom(inst))).To(Succeed())

			Consistently(replicaUID).WithArguments("web.e1").WithTimeout(3 * time.Second).Should(Equal(replica.UID))
		})

		It("keeps the copy of a grant whose pool label was removed", func() {
			newMachine("web", servedCell)
			Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
			copied := &runtimev1alpha1.NetworkAttachment{}
			Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), copied).Should(Succeed())

			na := &runtimev1alpha1.NetworkAttachment{}
			Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
			unlabeled := na.DeepCopy()
			delete(unlabeled.Labels, runtimev1alpha1.LabelCell)
			Expect(central.Patch(ctx, unlabeled, client.MergeFrom(na))).To(Succeed())

			Consistently(func() types.UID {
				got := &runtimev1alpha1.NetworkAttachment{}
				if err := pool.Get(ctx, key("web.e1.eth0"), got); err != nil {
					return ""
				}
				return got.UID
			}).WithTimeout(3 * time.Second).Should(Equal(copied.UID))
		})

		It("keeps every copy when the broker is started with a cell it does not serve", func() {
			newMachine("web", servedCell)
			replica := &runtimev1alpha1.MachineInstance{}
			Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())
			Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{}).Should(Succeed())

			By("attaching central filtered to a cell nothing is placed on")
			wrong, err := broker.NewCentralCluster(centralCfg, scheme, "cell-z")
			Expect(err).NotTo(HaveOccurred())
			clusterCtx, cancel := context.WithCancel(ctx)
			DeferCleanup(cancel)
			go func() { _ = wrong.Start(clusterCtx) }()
			Expect(wrong.GetCache().WaitForCacheSync(clusterCtx)).To(BeTrue())

			misconfigured := &broker.Reconciler{
				Central:       wrong.GetClient(),
				CentralReader: wrong.GetAPIReader(),
				Pool:          pool,
				PoolReader:    pool,
				CellName:      "cell-z",
			}
			_, err = misconfigured.Reconcile(ctx, ctrl.Request{NamespacedName: key("web.e1")})
			Expect(err).NotTo(HaveOccurred())
			Expect(replicaUID("web.e1")).To(Equal(replica.UID))
			Expect(pool.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})).To(Succeed())
			Expect(pool.Get(ctx, key("web.e1.root"), &runtimev1alpha1.VolumeAttachment{})).To(Succeed())
		})
	})

	It("reflects the pool copy's host, state and conditions onto the central instance", func() {
		m := newMachine("web", servedCell)
		replica := &runtimev1alpha1.MachineInstance{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1"), replica).Should(Succeed())

		By("reporting on the pool copy, as the host scheduler and the computelet would")
		condition := func(t, reason string) *metav1ac.ConditionApplyConfiguration {
			return metav1ac.Condition().WithType(t).WithStatus(metav1.ConditionTrue).WithReason(reason).WithMessage(reason).
				WithObservedGeneration(replica.Generation).WithLastTransitionTime(metav1.Now())
		}
		report := runtimeac.MachineInstance("web.e1", ns.Name).
			WithUID(replica.UID).
			WithStatus(runtimeac.MachineInstanceStatus().
				WithHost("host-1").
				WithState(runtimev1alpha1.InstanceStateRunning).
				WithConditions(
					condition(runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonHostScheduled),
					condition(runtimev1alpha1.ConditionReady, runtimev1alpha1.ReasonReady)))
		Expect(pool.Status().Apply(ctx, report, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())

		centralInst := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			g.Expect(centralInst.Status.Host).To(Equal("host-1"))
			g.Expect(centralInst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
			for _, t := range []string{runtimev1alpha1.ConditionDelivered, runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ConditionReady} {
				c := meta.FindStatusCondition(centralInst.Status.Conditions, t)
				g.Expect(c).NotTo(BeNil(), t)
				g.Expect(c.Status).To(Equal(metav1.ConditionTrue), t)
				g.Expect(c.ObservedGeneration).To(Equal(centralInst.Generation), t)
			}
		}).Should(Succeed())

		By("writing nothing more while nothing changes")
		Consistently(func() string {
			got := &runtimev1alpha1.MachineInstance{}
			if err := central.Get(ctx, key("web.e1"), got); err != nil {
				return ""
			}
			return got.ResourceVersion
		}).WithTimeout(2 * time.Second).Should(Equal(centralInst.ResourceVersion))

		By("changing the spec: the copy's Ready is now stale, and central keeps its last reflection")
		reflectedAt := centralInst.Generation
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = computev1alpha1.PowerOff
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			g.Expect(centralInst.Generation).To(BeNumerically(">", reflectedAt))
			delivered := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)
			g.Expect(delivered.ObservedGeneration).To(Equal(centralInst.Generation))
			ready := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionReady)
			g.Expect(ready).NotTo(BeNil())
			g.Expect(ready.ObservedGeneration).To(Equal(reflectedAt), "a stale copy condition is not reported as observed")
		}).Should(Succeed())
	})
	It("reflects a network grant copy's binding onto the central grant", func() {
		newMachine("web", servedCell)
		copied := &runtimev1alpha1.NetworkAttachment{}
		Eventually(pool.Get).WithArguments(ctx, key("web.e1.eth0"), copied).Should(Succeed())

		bind := func(node string) {
			obj := runtimeac.NetworkAttachment(copied.Name, copied.Namespace).WithUID(copied.UID).
				WithStatus(runtimeac.NetworkAttachmentStatus().WithBinding(runtimeac.NetworkBinding().
					WithData([]byte(node)...).WithEpoch(1)))
			Expect(pool.Status().Apply(ctx, obj, client.FieldOwner("ectobase-computelet"), client.ForceOwnership)).To(Succeed())
		}
		reflected := func(node string) {
			Eventually(func(g Gomega) {
				na := &runtimev1alpha1.NetworkAttachment{}
				g.Expect(central.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
				g.Expect(na.Status.Binding).To(Equal(&runtimev1alpha1.NetworkBinding{Data: []byte(node), Epoch: 1}))
				g.Expect(na.ManagedFields).To(ContainElement(SatisfyAll(
					HaveField("Manager", broker.FieldManager),
					HaveField("Subresource", "status"),
				)))
				g.Expect(na.Status.Phase).To(Equal(runtimev1alpha1.GrantPhaseReady), "the provider's status stays")
			}).Should(Succeed())
		}
		bind("vtep-1")
		reflected("vtep-1")
		By("a binding that changes is reflected too: the provider decides what it means")
		bind("vtep-2")
		reflected("vtep-2")
	})
})

// absentClient stands in for a central cache that does not show any object.
type absentClient struct{ client.Client }

func (absentClient) Get(_ context.Context, key client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return apierrors.NewNotFound(runtimev1alpha1.Resource("machineinstances"), key.Name)
}

// failingClient stands in for a central that cannot be reached: every read fails.
type failingClient struct{ client.Client }

var errUnreachable = apierrors.NewServiceUnavailable("central unreachable")

func (failingClient) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errUnreachable
}

func (failingClient) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errUnreachable
}

// poolAbsentClient stands in for a pool cache that shows no grant copy.
type poolAbsentClient struct{ client.Client }

func (c poolAbsentClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *runtimev1alpha1.NetworkAttachment, *runtimev1alpha1.VolumeAttachment:
		return apierrors.NewNotFound(runtimev1alpha1.Resource("grants"), key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c poolAbsentClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	switch list.(type) {
	case *runtimev1alpha1.NetworkAttachmentList, *runtimev1alpha1.VolumeAttachmentList:
		return nil
	}
	return c.Client.List(ctx, list, opts...)
}
