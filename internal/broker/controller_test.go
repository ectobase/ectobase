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
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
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

	newMachine := func(name, onCell string) *computev1alpha1.Machine {
		GinkgoHelper()
		return createMachine(ctx, ns.Name, name, onCell)
	}

	replicaExists := func(name string) bool {
		return pool.Get(ctx, key(name), &runtimev1alpha1.MachineInstance{}) == nil
	}

	// bindCopy binds the instance copy name to a new Host of that name, as the host
	// scheduler does. Each spec binds to a host of its own: a deleted Host's record is
	// retired by the cell scheduler, which this suite does not run.
	bindCopy := func(name, host string) {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: host},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		Expect(pool.Create(ctx, h)).To(Succeed())
		DeferCleanup(func(ctx context.Context) error { return client.IgnoreNotFound(pool.Delete(ctx, h)) })
		replica := &runtimev1alpha1.MachineInstance{}
		Expect(pool.Get(ctx, key(name), replica)).To(Succeed())
		Expect(testenv.Bind(ctx, pool, replica, host)).To(Succeed())
	}

	// replicaUID returns the UID of the instance's copy, or "" if there is none.
	replicaUID := func(name string) types.UID {
		replica := &runtimev1alpha1.MachineInstance{}
		if err := pool.Get(ctx, key(name), replica); err != nil {
			return ""
		}
		return replica.UID
	}

	// active waits until the cell was told that the assignment's copy name is Active: it
	// has the copy of every grant then.
	active := func(name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		copied := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
			g.Expect(copied.DeletionTimestamp).To(BeNil())
			g.Expect(copied.Status.Delegation).NotTo(BeNil())
			g.Expect(copied.Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}).Should(Succeed())
		return copied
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

	It("delivers a placed assignment whose grants are Ready, and says Active once the cell has them", func() {
		newMachine("web", servedCell)
		replica := active("web.e1")
		centralInst := &runtimev1alpha1.MachineInstance{}
		Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
		Expect(replica.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(centralInst.UID)))
		Expect(replica.Spec.CellRef.Name).To(Equal(servedCell))
		Expect(replica.Spec.Delegation).To(Equal(centralInst.Spec.Delegation))
		Expect(replica.Status.Delegation.Subjects).To(BeNil(), "central's record stays in central")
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
		Expect(va.Labels).To(HaveKeyWithValue(storagev1alpha1.LabelVolumePool, volumePool))
		Expect(va.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerBroker), "the volumeprovider's finalizer stays in central; the broker holds the copy")

		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			c := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(c.ObservedGeneration).To(Equal(centralInst.Generation))
		}).Should(Succeed())
	})

	// B-frozen (cell allocation and fencing design §4.16, N5): central
	// changing the class of a place that is bound is a delivery the cell refuses. The
	// broker reports it (DeliveryHealthy on the CellIdentity), counts it,
	// backs the copy off, and goes on reflecting its status; the copy's
	// deletion is never held back.
	It("reports, counts and backs off a delivery the cell refuses for a bound copy's frozen fields, and still reflects and deletes it", func() {
		createPlace(ctx, ns.Name)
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

	It("deletes the copies once central is through with an assignment", func() {
		m := newMachine("web", servedCell)
		active("web.e1")
		Expect(central.Delete(ctx, m)).To(Succeed())
		endAssignment(ctx, key("web.e1"))
		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
		for name, obj := range map[string]client.Object{"web.e1.eth0": &runtimev1alpha1.NetworkAttachment{}, "web.e1.root": &runtimev1alpha1.VolumeAttachment{}} {
			Eventually(pool.Get).WithArguments(ctx, key(name), obj).Should(Satisfy(apierrors.IsNotFound))
			Eventually(central.Get).WithArguments(ctx, key(name), obj).Should(Satisfy(apierrors.IsNotFound), "the broker still holds central's grant")
		}
	})

	// Central is authoritative: a copy without its original is retired, also
	// when central was restored from an older backup, which the broker cannot
	// tell and does not try to (docs/operations.md, "Restoring central's
	// database"). This shows that the copy goes, and that it stays until the cell let go
	// of it, not that the cell stopped the VM.
	It("retires the copy of an assignment that central does not know, as after a restore from an older backup", func() {
		m := newMachine("web", servedCell)
		copied := active("web.e1")
		By("the cell holding it, and recording that it runs its first execution")
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
			copied.Finalizers = append(copied.Finalizers, runtimev1alpha1.FinalizerDelegation)
			g.Expect(pool.Update(ctx, copied)).To(Succeed())
			copied.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2}
			g.Expect(pool.Status().Update(ctx, copied)).To(Succeed())
		}).Should(Succeed())

		Expect(central.Delete(ctx, m)).To(Succeed())
		endAssignment(ctx, key("web.e1"))
		Eventually(central.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		Eventually(func(g Gomega) {
			g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
			g.Expect(copied.DeletionTimestamp).NotTo(BeNil())
		}).Should(Succeed())
		Expect(copied.Status.Execution).NotTo(BeNil(), "the cell's record is not central's")

		By("the cell letting go")
		copied.Finalizers = nil
		Expect(pool.Update(ctx, copied)).To(Succeed())
		Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
	})

	It("replaces the copy of an earlier incarnation", func() {
		old := createPlace(ctx, ns.Name)
		Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue())
		Expect(central.Delete(ctx, old)).To(Succeed())
		Eventually(central.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		fresh := createPlace(ctx, ns.Name)
		Eventually(func(g Gomega) {
			replica := &runtimev1alpha1.MachineInstance{}
			g.Expect(pool.Get(ctx, key("web.e1"), replica)).To(Succeed())
			g.Expect(replica.Labels).To(HaveKeyWithValue(runtimev1alpha1.LabelCentralUID, string(fresh.UID)))
		}).WithTimeout(30 * time.Second).Should(Succeed())
	})

	DescribeTable("never adopts the held copy of a grant's earlier incarnation, and delivers the new one once it is gone",
		func(name string, newObj func() client.Object) {
			newMachine("web", servedCell)
			active("web.e1")
			copied := newObj()
			Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
			oldUID := copied.GetLabels()[runtimev1alpha1.LabelCentralUID]
			Expect(oldUID).NotTo(BeEmpty())

			By("holding the copy with a finalizer, as the computelet does")
			const hold = "broker-test/hold"
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(append(copied.GetFinalizers(), hold))
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())

			By("central ending the assignment, and dropping the broker's hold in the cell's place, as after a Fence of a lost cell")
			original := newObj()
			Expect(central.Get(ctx, key(name), original)).To(Succeed())
			endAssignment(ctx, key("web.e1"))
			letGo(ctx, original, runtimev1alpha1.FinalizerDelegation, runtimev1alpha1.FinalizerBroker)
			By("the Machine getting an assignment and grants of the same names")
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
				asg := &runtimev1alpha1.MachineInstance{}
				if err := pool.Get(ctx, key("web.e1"), asg); err == nil && asg.DeletionTimestamp.IsZero() {
					g.Expect(asg.Status.Delegation).To(BeNil(), "the cell may start without the copy of every grant")
				}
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
			active("web.e1")
		},
		Entry("NetworkAttachment", "web.e1.eth0", func() client.Object { return &runtimev1alpha1.NetworkAttachment{} }),
		Entry("VolumeAttachment", "web.e1.root", func() client.Object { return &runtimev1alpha1.VolumeAttachment{} }),
	)

	// A copy goes as soon as central deletes its original, which is held until the copy is
	// gone: an assignment by its record, a place by the grants of its epoch.
	DescribeTable("deletes the copy of an instance that central deletes, and reports it until it is gone",
		func(create func(), say func(copied *runtimev1alpha1.MachineInstance), said OmegaMatcher) {
			create()
			const hold = "broker-test/hold"
			held := func(c client.Client) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					inst := &runtimev1alpha1.MachineInstance{}
					g.Expect(c.Get(ctx, key("web.e1"), inst)).To(Succeed())
					inst.Finalizers = append(inst.Finalizers, hold)
					g.Expect(c.Update(ctx, inst)).To(Succeed())
				}).Should(Succeed())
			}
			held(pool)
			held(central)
			original, copied := &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.MachineInstance{}
			Expect(central.Get(ctx, key("web.e1"), original)).To(Succeed())
			Expect(central.Delete(ctx, original)).To(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
				g.Expect(copied.DeletionTimestamp).NotTo(BeNil())
			}).Should(Succeed())

			By("reporting what the cell says of it meanwhile")
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
				say(copied)
				g.Expect(pool.Status().Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())
			Eventually(func(g Gomega) {
				g.Expect(central.Get(ctx, key("web.e1"), original)).To(Succeed())
				g.Expect(original).To(said)
			}).Should(Succeed())

			By("delivering no other copy once this one is gone")
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key("web.e1"), copied)).To(Succeed())
				copied.Finalizers = nil
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())
			Eventually(replicaExists).WithArguments("web.e1").Should(BeFalse())
			Consistently(replicaExists).WithArguments("web.e1").WithTimeout(2 * time.Second).Should(BeFalse())
			letGo(ctx, original, hold)
		},
		Entry("an assignment", func() {
			newMachine("web", servedCell)
			Eventually(func(g Gomega) { // no epoch starts once the assignment is being deleted
				copied := active("web.e1")
				copied.Finalizers = append(copied.Finalizers, runtimev1alpha1.FinalizerDelegation) // the cell holds it before its record
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
				copied.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 2}
				g.Expect(pool.Status().Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())
		}, func(copied *runtimev1alpha1.MachineInstance) {
			copied.Status.Execution.HostRef = &runtimev1alpha1.HostReference{Name: "host-1", UID: "host-uid", Generation: "x"}
		}, HaveField("Status.Execution", And(HaveField("Epoch", int64(2)), HaveField("HostRef", HaveField("Name", "host-1"))))),
		Entry("a place", func() { createPlace(ctx, ns.Name); Eventually(replicaExists).WithArguments("web.e1").Should(BeTrue()) },
			func(copied *runtimev1alpha1.MachineInstance) { copied.Status.Host = "host-1" }, HaveField("Status.Host", "host-1")),
	)

	DescribeTable("holds a central grant it delivered until its copy is gone from the pool cluster",
		func(name string, newObj func() client.Object) {
			newMachine("web", servedCell)
			active("web.e1")
			original := newObj()
			Expect(central.Get(ctx, key(name), original)).To(Succeed())
			Expect(original.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerBroker))

			By("holding the copy with a finalizer")
			const hold = "broker-test/hold"
			copied := newObj()
			Eventually(func(g Gomega) {
				g.Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
				copied.SetFinalizers(append(copied.GetFinalizers(), hold))
				g.Expect(pool.Update(ctx, copied)).To(Succeed())
			}).Should(Succeed())

			By("central ending the assignment: the copy is deleted, and its central original kept")
			endAssignment(ctx, key("web.e1"))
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
		active("web.e1")
		original := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, key("web.e1.eth0"), original)).To(Succeed())
		others := slices.DeleteFunc(slices.Clone(original.Finalizers), func(f string) bool { return f == runtimev1alpha1.FinalizerBroker })
		Expect(others).NotTo(HaveLen(len(original.Finalizers)))
		endDelegation(ctx, key("web.e1"))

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
			g.Expect(got.Finalizers).To(ConsistOf(append(others, metav1.FinalizerOrphanDependents)), "the broker's hold is released, and only it")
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

		uid := na.UID
		letGo(ctx, na, runtimev1alpha1.FinalizerDelegation)
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.NetworkAttachment{}
			err := central.Get(ctx, key("db.e1.eth0"), got)
			if err == nil {
				g.Expect(got.UID).NotTo(Equal(uid))
				return
			}
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())
		}).Should(Succeed())
	})

	It("delivers a copy again that was deleted in the cell alone, and replaces, never re-owns, the copies of its grants", func() {
		newMachine("web", servedCell)
		replica := active("web.e1")
		was := map[string]client.Object{"web.e1.eth0": &runtimev1alpha1.NetworkAttachment{}, "web.e1.root": &runtimev1alpha1.VolumeAttachment{}}
		for name, obj := range was {
			Expect(pool.Get(ctx, key(name), obj)).To(Succeed())
		}
		Expect(pool.Delete(ctx, replica)).To(Succeed())
		Eventually(replicaUID).WithArguments("web.e1").ShouldNot(BeElementOf(types.UID(""), replica.UID))
		fresh := active("web.e1")
		for name, old := range was {
			copied := old.DeepCopyObject().(client.Object)
			Expect(pool.Get(ctx, key(name), copied)).To(Succeed())
			Expect(copied.GetUID()).NotTo(Equal(old.GetUID()), "the copy was re-owned, not replaced")
			Expect(metav1.GetControllerOf(copied).UID).To(Equal(fresh.UID))
		}
	})

	It("keeps copies while central cannot be read", func() {
		newMachine("web", servedCell)
		active("web.e1")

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
			active("web.e1")
			copied := &runtimev1alpha1.NetworkAttachment{}
			Expect(pool.Get(ctx, key("web.e1.eth0"), copied)).To(Succeed())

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
			replica := active("web.e1")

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

	// Of an assignment the broker reports its execution's: test/cell and test/envtest.
	It("reflects the host, state and conditions of a place's copy onto the central instance", func() {
		m := createPlace(ctx, ns.Name)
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
					condition(runtimev1alpha1.ConditionHostScheduled, runtimev1alpha1.ReasonHostScheduled)))
		Expect(pool.Status().Apply(ctx, report, client.FieldOwner("test-computelet"), client.ForceOwnership)).To(Succeed())

		centralInst := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			g.Expect(centralInst.Status.Host).To(Equal("host-1"))
			g.Expect(centralInst.Status.State).To(Equal(runtimev1alpha1.InstanceStateRunning))
			for _, t := range []string{runtimev1alpha1.ConditionDelivered, runtimev1alpha1.ConditionHostScheduled} {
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

		By("changing the spec: the copy's HostScheduled is now stale, and central keeps its last reflection")
		reflectedAt := centralInst.Generation
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = runtimev1alpha1.PowerOff
			g.Expect(central.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, key("web.e1"), centralInst)).To(Succeed())
			g.Expect(centralInst.Generation).To(BeNumerically(">", reflectedAt))
			delivered := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionDelivered)
			g.Expect(delivered.ObservedGeneration).To(Equal(centralInst.Generation))
			scheduled := meta.FindStatusCondition(centralInst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(scheduled).NotTo(BeNil())
			g.Expect(scheduled.ObservedGeneration).To(Equal(reflectedAt), "a stale copy condition is not reported as observed")
		}).Should(Succeed())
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
