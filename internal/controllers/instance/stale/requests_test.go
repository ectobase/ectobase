// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/index"
	"github.com/ectobase/ectobase/internal/index/indextest"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// heldBack reads what the apiserver had when it was made, as informers that got no
// event since. It writes to the apiserver.
type heldBack struct {
	client.Client
	then client.Client
}

func (c heldBack) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.then.Get(ctx, key, obj, opts...)
}

func (c heldBack) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.then.List(ctx, list, opts...)
}

// holdBack makes a heldBack of the namespace and of what has none.
func holdBack(ctx context.Context, namespace string) client.Client {
	GinkgoHelper()
	b := fake.NewClientBuilder().WithScheme(k8sClient.Scheme())
	for _, list := range []client.ObjectList{
		&computev1alpha1.MachineList{}, &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{},
		&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.FenceList{}, &storagev1alpha1.VolumeList{},
		&computev1alpha1.MachineClassList{}, &networkingv1alpha1.NetworkAttachmentClassList{}, &networkingv1alpha1.NetworkPluginList{},
		&storagev1alpha1.VolumePoolList{}, &computev1alpha1.ComputeCellList{}, &coordinationv1.LeaseList{},
	} {
		Expect(k8sClient.List(ctx, list)).To(Succeed())
		Expect(meta.EachListItem(list, func(o runtime.Object) error {
			switch o.(client.Object).GetNamespace() {
			case "", namespace, runtimev1alpha1.DefaultProviderLeaseNamespace:
				b.WithObjects(o.(client.Object))
			}
			return nil
		})).To(Succeed())
	}
	return heldBack{Client: k8sClient, then: b.Build()}
}

// indexed is cache, with the indexes that a pass lists by.
func indexed(cache client.Client) client.Client {
	return indextest.Client(cache, index.Machine, index.MachineUID, index.Provider, index.VolumeHolder)
}

// asked is what a pass asked the apiserver for: its reads past the cache, and its writes.
// late are the patches of a status that met a change.
type asked struct{ reads, writes, late []string }

func kindOf(obj any) string {
	return strings.TrimSuffix(reflect.TypeOf(obj).Elem().Name(), "ApplyConfiguration")
}

// during is what goes on meanwhile: before each apply of the pass and each patch of a
// status, and after each of its reads of one object past the cache, the nth of its kind.
type during struct {
	apply func(obj runtime.ApplyConfiguration)
	patch func(obj client.Object)
	read  func(kind string, n int)
}

// pass is one of web's, on cache.
func pass(ctx context.Context, namespace string, cache client.Client, meanwhile during) (asked, ctrl.Result, error) {
	var a asked
	var mu sync.Mutex
	seen := map[string]int{}
	reader := interceptor.NewClient(watchless{k8sClient}, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			kind := kindOf(obj)
			mu.Lock()
			a.reads = append(a.reads, kind)
			mu.Unlock()
			err := c.Get(ctx, key, obj, opts...)
			mu.Lock()
			defer mu.Unlock()
			if seen[kind]++; meanwhile.read != nil {
				meanwhile.read(kind, seen[kind])
			}
			return err
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			mu.Lock()
			a.reads = append(a.reads, kindOf(list))
			mu.Unlock()
			return c.List(ctx, list, opts...)
		},
	})
	writer := interceptor.NewClient(watchless{indexed(cache)}, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			a.writes = append(a.writes, kindOf(obj))
			if meanwhile.apply != nil {
				meanwhile.apply(obj)
			}
			return c.Apply(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			a.writes = append(a.writes, "delete "+kindOf(obj))
			return c.Delete(ctx, obj, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
			a.writes = append(a.writes, kindOf(obj)+"/"+sub)
			return c.SubResource(sub).Apply(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			a.writes = append(a.writes, kindOf(obj)+"/"+sub)
			if meanwhile.patch != nil {
				meanwhile.patch(obj)
			}
			kind := kindOf(obj)
			err := c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			if apierrors.IsConflict(err) {
				a.late = append(a.late, kind)
			}
			return err
		},
	})
	res, err := (&instance.Reconciler{Client: writer, APIReader: reader}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: "web"}})
	return a, res, err
}

var _ = Describe("a pass of the instance controller", func() {
	ctx := context.Background()
	var ns, pool, plugin string
	var m *computev1alpha1.Machine
	var d *testenv.Delegates

	const w = int64(runtimev1alpha1.DelegatedEpochs)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns, Name: name} }
	newVolume := func(name string) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}})).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
	}
	volume := func(name string) computev1alpha1.MachineVolume {
		return computev1alpha1.MachineVolume{Name: name, VolumeRef: computev1alpha1.LocalObjectReference{Name: name}}
	}
	counter := func(name string) int64 {
		GinkgoHelper()
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol.Status.AttachmentEpoch
	}
	setCounter := func(name string, epoch int64) {
		GinkgoHelper()
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns).WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(epoch)),
			client.FieldOwner(instance.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	machine := func(name string, volumes ...computev1alpha1.MachineVolume) *computev1alpha1.Machine {
		GinkgoHelper()
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: plugin}}},
			Volumes:         volumes,
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		return m
	}
	change := func(mutate func()) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			mutate()
			g.Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}).Should(Succeed())
	}
	// grants are those that stand, and those being deleted, of every Machine.
	grants := func() []client.Object {
		GinkgoHelper()
		nets, vols := &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}
		Expect(k8sClient.List(ctx, nets, client.InNamespace(ns))).To(Succeed())
		Expect(k8sClient.List(ctx, vols, client.InNamespace(ns))).To(Succeed())
		var out []client.Object
		for i := range nets.Items {
			out = append(out, &nets.Items[i])
		}
		for i := range vols.Items {
			out = append(out, &vols.Items[i])
		}
		return out
	}
	grantOf := func(name string) (*runtimev1alpha1.VolumeAttachment, error) {
		va := &runtimev1alpha1.VolumeAttachment{}
		return va, k8sClient.Get(ctx, key(name), va)
	}
	instanceOf := func(name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		a := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), a)).To(Succeed())
		return a
	}
	assignment := func() *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		return instanceOf("web.e1")
	}
	// settle runs a pass on a cache that is current.
	settle := func() {
		GinkgoHelper()
		_, _, err := pass(ctx, ns, k8sClient, during{})
		Expect(err).NotTo(HaveOccurred())
	}
	// advance is the lifecycle controller's part: the next epoch, with its range.
	advance := func(epoch int64) {
		GinkgoHelper()
		Expect(k8sClient.Status().Apply(ctx, computeac.Machine("web", ns).WithUID(m.UID).
			WithStatus(computeac.MachineStatus().WithEpoch(epoch).WithDelegatedUpToEpoch(epoch+w)),
			client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
	}
	attempt := func(mode computev1alpha1.MigrationMode, phase computev1alpha1.MigrationPhase) {
		GinkgoHelper()
		st := computeac.MachineMigrationStatus().WithTargetEpoch(2 + w).WithLastAttemptEpoch(3 + 2*w).WithSourceEpoch(1).
			WithPhase(phase).WithMode(mode).WithTrigger(computev1alpha1.MigrationTriggerManual)
		if mode == computev1alpha1.MigrationModeLive {
			st.WithAttemptID("attempt-1")
		}
		Expect(k8sClient.Status().Apply(ctx, computeac.Machine("web", ns).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithMigration(st)),
			client.FieldOwner(lifecycle.MigrationFieldManager), client.ForceOwnership)).To(Succeed())
	}
	reports := func(name string, status *runtimeac.MachineInstanceStatusApplyConfiguration) {
		GinkgoHelper()
		Expect(k8sClient.Status().Apply(ctx, runtimeac.MachineInstance(name, ns).WithStatus(status),
			client.FieldOwner("test-cell-agent"), client.ForceOwnership)).To(Succeed())
	}
	inCell := func(name, cell string) {
		GinkgoHelper()
		Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(name, ns).WithSpec(runtimeac.MachineInstanceSpec().
			WithCellRef(runtimeac.CellObjectReference().WithName(cell).WithUID(types.UID("uid-"+cell)))),
			client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	}
	// forced takes o away, whoever holds it.
	forced := func(o client.Object) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
			o.SetFinalizers(nil)
			g.Expect(k8sClient.Update(ctx, o)).To(Succeed())
		}).Should(Succeed())
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, o))).To(Succeed())
	}

	BeforeEach(func() {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-held-"}}
		Expect(k8sClient.Create(ctx, n)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, n)
		ns = n.Name
		pool, plugin = "pool-"+ns, "net-"+ns
		d = testenv.StartDelegates(ctx, k8sClient, testenv.CentralConfig(), "delegates-"+ns)
		d.Pool(ctx, pool)
		d.Plugin(ctx, plugin)
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "small"},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}))).To(Succeed())
		newVolume("root")
		newVolume("data")
		m = machine("web", volume("root"))
		for _, lease := range []string{runtimev1alpha1.VolumeProviderLeaseName(pool), runtimev1alpha1.ProviderLeaseName(plugin)} {
			Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: lease},
				&coordinationv1.Lease{}).Should(Succeed())
		}
	})

	It("requeues, and leaves the epoch to its owner, when the Machine moved on since it was read", func() {
		// It is held already, so that only the write of its first epoch is left.
		change(func() { m.Finalizers = append(m.Finalizers, instance.FinalizerRelease) })
		_, res, err := pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
			if kind == "NetworkPlugin" && n == 1 {
				advance(2 + w)
			}
		}})
		Expect(err).NotTo(HaveOccurred(), "a conflict on the first epoch is a requeue, not an error")
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
		Expect(m.Status.Epoch).To(Equal(2 + w))
		var owners []string
		for _, f := range m.ManagedFields {
			if f.FieldsV1 != nil && strings.Contains(f.FieldsV1.GetRawString(), `"f:epoch"`) {
				owners = append(owners, f.Manager)
			}
		}
		Expect(owners).To(Equal([]string{lifecycle.FieldManager}), "the epoch's only owner is the lifecycle controller")
		Expect(grants()).To(BeEmpty())
	})

	Describe("of a Machine that is delegated", func() {
		BeforeEach(func() {
			settle()
			Expect(grants()).To(HaveLen(2))
			Eventually(func(g Gomega) { // every backend has them
				for _, o := range grants() {
					g.Expect(meta.IsStatusConditionTrue(instance.GrantConditions(o), runtimev1alpha1.ConditionDelegated)).To(BeTrue(), o.GetName())
				}
			}).Should(Succeed())
		})
		activate := func() {
			GinkgoHelper()
			settle()
			settle() // and shows it
			Expect(instance.DelegationPhaseOf(assignment())).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}
		// record is the lifecycle controller's part.
		record := func(change func(*runtimev1alpha1.InstanceDelegationStatus)) {
			GinkgoHelper()
			records := instance.Records{Client: indexed(k8sClient), Reader: k8sClient, Owner: client.FieldOwner(instance.FieldManager)}
			Eventually(func() error { return records.Update(ctx, assignment(), change) }).Should(Succeed())
		}
		revoke := func() {
			GinkgoHelper()
			record(func(s *runtimev1alpha1.InstanceDelegationStatus) {
				s.Phase, s.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
			})
		}
		over := func() {
			GinkgoHelper()
			revoke()
			record(func(s *runtimev1alpha1.InstanceDelegationStatus) {
				s.Phase, s.Subjects = runtimev1alpha1.DelegationPhaseRevoked, nil
			})
		}
		// says is what the network says of its delegation.
		says := func(status metav1.ConditionStatus) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				na := &runtimev1alpha1.NetworkAttachment{}
				g.Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
				meta.SetStatusCondition(&na.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: status, Reason: "Told"})
				g.Expect(k8sClient.Status().Update(ctx, na)).To(Succeed())
			}).Should(Succeed())
		}
		// namesData adds the volume data to the Machine.
		namesData := func() {
			GinkgoHelper()
			change(func() { m.Spec.Volumes = append(m.Spec.Volumes, volume("data")) })
		}
		volumesReady := func() *metav1.Condition {
			GinkgoHelper()
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionVolumesReady)
			Expect(c).NotTo(BeNil())
			return c
		}

		It("reads its grants once, by name and before the assignment, and writes nothing, once all of it is there", func() {
			activate()
			a, res, err := pass(ctx, ns, k8sClient, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			Expect(a.writes).To(BeEmpty())
			Expect(a.reads).To(Equal([]string{"Volume", "NetworkAttachment", "NetworkAttachment", "VolumeAttachment", "MachineInstance"}))
		})

		It("lists its grants, before the assignment, if an entry has none by the names that it knows", func() {
			activate()
			before := holdBack(ctx, ns)
			namesData()
			settle()
			// The cache shows neither the volume in the spec, nor its attachment.
			a, _, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			lists := slices.Index(a.reads, "VolumeAttachmentList")
			Expect(lists).To(BeNumerically(">", 0))
			Expect(a.reads[lists:]).To(ContainElement("MachineInstance"))
			for _, g := range grants() {
				Expect(g.GetName()).To(BeElementOf("web.e1.eth0", "web.e1.root", "web.e1.data"), "none is made only to release what has one")
			}
		})

		It("keeps the assignment's finalizer, which the apiserver lets nobody take while there is a record", func() {
			activate()
			a := assignment()
			a.Finalizers = nil
			Expect(k8sClient.Update(ctx, a)).To(Satisfy(apierrors.IsInvalid))
			Expect(assignment().Finalizers).To(ContainElement(runtimev1alpha1.FinalizerDelegation))
		})

		It("goes Active on what every backend says after its last write", func() {
			// The pass has a label to restore. Meanwhile the network ends its delegation.
			va := &runtimev1alpha1.VolumeAttachment{}
			Eventually(func(g Gomega) {
				g.Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
				delete(va.Labels, runtimev1alpha1.LabelMachine)
				g.Expect(k8sClient.Update(ctx, va)).To(Succeed())
			}).Should(Succeed())
			ended := false
			_, _, err := pass(ctx, ns, k8sClient, during{apply: func(obj runtime.ApplyConfiguration) {
				if _, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); !ok || ended {
					return
				}
				says(metav1.ConditionFalse)
				ended = true
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(ended).To(BeTrue(), "the pass applied no volume grant")
			Expect(instance.DelegationPhaseOf(assignment())).To(Equal(runtimev1alpha1.DelegationPhasePreparing))
			says(metav1.ConditionTrue)
			activate()
		})

		It("takes a volume's range once, and from the Volume as the apiserver has it, though the cache shows neither", func() {
			activate()
			namesData()
			before := holdBack(ctx, ns)
			setCounter("data", 3)
			for range 2 {
				_, _, err := pass(ctx, ns, before, during{})
				Expect(err).NotTo(HaveOccurred())
				va, err := grantOf("web.e1.data")
				Expect(err).NotTo(HaveOccurred())
				Expect(va.Spec.Epoch).To(Equal(int64(4)))
				Expect(counter("data")).To(Equal(4 + w))
				Expect(grants()).To(HaveLen(3))
			}
		})

		dbPass := func(cache client.Client) {
			GinkgoHelper()
			_, err := (&instance.Reconciler{Client: indexed(cache), APIReader: k8sClient}).Reconcile(ctx, ctrl.Request{NamespacedName: key("db")})
			Expect(err).NotTo(HaveOccurred())
		}

		It("finds the holder of a Volume past a cache that does not show its attachment", func() {
			activate()
			namesData()
			before := holdBack(ctx, ns)
			machine("db", volume("data"))
			dbPass(k8sClient)
			_, err := grantOf("db.e1.data")
			Expect(err).NotTo(HaveOccurred())
			_, _, err = pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			_, err = grantOf("web.e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(counter("data")).To(Equal(1 + w))
			c := volumesReady()
			Expect(c.Reason).To(Equal(computev1alpha1.ReasonVolumeInUse))
			Expect(c.Message).To(ContainSubstring("Machine db"))
		})

		holder := func() *storagev1alpha1.VolumeHolder {
			GinkgoHelper()
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
			return vol.Status.Holder
		}

		holdRelease := func() {
			d.Hold(func(step testenv.DelegateStep, _ client.Object) bool { return step == testenv.StepRelease })
		}

		It("reads the grants once while the provider still holds a disk being released", func() {
			activate()
			namesData()
			settle()
			holdRelease()
			change(func() { m.Spec.Volumes = m.Spec.Volumes[:1] })
			before := holdBack(ctx, ns)
			grantsThenAssignment := []string{"NetworkAttachment", "VolumeAttachment", "VolumeAttachment", "MachineInstance"}
			once := slices.Concat([]string{"Volume", "NetworkAttachment"}, grantsThenAssignment)
			twice := slices.Concat(once, grantsThenAssignment)

			By("reading again after the first delete")
			a, _, err := pass(ctx, ns, k8sClient, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(a.writes).To(ContainElement("delete VolumeAttachment"))
			Expect(a.reads).To(Equal(twice))
			va, err := grantOf("web.e1.data")
			Expect(err).NotTo(HaveOccurred())
			Expect(va.DeletionTimestamp).NotTo(BeNil())
			Expect(va.Finalizers).To(ContainElement(storagev1alpha1.FinalizerVolumeProvider))
			Expect(assignment().Spec.Volumes).To(HaveLen(1))

			By("reconciling again before the cache shows the deletion")
			a, _, err = pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(a.reads).To(Equal(once))
			Expect(instance.RecordOf(assignment())).To(HaveLen(3))
			Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}))
			Expect(counter("data")).To(Equal(1 + w))

			By("reading again after a write to the assignment")
			change(func() { m.Spec.Power = computev1alpha1.PowerOff })
			a, _, err = pass(ctx, ns, k8sClient, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(a.writes).To(ContainElement("MachineInstance"))
			Expect(a.reads).To(Equal(twice))

			By("finishing the release once the provider lets go")
			d.Hold(nil)
			Eventually(func(g Gomega) {
				va, err := grantOf("web.e1.data")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(instance.Released(va)).To(BeTrue())
			}).Should(Succeed())
			settle()
			Expect(instance.RecordOf(assignment())).To(HaveLen(2))
			settle()
			Expect(holder()).To(BeNil())
		})

		It("keeps the order of reported outages while a disk is being released", func() {
			activate()
			namesData()
			settle()
			holdRelease()
			for _, name := range []string{"root", "data"} {
				Eventually(func(g Gomega) {
					va, err := grantOf("web.e1." + name)
					g.Expect(err).NotTo(HaveOccurred())
					meta.SetStatusCondition(&va.Status.Conditions, metav1.Condition{
						Type: runtimev1alpha1.ConditionProviderAvailable, Status: metav1.ConditionFalse,
						Reason: runtimev1alpha1.ReasonNoProvider, Message: "no provider",
					})
					g.Expect(k8sClient.Status().Update(ctx, va)).To(Succeed())
				}).Should(Succeed())
			}
			change(func() { m.Spec.Volumes = m.Spec.Volumes[:1] })
			settle()
			first := volumesReady().Message
			Expect(first).To(Equal("volume data: no provider; volume root: no provider"))

			a, _, err := pass(ctx, ns, k8sClient, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(volumesReady().Message).To(Equal(first))
			Expect(a.writes).To(BeEmpty())
		})

		It("checks acceptance again before activation when two grants stand for the same entry", func() {
			// A grant made for release is still going when the original create lands.
			holdRelease()
			root, err := grantOf("web.e1.root")
			Expect(err).NotTo(HaveOccurred())
			uid := root.Labels[storagev1alpha1.LabelVolumeUID]
			extra := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{
				Namespace: ns, Name: "web.e1." + uid, Labels: root.Labels,
				OwnerReferences: root.OwnerReferences, Finalizers: root.Finalizers,
			}, Spec: root.Spec}
			extra.Spec.Volume = uid
			Expect(k8sClient.Create(ctx, extra)).To(Succeed())
			Expect(k8sClient.Delete(ctx, extra)).To(Succeed())

			ended := false
			_, _, err = pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
				if kind == "MachineInstance" && n == 1 {
					says(metav1.ConditionFalse)
					ended = true
				}
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(ended).To(BeTrue())
			Expect(instance.DelegationPhaseOf(assignment())).To(Equal(runtimev1alpha1.DelegationPhasePreparing))
		})

		// swapped takes the Volume data away by force and makes it again.
		swapped := func() {
			GinkgoHelper()
			forced(&storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "data"}})
			newVolume("data")
		}
		expectsData := func(uid types.UID) {
			GinkgoHelper()
			change(func() {
				v := volume("data")
				v.VolumeUID = uid
				m.Spec.Volumes = append(m.Spec.Volumes[:1:1], v)
			})
		}
		uidOfData := func() types.UID {
			GinkgoHelper()
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
			return vol.UID
		}
		// dataUntaken checks that web never was the holder of the Volume data.
		dataUntaken := func() {
			GinkgoHelper()
			Expect(counter("data")).To(BeZero())
			Expect(holder()).To(BeNil())
			_, err := grantOf("web.e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(instance.RecordOf(assignment())).To(HaveLen(2))
		}

		It("does not take a Volume that was made again before the read that guards the write", func() {
			activate()
			expectsData(uidOfData())
			// Both disks are read first, and then data alone, to take it.
			a, _, err := pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
				if kind == "Volume" && n == 2 {
					swapped()
				}
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(a.writes).NotTo(ContainElement("Volume/status"))
			dataUntaken()
			Expect(volumesReady().Reason).To(Equal(computev1alpha1.ReasonVolumeUIDMismatch))
		})

		It("does not take a Volume that was made again between that read and the write", func() {
			activate()
			expectsData(uidOfData())
			a, res, err := pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
				if kind == "Volume" && n == 3 {
					swapped()
				}
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(a.writes).To(ContainElement("Volume/status"), "it was tried, and refused")
			dataUntaken()
			settle()
			dataUntaken()
			Expect(volumesReady().Reason).To(Equal(computev1alpha1.ReasonVolumeUIDMismatch))
		})

		It("does not take a Volume that the Machine expects no longer, though the cache says so", func() {
			activate()
			expectsData(uidOfData())
			before := holdBack(ctx, ns)
			expectsData("0f7e6a52-3c1d-4b8e-9a60-5d2c8b1e4f73")
			_, res, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			dataUntaken()
		})

		It("does not take a Volume that is being deleted and was let go after the cache showed web as its holder", func() {
			activate()
			vol := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
			vol.Finalizers = append(vol.Finalizers, "test.ectobase.dev/provider")
			Expect(k8sClient.Update(ctx, vol)).To(Succeed())
			DeferCleanup(func() { forced(vol) })
			vol.Status.Holder = &storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}
			vol.Status.AttachmentEpoch = 1
			Expect(k8sClient.Status().Update(ctx, vol)).To(Succeed())
			Expect(k8sClient.Delete(ctx, vol)).To(Succeed())
			namesData()
			before := holdBack(ctx, ns)
			Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
			vol.Status.Holder = nil
			Expect(k8sClient.Status().Update(ctx, vol)).To(Succeed())

			_, _, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			_, err = grantOf("web.e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(k8sClient.Get(ctx, key("data"), vol)).To(Succeed())
			Expect(vol.Status.Holder).To(BeNil())
			Expect(vol.Status.AttachmentEpoch).To(Equal(int64(1)))
		})

		It("grants one range when two workers take the same free Volume together", func() {
			activate()
			namesData()
			db := machine("db", volume("data"))

			// Both have read the free Volume before either writes its holder.
			var ready atomic.Int32
			both := make(chan struct{})
			c := interceptor.NewClient(watchless{indexed(k8sClient)}, interceptor.Funcs{
				SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
					if v, ok := obj.(*storageac.VolumeApplyConfiguration); ok && *v.Name == "data" {
						if ready.Add(1) == 2 {
							close(both)
						}
						select {
						case <-both:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return c.SubResource(sub).Apply(ctx, obj, opts...)
				},
			})
			r := &instance.Reconciler{Client: c, APIReader: k8sClient}
			within, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			var wg sync.WaitGroup
			var results [2]ctrl.Result
			var errs [2]error
			pair := []*computev1alpha1.Machine{m, db}
			for i, machine := range pair {
				wg.Go(func() {
					results[i], errs[i] = r.Reconcile(within, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(machine)})
				})
			}
			wg.Wait()
			Expect(errs[0]).NotTo(HaveOccurred())
			Expect(errs[1]).NotTo(HaveOccurred())
			Expect(ready.Load()).To(BeEquivalentTo(2))
			Expect(counter("data")).To(Equal(1 + w))
			owner := holder()
			Expect(owner).NotTo(BeNil())
			winner := slices.IndexFunc(pair, func(m *computev1alpha1.Machine) bool { return m.UID == owner.UID })
			Expect(winner).To(BeNumerically(">=", 0))
			Expect(owner.Name).To(Equal(pair[winner].Name))
			va, err := grantOf(owner.Name + ".e1.data")
			Expect(err).NotTo(HaveOccurred())
			Expect(va.Spec.Epoch).To(Equal(int64(1)))
			loser := 1 - winner
			Expect(results[loser].RequeueAfter).To(BeNumerically(">", 0))
			_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pair[loser])})
			Expect(err).NotTo(HaveOccurred())
			_, err = grantOf(pair[loser].Name + ".e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(counter("data")).To(Equal(1 + w))
			Expect(holder()).To(Equal(owner))
		})

		It("does not clear another Machine's claim between taking a Volume and recording it", func() {
			activate()

			By("db gone and its holder cleared, but still in the cache")
			Expect(k8sClient.Status().Apply(ctx, storageac.Volume("data", ns).WithStatus(storageac.VolumeStatus().
				WithHolder(storageac.VolumeHolder().WithName("db").WithUID("former-db")).WithAttachmentEpoch(1+w)),
				client.FieldOwner(instance.FieldManager), client.ForceOwnership)).To(Succeed())
			before := holdBack(ctx, ns)
			dbPass(k8sClient)
			Expect(holder()).To(BeNil())

			By("web taking the disk, and the user dropping it before the record is written")
			namesData()
			web := &storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}
			ran := false
			_, _, err := pass(ctx, ns, k8sClient, during{patch: func(obj client.Object) {
				if _, ok := obj.(*runtimev1alpha1.MachineInstance); !ok || ran {
					return
				}
				ran = true
				Expect(holder()).To(Equal(web))
				Expect(instance.RecordOf(assignment())).To(HaveLen(2))
				change(func() { m.Spec.Volumes = m.Spec.Volumes[:1] })
				dbPass(before)
				machine("db", volume("data"))
				dbPass(k8sClient)
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(ran).To(BeTrue())
			_, err = grantOf("web.e1.data")
			Expect(err).NotTo(HaveOccurred())
			_, err = grantOf("db.e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(holder()).To(Equal(web))
			Expect(counter("data")).To(Equal(2 * (1 + w)))
		})

		// The client gave up waiting for a patch. The server may still commit it.
		delayPatch := func(match func(client.Object) bool) func() error {
			GinkgoHelper()
			var deliver func() error
			c := interceptor.NewClient(watchless{indexed(k8sClient)}, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if !match(obj) {
						return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
					}
					deliver = func() error { return c.SubResource(sub).Patch(ctx, obj, patch, opts...) }
					return context.DeadlineExceeded
				},
			})
			_, err := (&instance.Reconciler{Client: c, APIReader: k8sClient}).Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(deliver).NotTo(BeNil())
			return deliver
		}

		takenWithoutAnswer := func() func() error {
			GinkgoHelper()
			activate()
			namesData()
			By("losing the answer to the record write after web took the Volume")
			book := delayPatch(func(o client.Object) bool {
				a, ok := o.(*runtimev1alpha1.MachineInstance)
				return ok && len(instance.RecordOf(a)) == 3
			})
			Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}))
			Expect(instance.RecordOf(assignment())).To(HaveLen(2))
			change(func() { m.Spec.Volumes = m.Spec.Volumes[:1] })
			return book
		}

		It("keeps the holder when a late record wins the race against the release", func() {
			book := takenWithoutAnswer()
			landed := false
			c := interceptor.NewClient(watchless{indexed(k8sClient)}, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*runtimev1alpha1.MachineInstance); ok && !landed {
						Expect(book()).To(Succeed())
						landed = true
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			_, err := (&instance.Reconciler{Client: c, APIReader: k8sClient}).Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
			Expect(err).NotTo(HaveOccurred())
			Expect(landed).To(BeTrue())
			Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}))
		})

		It("finishes a release after losing the answer to the assignment mark", func() {
			book := takenWithoutAnswer()
			c := interceptor.NewClient(watchless{indexed(k8sClient)}, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if err := c.Patch(ctx, obj, patch, opts...); err != nil {
						return err
					}
					if _, ok := obj.(*runtimev1alpha1.MachineInstance); ok {
						return context.DeadlineExceeded
					}
					return nil
				},
			})
			release := func() error {
				_, err := (&instance.Reconciler{Client: c, APIReader: k8sClient}).Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
				return err
			}
			Expect(release()).To(MatchError(context.DeadlineExceeded))
			Expect(holder()).NotTo(BeNil())
			Expect(book()).To(Satisfy(apierrors.IsConflict))
			Expect(release()).To(Succeed(), "the next pass needs no second mark for that range")
			Expect(holder()).To(BeNil())
			db := machine("db", volume("data"))
			dbPass(k8sClient)
			Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "db", UID: db.UID}))
			va, err := grantOf("db.e1.data")
			Expect(err).NotTo(HaveOccurred())
			Expect(va.Spec.Epoch).To(Equal(2 + w))
		})

		It("keeps a late record and a late clear from giving one disk to two Machines", func() {
			book := takenWithoutAnswer()
			By("losing the answer to the clear too")
			clearHolder := delayPatch(func(o client.Object) bool {
				_, ok := o.(*storagev1alpha1.Volume)
				return ok
			})
			bookErr := book()
			namesData()
			settle()
			_, err := grantOf("web.e1.data")
			Expect(err).NotTo(HaveOccurred())
			clearErr := clearHolder()

			By("another Machine asking for the same disk after both writes arrived")
			machine("db", volume("data"))
			dbPass(k8sClient)
			_, err = grantOf("db.e1.data")
			Expect(err).To(Satisfy(apierrors.IsNotFound))
			Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}))
			Expect(bookErr).To(Satisfy(apierrors.IsConflict))
			Expect(clearErr).To(Satisfy(apierrors.IsConflict))
		})

		It("does not clear the holder of a Volume that the Machine took again after it was read", func() {
			activate()
			namesData()
			settle()
			web := &storagev1alpha1.VolumeHolder{Name: "web", UID: m.UID}
			Expect(holder()).To(Equal(web))
			first := counter("data")

			By("the disk taken off, and all of it let go")
			change(func() { m.Spec.Volumes = m.Spec.Volumes[:1] })
			left := func() bool {
				_, err := grantOf("web.e1.data")
				return err == nil || len(instance.RecordOf(assignment())) != 2
			}
			for tries := 0; left(); tries++ {
				Expect(tries).To(BeNumerically("<", 50))
				Expect(holder()).To(Equal(web), "it is cleared only after that")
				settle()
				time.Sleep(50 * time.Millisecond)
			}

			By("a deposed controller that read this, and writes after the disk is back and taken by the new one")
			late := false
			a, _, err := pass(ctx, ns, k8sClient, during{patch: func(obj client.Object) {
				if _, ok := obj.(*storagev1alpha1.Volume); !ok || late {
					return
				}
				late = true
				namesData()
				settle()
				Expect(holder()).To(Equal(web))
				Expect(counter("data")).To(BeNumerically(">", first))
			}})
			Expect(err).NotTo(HaveOccurred())
			Expect(late).To(BeTrue(), "the pass cleared no holder")
			Expect(a.late).To(Equal([]string{"Volume"}), "the late write is refused")
			Expect(holder()).To(Equal(web))
			Expect(counter("data")).To(Equal(first+1+w), "and nobody had to take the Volume again")
			va, err := grantOf("web.e1.data")
			Expect(err).NotTo(HaveOccurred())
			Expect(va.DeletionTimestamp).To(BeNil())
			Expect(va.Spec.Epoch).To(Equal(first + 1))
		})

		It("takes no range when the Volume changed after it was read", func() {
			activate()
			namesData()
			changed := false
			_, res, err := pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
				if kind == "Volume" && n == 3 { // root and data to see what there is, then data for its range
					changed = true
					setCounter("data", 7)
				}
			}})
			Expect(err).NotTo(HaveOccurred(), "a conflict on the counter is a requeue, not an error")
			Expect(changed).To(BeTrue())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(counter("data")).To(Equal(int64(7)))
			Expect(grants()).To(HaveLen(2))
		})

		DescribeTable("takes no range of a volume for an epoch that is over, however late it goes on",
			func(after string, nth int) {
				activate()
				namesData()
				held := false
				_, res, err := pass(ctx, ns, k8sClient, during{read: func(kind string, n int) {
					if kind != after || n != nth || held {
						return
					}
					held = true
					// What the lifecycle controller and a new leader do meanwhile.
					advance(2 + w)
					settle()
					_, err := grantOf("web.e1002.data")
					Expect(err).NotTo(HaveOccurred())
				}})
				Expect(held).To(BeTrue())
				Expect(err).NotTo(HaveOccurred())
				Expect(res.RequeueAfter).To(BeNumerically(">", 0))
				Expect(counter("data")).To(Equal(1+w), "the later epoch has the highest range of its volume")
				_, err = grantOf("web.e1.data")
				Expect(err).To(Satisfy(apierrors.IsNotFound))
				va, err := grantOf("web.e1002.data")
				Expect(err).NotTo(HaveOccurred())
				Expect(va.DeletionTimestamp).To(BeNil())
			},
			Entry("the Volume read, the Machine not yet", "Volume", 3),
			Entry("both read", "Machine", 1),
		)

		It("grants nothing once the delegation ends, which the cache does not show", func() {
			activate()
			namesData()
			before := holdBack(ctx, ns)
			revoke()
			a, res, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(a.writes).To(BeEmpty())
			Expect(counter("data")).To(BeZero())
			Expect(grants()).To(HaveLen(2))
			Expect(assignment().Spec.Volumes).To(HaveLen(1))
		})

		It("gets its create refused if the delegation ended after it wrote the record", func() {
			activate()
			namesData()
			late := false
			_, _, err := pass(ctx, ns, k8sClient, during{apply: func(obj runtime.ApplyConfiguration) {
				if va, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); ok && *va.Name == "web.e1.data" {
					late = true
					over()
				}
			}})
			Expect(late).To(BeTrue(), "the pass applied no grant of data")
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "expected Forbidden, got %v", err)
			Expect(grants()).To(HaveLen(2))
		})

		It("makes no assignment again that is gone, which the cache does not show", func() {
			activate()
			before := holdBack(ctx, ns)
			over()
			for _, o := range append(grants(), assignment()) {
				forced(o)
			}
			a, res, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(a.writes).To(BeEmpty(), fmt.Sprint(a.writes))
			Expect(grants()).To(BeEmpty())
		})

		It("keeps the place and the prepared range of a move that the cache does not show", func() {
			activate()
			inCell("web.e1", "a")
			reports("web.e1", runtimeac.MachineInstanceStatus().WithHost("host-1").WithState(runtimev1alpha1.InstanceStateRunning).
				WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).WithHostMigrationGroup("g1"))
			before := holdBack(ctx, ns)
			attempt(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhasePreparing)
			settle()
			place := instanceOf("web.e1002")
			inCell(place.Name, "b")
			reports(place.Name, runtimeac.MachineInstanceStatus().WithHost("host-2").
				WithHostRef(runtimeac.HostReference().WithName("host-2").WithUID("uid-2").WithGeneration("x")))
			settle()
			prepared := instanceOf("web.e1003")
			Expect(grants()).To(HaveLen(4))

			_, _, err := pass(ctx, ns, before, during{})
			Expect(err).NotTo(HaveOccurred())
			for _, was := range []*runtimev1alpha1.MachineInstance{place, prepared} {
				is := instanceOf(was.Name)
				Expect(is.UID).To(Equal(was.UID))
				Expect(is.DeletionTimestamp).To(BeNil(), "an epoch above no attempt the read shows is not the read's to prune")
			}
			all := grants()
			Expect(all).To(HaveLen(4))
			for _, g := range all {
				Expect(g.GetDeletionTimestamp()).To(BeNil(), g.GetName())
			}
		})

		It("keeps a place that goes until the next assignment has the class from it", func() {
			activate()
			attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhasePreparing)
			settle()
			place := instanceOf("web.e1002")
			class := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "small"}}
			Expect(k8sClient.Delete(ctx, class)).To(Succeed())
			over()
			for _, o := range append(grants(), assignment()) {
				forced(o)
			}
			Expect(k8sClient.Delete(ctx, place)).To(Succeed())
			attempt(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseSwitchingOver)
			advance(3 + w)
			settle()
			Expect(instanceOf("web.e1003").Spec.Class).To(Equal(place.Spec.Class))
			Expect(instanceOf("web.e1002").DeletionTimestamp).NotTo(BeNil())
			settle()
			Expect(k8sClient.Get(ctx, key("web.e1002"), place)).To(Satisfy(apierrors.IsNotFound))
		})
	})
})
