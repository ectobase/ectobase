// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
		&storagev1alpha1.VolumePoolList{}, &computev1alpha1.ComputeCellList{},
	} {
		Expect(k8sClient.List(ctx, list)).To(Succeed())
		Expect(meta.EachListItem(list, func(o runtime.Object) error {
			if ns := o.(client.Object).GetNamespace(); ns == "" || ns == namespace {
				b.WithObjects(o.(client.Object))
			}
			return nil
		})).To(Succeed())
	}
	return heldBack{Client: k8sClient, then: b.Build()}
}

// asked is what a pass asked the apiserver for: its reads past the cache, and its writes.
type asked struct{ reads, writes []string }

func kindOf(obj any) string {
	return strings.TrimSuffix(reflect.TypeOf(obj).Elem().Name(), "ApplyConfiguration")
}

// pass is one of web's, on cache. apply, if any, is called before each apply.
func pass(ctx context.Context, namespace string, cache client.Client, apply func(obj runtime.ApplyConfiguration)) (asked, ctrl.Result, error) {
	var a asked
	reader := interceptor.NewClient(watchless{k8sClient}, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			a.reads = append(a.reads, kindOf(obj))
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			a.reads = append(a.reads, kindOf(list))
			return c.List(ctx, list, opts...)
		},
	})
	writer := interceptor.NewClient(watchless{cache}, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			a.writes = append(a.writes, kindOf(obj))
			if apply != nil {
				apply(obj)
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
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	res, err := (&instance.Reconciler{Client: writer, APIReader: reader}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKey{Namespace: namespace, Name: "web"}})
	return a, res, err
}

var _ = Describe("a pass on a cache that was held back", func() {
	ctx := context.Background()
	var ns string
	var m *computev1alpha1.Machine

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns, Name: name} }
	newVolume := func(name string) {
		Expect(k8sClient.Create(ctx, &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}})).To(Succeed())
	}
	volume := func(name string) computev1alpha1.MachineVolume {
		return computev1alpha1.MachineVolume{Name: name, VolumeRef: &computev1alpha1.LocalObjectReference{Name: name}}
	}
	counter := func(name string) int64 {
		vol := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, key(name), vol)).To(Succeed())
		return vol.Status.AttachmentEpoch
	}
	newMachine := func(class, network string, delegated bool) {
		c := &computev1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: class},
			Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}
		if delegated {
			c.Spec.Recovery = &computev1alpha1.MachineClassRecovery{Delegated: true}
		}
		Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, c))).To(Succeed())
		newVolume("root")
		newVolume("data")
		m = &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: class},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: network}}},
			Volumes:         []computev1alpha1.MachineVolume{volume("root")},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
	}
	grants := func() []client.Object {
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

	BeforeEach(func() {
		n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "instance-held-"}}
		Expect(k8sClient.Create(ctx, n)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, n)
		ns = n.Name
	})

	Describe("of an epoch that central runs", func() {
		// status is the lifecycle controller's part.
		status := func(s *computeac.MachineStatusApplyConfiguration) {
			Expect(k8sClient.Status().Apply(ctx, computeac.Machine("web", ns).WithUID(m.UID).WithStatus(s),
				client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
		}
		BeforeEach(func() {
			newMachine("small", "evpn", false)
			_, _, err := pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(grants()).To(HaveLen(2))
		})

		It("reads only its Fence, and writes nothing, once the cache shows all of it", func() {
			a, res, err := pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			Expect(a.writes).To(BeEmpty())
			Expect(a.reads).To(Equal([]string{"Fence"}))
		})

		It("still writes what changed", func() {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Power = computev1alpha1.PowerOff
			m.Spec.Volumes = append(m.Spec.Volumes, volume("data"))
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
			_, _, err := pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			inst := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			Expect(inst.Spec.Power).To(Equal(runtimev1alpha1.PowerOff))
			Expect(inst.Spec.Volumes).To(HaveLen(2))
			Expect(grants()).To(HaveLen(3))

			By("a finalizer that somebody removed")
			inst.Finalizers = nil
			Expect(k8sClient.Update(ctx, inst)).To(Succeed())
			_, _, err = pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			Expect(inst.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerGrants))

			By("a volume taken away")
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Volumes = m.Spec.Volumes[:1]
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
			_, _, err = pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
			Expect(inst.Spec.Volumes).To(HaveLen(1))
			Expect(grants()).To(HaveLen(2))
		})

		It("makes a grant again that is gone, at its volume's next epoch, only by the pass that sees it gone", func() {
			before := holdBack(ctx, ns)
			for _, g := range grants() {
				Expect(k8sClient.Delete(ctx, g)).To(Succeed())
			}
			a, _, err := pass(ctx, ns, before, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(a.writes).To(BeEmpty())
			Expect(grants()).To(BeEmpty())

			_, _, err = pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(grants()).To(HaveLen(2))
			va := &runtimev1alpha1.VolumeAttachment{}
			Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
			Expect(va.Spec.Epoch).To(Equal(int64(2)))
		})

		It("brings nothing back of an epoch that is over", func() {
			before := holdBack(ctx, ns)
			status(computeac.MachineStatus().WithEpoch(1).WithRelease(computeac.MachineRelease().WithEpoch(1).
				WithReason(computev1alpha1.ReleaseReasonTerminated).WithSince(metav1.Now().Rfc3339Copy())))
			for range 2 {
				_, _, err := pass(ctx, ns, k8sClient, nil)
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(grants()).To(BeEmpty())
			_, _, err := pass(ctx, ns, before, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(grants()).To(BeEmpty())
			Expect(counter("root")).To(Equal(int64(1)))
		})
	})

	Describe("of an epoch that its cell runs", func() {
		assignment := func() *runtimev1alpha1.MachineInstance {
			GinkgoHelper()
			a := &runtimev1alpha1.MachineInstance{}
			Expect(k8sClient.Get(ctx, key("web.e1"), a)).To(Succeed())
			return a
		}
		// accepted waits until every backend has web's grants.
		accepted := func(g Gomega) {
			all := grants()
			g.Expect(all).To(HaveLen(2))
			for _, o := range all {
				g.Expect(meta.IsStatusConditionTrue(instance.GrantConditions(o), runtimev1alpha1.ConditionDelegated)).To(BeTrue(), o.GetName())
			}
		}

		BeforeEach(func() {
			pool, plugin := "pool-"+ns, "net-"+ns
			d := testenv.StartDelegates(ctx, k8sClient, testenv.CentralConfig(), "delegates-"+ns)
			d.Pool(ctx, pool)
			d.Plugin(ctx, plugin)
			newMachine("delegated", plugin, true)
			for _, name := range []string{"root", "data"} {
				Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns).WithStatus(storageac.VolumeStatus().
					WithVolumePoolRef(storageac.LocalObjectReference().WithName(pool))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
			}
			Eventually(func(g Gomega) { // its provider's Lease has to be there
				_, _, err := pass(ctx, ns, k8sClient, nil)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(grants()).To(HaveLen(2))
			}).Should(Succeed())
			Eventually(accepted).Should(Succeed())
		})
		activate := func() {
			GinkgoHelper()
			for range 2 { // and shows it
				_, _, err := pass(ctx, ns, k8sClient, nil)
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(instance.DelegationPhaseOf(assignment())).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}
		// record is the lifecycle controller's part.
		record := func(change func(*runtimev1alpha1.InstanceDelegationStatus)) {
			GinkgoHelper()
			records := instance.Records{Client: k8sClient, Reader: k8sClient, Owner: client.FieldOwner(instance.FieldManager)}
			Eventually(func() error { return records.Update(ctx, assignment(), change) }).Should(Succeed())
		}
		revoke := func() {
			GinkgoHelper()
			record(func(s *runtimev1alpha1.InstanceDelegationStatus) {
				s.Phase, s.RevokeReason = runtimev1alpha1.DelegationPhaseRevoking, runtimev1alpha1.FenceReasonManual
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

		It("lists its grants once, before the assignment, and writes nothing, once all of it is there", func() {
			activate()
			a, res, err := pass(ctx, ns, k8sClient, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			Expect(a.writes).To(BeEmpty())
			Expect(a.reads).To(Equal([]string{"Volume", "NetworkAttachment", "NetworkAttachmentList", "VolumeAttachmentList", "MachineInstance"}))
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
			_, _, err := pass(ctx, ns, k8sClient, func(obj runtime.ApplyConfiguration) {
				if _, ok := obj.(*runtimeac.VolumeAttachmentApplyConfiguration); !ok || ended {
					return
				}
				says(metav1.ConditionFalse)
				ended = true
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(ended).To(BeTrue(), "the pass applied no volume grant")
			Expect(instance.DelegationPhaseOf(assignment())).To(Equal(runtimev1alpha1.DelegationPhasePreparing))
			says(metav1.ConditionTrue)
			activate()
		})

		It("grants nothing once the delegation ends, which the cache does not show", func() {
			activate()
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), m)).To(Succeed())
			m.Spec.Volumes = append(m.Spec.Volumes, volume("data"))
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
			before := holdBack(ctx, ns)
			revoke()
			a, res, err := pass(ctx, ns, before, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(a.writes).To(BeEmpty())
			Expect(counter("data")).To(BeZero())
			Expect(grants()).To(HaveLen(2))
			Expect(assignment().Spec.Volumes).To(HaveLen(1))
		})

		It("makes no assignment again that is gone, which the cache does not show", func() {
			activate()
			before := holdBack(ctx, ns)
			revoke()
			record(func(s *runtimev1alpha1.InstanceDelegationStatus) {
				s.Phase, s.Subjects = runtimev1alpha1.DelegationPhaseRevoked, nil
			})
			for _, o := range append(grants(), assignment()) {
				Eventually(func(g Gomega) {
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(o), o)).To(Succeed())
					o.SetFinalizers(nil)
					g.Expect(k8sClient.Update(ctx, o)).To(Succeed())
				}).Should(Succeed())
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, o))).To(Succeed())
			}
			a, res, err := pass(ctx, ns, before, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			Expect(a.writes).To(BeEmpty(), fmt.Sprint(a.writes))
			Expect(grants()).To(BeEmpty())
		})
	})
})
