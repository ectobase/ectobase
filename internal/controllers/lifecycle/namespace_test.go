// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle_test

import (
	"context"
	"sync"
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
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The deletion of a namespace: envtest runs no namespace controller, so empty
// does its part, deleting whatever it finds, again and again.
var _ = Describe("a namespace being deleted", func() {
	lists := func() []client.ObjectList {
		return []client.ObjectList{&computev1alpha1.MachineList{}, &runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{},
			&runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.FenceList{}, &storagev1alpha1.VolumeList{}}
	}
	left := func(ctx context.Context, namespace string) (objs []client.Object, err error) {
		for _, l := range lists() {
			if err := k8sClient.List(ctx, l, client.InNamespace(namespace)); err != nil {
				return nil, err
			}
			items, err := meta.ExtractList(l)
			if err != nil {
				return nil, err
			}
			for _, i := range items {
				objs = append(objs, i.(client.Object))
			}
		}
		return objs, nil
	}
	terminate := func() {
		GinkgoHelper()
		name := ns.Name
		Expect(k8sClient.Delete(ctx, ns)).To(Succeed())
		Eventually(func() bool {
			err := k8sClient.Create(ctx, &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: name, Name: "refused"},
				Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}}}, client.DryRunAll)
			return apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause)
		}).Should(BeTrue(), "the apiserver knows that the namespace is going")
	}
	empty := func() {
		name := ns.Name
		run, stop := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() {
			for run.Err() == nil {
				objs, _ := left(run, name)
				for _, o := range objs {
					if o.GetDeletionTimestamp().IsZero() {
						_ = k8sClient.Delete(run, o)
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
		DeferCleanup(func() { stop(); wg.Wait() })
	}
	emptied := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			objs, err := left(ctx, ns.Name)
			g.Expect(err).NotTo(HaveOccurred())
			var names []string
			for _, o := range objs {
				names = append(names, o.GetName())
			}
			g.Expect(names).To(BeEmpty())
		}).Should(Succeed())
	}

	volume := func(name string) *storagev1alpha1.Volume {
		vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"}, Size: resource.MustParse("1Gi")}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, storageac.Volume(name, ns.Name).WithStatus(storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("dpool"))), client.FieldOwner("test-volumescheduler"), client.ForceOwnership)).To(Succeed())
		return vol
	}
	read := func(name string) *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		a := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key(name), a)).To(Succeed())
		return a
	}
	// delegated creates the delegated Machine web, and waits until its
	// assignment is Active.
	delegated := func() (*computev1alpha1.Machine, *runtimev1alpha1.MachineInstance) {
		GinkgoHelper()
		volume("root")
		m := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}, Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "delegated"},
			Volumes:         []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "root"}}},
			Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "dnet"}}},
		}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		a := &runtimev1alpha1.MachineInstance{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key("web.e1"), a)).To(Succeed())
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		}).Should(Succeed())
		return m, a
	}
	place := func(name string, cc *computev1alpha1.ComputeCell) {
		Expect(k8sClient.Apply(ctx, runtimeac.MachineInstance(name, ns.Name).WithUID(read(name).UID).
			WithSpec(runtimeac.MachineInstanceSpec().WithCellRef(runtimeac.CellObjectReference().WithName(cc.Name).WithUID(cc.UID))),
			client.FieldOwner("test-scheduler"), client.ForceOwnership)).To(Succeed())
	}
	holdInterface := func() {
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		holdAsBroker(na)
	}
	hold := func(held func(testenv.DelegateStep) bool) {
		spec := ns.Name
		delegates.Hold(func(s testenv.DelegateStep, obj client.Object) bool { return obj.GetNamespace() == spec && held(s) })
		DeferCleanup(delegates.Hold, (func(testenv.DelegateStep, client.Object) bool)(nil))
	}

	It("goes although a cell of its delegated Machine is lost with it, through one Fence", func() {
		_, _ = delegated()
		cc := testenv.CreateCell(ctx, k8sClient, "going-"+ns.Name, nil)
		place("web.e1", cc)
		holdInterface()
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.root"), va)).To(Succeed())
		holdAsBroker(va)
		hold(func(s testenv.DelegateStep) bool { return s == testenv.StepFence("dnet") })
		terminate()
		empty()
		Eventually(func(g Gomega) {
			a := &runtimev1alpha1.MachineInstance{}
			g.Expect(k8sClient.Get(ctx, key("web.e1"), a)).To(Succeed())
			g.Expect(instance.DelegationPhaseOf(a)).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
			g.Expect(a.Status.Delegation.RevokeReason).To(BeEmpty())
		}).Should(Succeed())

		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		var f *runtimev1alpha1.Fence
		Eventually(func(g Gomega) {
			f = fenceOf(g, "web.e1")
			g.Expect(f.DeletionTimestamp).NotTo(BeNil(), "deleted while it is in progress")
			g.Expect(f.Status.Enforcers).To(HaveLen(1))
		}).Should(Succeed())
		Consistently(func(g Gomega) { g.Expect(fenceOf(g, "web.e1").UID).To(Equal(f.UID)) }).WithTimeout(time.Second).Should(Succeed(), "it stays, and is not made again")
		delegates.Hold(nil)
		emptied()
		Consistently(func(g Gomega) { noFence(g, "web.e1") }).WithTimeout(time.Second).Should(Succeed(), "nor once it was Complete")
	})

	It("goes although a recorded subject never got its grant", func() {
		_, a := delegated()
		data := volume("data")
		records := instance.Records{Client: k8sClient, Reader: k8sClient, Owner: client.FieldOwner(lifecycle.FieldManager)}
		hold(func(s testenv.DelegateStep) bool { return s == testenv.StepRelease })
		terminate()
		Expect(records.Update(ctx, read(a.Name), func(d *runtimev1alpha1.InstanceDelegationStatus) {
			d.Phase = runtimev1alpha1.DelegationPhaseRevoking
			d.Subjects.Volumes = append(d.Subjects.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: data.UID, Pool: "dpool", UpToEpoch: 1 + w})
		})).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1."+string(data.UID)), &runtimev1alpha1.VolumeAttachment{}).Should(Succeed(), "made to be released")
		empty()
		delegates.Hold(nil)
		emptied()
	})

	// A Machine that is being deleted itself is never fenced: what its Lost
	// cell holds waits for that cell. Only a Fence that is due before is.
	It("still takes the Fence of an undelegated Machine that is not deleted yet, and goes", func() {
		newMachine("careful")
		cc := testenv.CreateCell(ctx, k8sClient, "plain-"+ns.Name, nil)
		place("web.e1", cc)
		holdInterface()
		terminate()
		loss := "loss-" + ns.Name
		testenv.DeclareCellLost(ctx, k8sClient, cc, loss, time.Now().Add(time.Second))
		testenv.AnnotateCell(ctx, k8sClient, cc, computev1alpha1.AnnotationExclusionConfirmed, loss)
		Eventually(func(g Gomega) {
			g.Expect(lifecycle.Complete(fenceOf(g, "web.e1"))).To(BeTrue())
		}).Should(Succeed())
		empty()
		emptied()
	})

	It("takes no other create", func() {
		_, a := delegated()
		terminate()
		refused := func(obj client.Object) {
			GinkgoHelper()
			err := k8sClient.Create(ctx, obj)
			Expect(apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause)).To(BeTrue(), "%T: %v", obj, err)
		}
		inst := a.DeepCopy()
		inst.ObjectMeta = metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e5000", Labels: a.Labels}
		refused(inst)
		// Of an assignment that is Active.
		na := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, key("web.e1.eth0"), na)).To(Succeed())
		na.ObjectMeta = metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.again", Labels: na.Labels}
		refused(na)
		f := lifecycle.DelegationFenceFor(&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web", UID: a.Spec.MachineRef.UID}}, a, lifecycle.HostCut{})
		f.Name, f.Spec.Reason = "web.e7", runtimev1alpha1.FenceReasonManual
		refused(f)
	})
})
