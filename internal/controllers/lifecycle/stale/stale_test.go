// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package stale_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller under a stale cache", func() {
	ctx := context.Background()
	var (
		ns     *corev1.Namespace
		m      *computev1alpha1.Machine
		reader *staleClient
		r      *lifecycle.Reconciler
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	reconcile := func() ctrl.Result {
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	live := func() *computev1alpha1.Machine {
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, key("web"), got)).To(Succeed())
		return got
	}
	setEpoch := func(manager string, epoch int64) {
		obj := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(epoch))
		Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)).To(Succeed())
	}

	// newInstance creates web's instance web.e1, changed by mutate when it is
	// not nil, asking for recovery from a lost host, as the instance
	// controller and the broker would have left it.
	newInstance := func(mutate func(*runtimev1alpha1.MachineInstance)) {
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(m.UID),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
			}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: m.UID},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		if mutate != nil {
			mutate(inst)
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		requested := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionRecoveryRequested).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonHostLost).WithMessage("host host-1 is lost").
				WithObservedGeneration(inst.Generation).WithLastTransitionTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, requested, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
	}

	// BeforeEach makes the Machine web at epoch 1, without grants, as the
	// instance controller would have left it; each spec adds its instance.
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)

		m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		setEpoch(instance.EpochFieldManager, 1)

		reader = newStaleClient(k8sClient)
		r = &lifecycle.Reconciler{Client: reader, APIReader: k8sClient}
	})

	It("advances only from the Machine it read", func() {
		newInstance(nil)
		By("fencing epoch 1: without grants, the Fence has no enforcer to wait for")
		reconcile() // creates the Fence and, with nothing to wait for, marks it Complete
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the pass that completes the Fence does not advance")
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(lifecycle.Complete(f)).To(BeTrue())

		By("freezing the Machine, then changing it on the server")
		reader.Freeze(live())
		changed := live()
		changed.Labels = map[string]string{"touched": "yes"}
		Expect(k8sClient.Update(ctx, changed)).To(Succeed())

		res := reconcile()
		Expect(res.RequeueAfter).To(Equal(time.Second), "a refused advance is looked at again shortly")
		Expect(live().Status.Epoch).To(Equal(int64(1)), "an advance computed from a stale read never lands")

		reader.Thaw()
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(2)))
	})

	It("never fences an epoch below the Machine's current one", func() {
		newInstance(nil)
		By("freezing the Machine at epoch 1 while the apiserver has it at 2")
		reader.Freeze(live())
		setEpoch("test-lifecycle", 2)

		reconcile()
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.Fence{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a Fence of epoch 1 was created for a Machine at epoch 2: %v", err)
		Expect(live().Status.Epoch).To(Equal(int64(2)))
	})

	// newFence creates the Fence web.e1 of the Machine with uid at epoch 1,
	// changed by mutate when it is not nil.
	newFence := func(uid types.UID, mutate func(*runtimev1alpha1.Fence)) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(uid),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
			}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: uid},
				Epoch:      1,
				Reason:     runtimev1alpha1.FenceReasonHostLost,
			},
		}
		if mutate != nil {
			mutate(f)
		}
		Expect(k8sClient.Create(ctx, f)).To(Succeed())
		return f
	}
	// completeAsTest marks f Complete under a manager of the test's.
	completeAsTest := func(f *runtimev1alpha1.Fence) {
		complete := runtimeac.Fence(f.Name, ns.Name).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(metav1ac.Condition().
			WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonEnforced).
			WithMessage("test").WithLastTransitionTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, complete, client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
	}

	recovery := func() *metav1.Condition {
		return meta.FindStatusCondition(live().Status.Conditions, computev1alpha1.ConditionRecovery)
	}
	noFence := func() {
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.Fence{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no Fence of epoch 1, got %v", err)
	}

	It("reads the instance past the cache to decide its policy, and decides nothing without it", func() {
		newInstance(func(inst *runtimev1alpha1.MachineInstance) {
			inst.Spec.Class.Recovery = &runtimev1alpha1.InstanceRecovery{Policy: runtimev1alpha1.RecoveryPolicyWait}
		})
		reconcile() // creates the Fence and, with nothing to wait for, marks it Complete
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(lifecycle.Complete(f)).To(BeTrue())

		By("hiding the instance from the cache")
		reader.HideInstances()
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the Wait policy holds the fenced epoch")
		Expect(recovery()).NotTo(BeNil())
		Expect(recovery().Reason).To(Equal(computev1alpha1.ReasonAwaitingOperator), "the policy was read past the cache")

		By("deleting the instance")
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "a missing instance is no FenceAndRecover policy")
	})

	It("trusts no instance of another Machine under the epoch's name", func() {
		newInstance(func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.MachineRef.UID = "someone-else" })
		reconcile()
		noFence()
		Expect(recovery()).To(BeNil())
	})

	It("trusts no instance of another epoch under the epoch's name", func() {
		newInstance(func(inst *runtimev1alpha1.MachineInstance) { inst.Spec.Epoch = 2 })
		reconcile()
		noFence()
		Expect(recovery()).To(BeNil())
	})

	It("trusts no Fence of an earlier incarnation under the epoch's name", func() {
		newInstance(nil)
		// The apiserver names a Fence after its own Machine and epoch, so
		// what can hold the name is a Fence of an earlier incarnation.
		f := newFence("earlier-incarnation", nil)
		completeAsTest(f)

		res := reconcile()
		Expect(res.RequeueAfter).To(Equal(5*time.Second), "looked at again once the name is free")
		Expect(live().Status.Epoch).To(Equal(int64(1)), "a Complete Fence of another incarnation fences nothing of this one")
		Expect(recovery()).To(BeNil())
	})

	It("advances only once the Fence as the apiserver shows it is Complete and enforced", func() {
		newInstance(nil)
		By("a Complete Fence without enforcers, which the cache keeps showing")
		done := newFence(m.UID, nil)
		completeAsTest(done)
		Expect(k8sClient.Get(ctx, key("web.e1"), done)).To(Succeed())
		reader.FreezeFence(done)

		By("replacing it on the server with one whose enforcer has not reported")
		Expect(k8sClient.Delete(ctx, done)).To(Succeed())
		newFence(m.UID, func(f *runtimev1alpha1.Fence) {
			f.Spec.Network = &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 1, Interfaces: []string{"eth0"}}
			f.Spec.Enforcers = []string{"evpn"}
		})

		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the Fence the cache shows Complete is not the one on the server")
		Expect(recovery()).NotTo(BeNil())
		Expect(recovery().Reason).To(Equal(computev1alpha1.ReasonFencing))
		Expect(recovery().Message).To(ContainSubstring("waiting for: evpn"))
	})
})
