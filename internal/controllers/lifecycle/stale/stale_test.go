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
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellagent"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("lifecycle controller under a stale cache", func() {
	ctx := context.Background()
	var (
		w      *world
		reader *staleClient
		r      *lifecycle.Reconciler
	)
	reconcile := func() ctrl.Result {
		GinkgoHelper()
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	settle := func(n int) {
		GinkgoHelper()
		for range n {
			reconcile()
		}
	}
	live := func() *computev1alpha1.Machine {
		GinkgoHelper()
		m := w.machine(ctx)
		Expect(m).NotTo(BeNil())
		return m
	}
	first := func() *runtimev1alpha1.MachineInstance {
		GinkgoHelper()
		a := w.instances(ctx)[1]
		Expect(a).NotTo(BeNil())
		return a
	}
	phase := func() runtimev1alpha1.DelegationPhase {
		GinkgoHelper()
		return instance.DelegationPhaseOf(first())
	}
	recovery := func() *metav1.Condition {
		GinkgoHelper()
		return meta.FindStatusCondition(live().Status.Conditions, computev1alpha1.ConditionRecovery)
	}
	noFence := func() {
		GinkgoHelper()
		Expect(w.fence(ctx)).To(BeNil(), "expected no Fence of the first range")
	}
	enforce := func() {
		GinkgoHelper()
		w.enforce(ctx, w.fence(ctx))
	}
	recoverIt := func() {
		GinkgoHelper()
		w.annotate(ctx, computev1alpha1.AnnotationRecover)
	}
	// grant is web's network grant of the first range, nil once that is gone.
	grant := func() client.Object {
		GinkgoHelper()
		for _, g := range w.grants(ctx, true) {
			if _, ok := g.(*runtimev1alpha1.NetworkAttachment); ok {
				return g
			}
		}
		return nil
	}

	// BeforeEach leaves web Active in its cell, its first execution running and its grants
	// held by the cell agent. No host lets go of anything, and nobody enforces a Fence.
	BeforeEach(func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		w = newWorld(ctx, ns.Name, ending{stuck: true})
		grants := &instance.Reconciler{Client: indexed(unlimited), APIReader: unlimited}
		for range 6 {
			_, err := grants.Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
			Expect(err).NotTo(HaveOccurred())
			w.play(ctx)
		}
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseActive))
		w.report(ctx, first(), runtimev1alpha1.InstanceStateRunning)
		reader = newStaleClient(unlimited)
		r = &lifecycle.Reconciler{Client: indexed(reader), APIReader: unlimited}
	})

	// another puts an assignment under the first one's name that is another Machine's. One of
	// another epoch has another name: the apiserver sees to that.
	another := func() {
		GinkgoHelper()
		was := first()
		for _, g := range w.grants(ctx, true) {
			g.SetFinalizers(nil)
			Expect(unlimited.Update(ctx, g)).To(Succeed())
			Expect(client.IgnoreNotFound(unlimited.Delete(ctx, g))).To(Succeed())
		}
		// Its finalizer goes only once its delegation is over.
		was.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		Expect(unlimited.Status().Update(ctx, was)).To(Succeed())
		was.Status.Delegation.Phase, was.Status.Delegation.Subjects = runtimev1alpha1.DelegationPhaseRevoked, nil
		Expect(unlimited.Status().Update(ctx, was)).To(Succeed())
		was.Finalizers = nil
		Expect(unlimited.Update(ctx, was)).To(Succeed())
		Expect(unlimited.Delete(ctx, was)).To(Succeed())
		a := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: was.Name, Labels: was.Labels},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: was.Spec.MachineRef, Epoch: was.Spec.Epoch, Role: was.Spec.Role,
				Class: was.Spec.Class, Delegation: was.Spec.Delegation, CellRef: was.Spec.CellRef},
		}
		later := a.DeepCopy()
		later.Spec.Epoch, later.Spec.Delegation = 2, &runtimev1alpha1.EpochDelegation{UpToEpoch: 2 + runtimev1alpha1.DelegatedEpochs}
		err := unlimited.Create(ctx, later)
		Expect(err).To(Satisfy(apierrors.IsInvalid))
		Expect(err).To(MatchError(ContainSubstring("metadata.name")))
		a.Spec.MachineRef.UID = "someone-else"
		Expect(unlimited.Create(ctx, a)).To(Succeed())
	}

	It("trusts no assignment of another Machine under the name of the epoch's", func() {
		another()
		recoverIt()
		reconcile()
		noFence()
		Expect(recovery()).To(BeNil())
		for _, a := range w.instances(ctx) {
			Expect(a.Status.Delegation).To(BeNil())
		}
	})

	It("ends no range once more that the cache still shows as the Machine's", func() {
		recoverIt()
		stale := live()
		reconcile() // is to end the range
		settle(2)   // makes the Fence
		enforce()
		settle(3)
		next := ending{}.next()
		Expect(live().Status.Epoch).To(Equal(next))
		fence := w.fence(ctx)

		reader.Freeze(stale)
		settle(3)
		Expect(live().Status.Epoch).To(Equal(next))
		Expect(w.fence(ctx).UID).To(Equal(fence.UID))
		l := &runtimev1alpha1.FenceList{}
		Expect(unlimited.List(ctx, l, client.InNamespace(w.ns))).To(Succeed())
		Expect(l.Items).To(HaveLen(1))
	})

	It("trusts no Fence of an earlier incarnation under the epoch's name", func() {
		// The apiserver names a Fence after its own Machine and epoch, so
		// what can hold the name is a Fence of an earlier incarnation whose UID
		// begins like this one's.
		earlier := types.UID(string(live().UID)[:8] + "-earlier-incarnation")
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: earlier}, 1), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(earlier), runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: "1"}},
			Spec: runtimev1alpha1.FenceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: earlier},
				Epoch: 1, Reason: runtimev1alpha1.FenceReasonHostLost, Enforcers: []string{"evpn"}},
		}
		Expect(unlimited.Create(ctx, f)).To(Succeed())
		w.enforce(ctx, f) // it stands at its backend, so it keeps the name
		complete(ctx, f)
		recoverIt()
		settle(2)
		Expect(reconcile().RequeueAfter).To(Equal(5*time.Second), "looked at again once the name is free")
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoking), "a Complete Fence of another incarnation ends nothing of this one")
		Expect(live().Status.Epoch).To(Equal(int64(1)))
	})

	It("advances only once the Fence as the apiserver shows it is Complete and enforced", func() {
		recoverIt()
		settle(3)
		f := w.fence(ctx)
		Expect(f).NotTo(BeNil())
		By("a cache that shows it enforced and Complete")
		done := f.DeepCopy()
		done.ResourceVersion = "1"
		for _, enforcer := range f.Spec.Enforcers {
			testenv.SetEnforcement(done, enforcer, runtimev1alpha1.FenceEnforcerEnforced, "")
		}
		done.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced}}
		Expect(lifecycle.Complete(done)).To(BeTrue())
		reader.FreezeFence(done)

		settle(3)
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoking), "the Fence the cache shows Complete is not the one on the server")
		Expect(live().Status.Epoch).To(Equal(int64(1)))
		Expect(recovery()).To(HaveValue(And(HaveField("Reason", computev1alpha1.ReasonFencing), HaveField("Message", ContainSubstring("waiting for: evpn")))))
	})

	It("advances only from the Machine it read", func() {
		recoverIt()
		settle(3)
		enforce()
		By("a Machine that changes on the server, which the cache does not show")
		reader.Freeze(live())
		w.change(ctx, func(m *computev1alpha1.Machine) { m.Labels = map[string]string{"touched": "yes"} })
		for range 3 {
			Expect(reconcile().RequeueAfter).To(BeNumerically(">", 0), "looked at again")
		}
		Expect(live().Status.Epoch).To(Equal(int64(1)), "an advance computed from a stale read never lands")

		reader.Thaw()
		settle(4)
		Expect(live().Status.Epoch).To(Equal(ending{}.next()))
	})

	It("derives the Fence from the record that the apiserver shows, not from what the cache does", func() {
		By("a cache that shows no grant, and the assignment as it was before it had a record")
		before := first()
		before.Status.Delegation = nil
		reader.FreezeInstance(before)
		reader.HideGrants()
		recoverIt()
		settle(3)

		f, a := w.fence(ctx), first()
		Expect(f).NotTo(BeNil())
		Expect(f.Spec.Network).To(Equal(&runtimev1alpha1.FenceNetwork{MachineUID: live().UID,
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: a.Spec.Delegation.UpToEpoch}}}}}))
		Expect(f.Spec.Volumes).To(Equal(a.Status.Delegation.Subjects.Volumes))
		Expect(f.Spec.Volumes).To(HaveLen(1))
		Expect(f.Spec.Enforcers).To(Equal([]string{"evpn", "volumepool/vpool-crash"}))
		Expect(lifecycle.Complete(f)).To(BeFalse())
	})

	It("takes a range for over without a Fence only once the apiserver shows that everything of it was let go", func() {
		By("a range that its cell gave back, and a cache that has not seen a grant")
		reader.HideGrants()
		w.report(ctx, first(), "", func(s *runtimeac.MachineInstanceStatusApplyConfiguration) {
			s.Execution.WithRelease(runtimeac.ExecutionRelease().WithReason(runtimev1alpha1.ExecutionNoRoom).WithSince(metav1.Now().Rfc3339Copy()))
		})
		settle(4)
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the next range began while a host has a grant")
		Expect(recovery()).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonReleasing)))

		By("the host letting go")
		w.e.stuck = false
		for range 6 {
			w.play(ctx)
			reconcile()
		}
		Expect(live().Status.Epoch).To(Equal(ending{}.next()))
		noFence()
	})

	It("completes only the Fence it evaluated", func() {
		recoverIt()
		settle(3)
		enforce()
		was := w.fence(ctx)
		By("replacing it on the server once the pass has read it, past a cache that has not seen it")
		reader.HideFences()
		r.APIReader = &fenceReplaced{Reader: unlimited, during: func() {
			f := w.fence(ctx)
			f.Finalizers = nil
			Expect(unlimited.Update(ctx, f)).To(Succeed())
			Expect(client.IgnoreNotFound(unlimited.Delete(ctx, f))).To(Succeed())
			again := &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: was.Name, Labels: was.Labels, Finalizers: was.Finalizers}, Spec: was.Spec}
			Expect(unlimited.Create(ctx, again)).To(Succeed())
		}}
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
		Expect(err).NotTo(HaveOccurred(), "the replacement refuses it, and is looked at in a pass of its own")
		stands := func() {
			GinkgoHelper()
			f := w.fence(ctx)
			Expect(f.UID).NotTo(Equal(was.UID))
			Expect(lifecycle.Complete(f)).To(BeFalse(), "the Complete meant for the Fence that was read landed on its replacement")
			Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
		}
		stands()
		By("the next passes, which go by the replacement")
		reader.Thaw()
		settle(2)
		stands()
		enforce()
		settle(2)
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoked))
	})

	// fencedAndWaiting has the first range cut off, and web wait an hour before it leaves
	// that, as if it had moved on again and again. It returns web's network grant.
	fencedAndWaiting := func() client.Object {
		GinkgoHelper()
		got := live()
		got.Status.LastRecovery = &computev1alpha1.MachineRecoveryRecord{EndedAt: metav1.Now(), AdvancedAt: metav1.NewTime(time.Now().Add(time.Hour))}
		Expect(unlimited.Status().Update(ctx, got)).To(Succeed())
		loseCell(ctx, w.cell)
		confirmLoss(ctx, w.cell)
		settle(3)
		enforce()
		settle(3)
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoked))
		Expect(recovery()).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonBackingOff)))
		return grant()
	}
	gone := func(obj client.Object) {
		GinkgoHelper()
		for range 5 { // its provider, once the cell agent lets go
			w.play(ctx)
			reconcile()
		}
		err := unlimited.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s is still there: %v", obj.GetName(), err)
	}

	It("drops the cell agent's hold only from grants being deleted", func() {
		na := fencedAndWaiting()
		settle(2)
		Expect(unlimited.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		Expect(na.GetDeletionTimestamp().IsZero()).To(BeTrue())
		Expect(controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerCellAgent)).To(BeTrue(),
			"a covered grant nobody deletes keeps the cell agent's hold")
	})

	It("drops the cell agent's finalizer from a covered grant being deleted, whichever manager owns it", func() {
		na := fencedAndWaiting()
		By("handing the finalizer's ownership to another manager")
		hold := runtimeac.NetworkAttachment(na.GetName(), w.ns).WithUID(na.GetUID())
		Expect(unlimited.Apply(ctx, runtimeac.NetworkAttachment(na.GetName(), w.ns).WithUID(na.GetUID()).WithFinalizers(runtimev1alpha1.FinalizerCellAgent),
			client.FieldOwner("test-other-cell-agent"), client.ForceOwnership)).To(Succeed())
		Expect(unlimited.Apply(ctx, hold, client.FieldOwner(cellagent.FieldManager), client.ForceOwnership)).To(Succeed())
		Expect(unlimited.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		Expect(na.GetFinalizers()).To(ContainElement(runtimev1alpha1.FinalizerCellAgent))

		Expect(unlimited.Delete(ctx, na)).To(Succeed())
		for range 5 { // its provider, once the cell agent lets go
			w.play(ctx)
			reconcile()
		}
		Expect(unlimited.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		Expect(na.GetFinalizers()).To(ConsistOf(runtimev1alpha1.FinalizerDelegation), "it is on its assignment's record, and goes with that")
	})

	It("releases what a Complete Fence covers when the Machine is deleted in the foreground, its Fence gone first", func() {
		na := fencedAndWaiting()

		By("deleting the Machine in the foreground: the garbage collector deletes its dependents first, the Fence among them")
		Expect(unlimited.Delete(ctx, live(), client.PropagationPolicy(metav1.DeletePropagationForeground))).To(Succeed())
		f := w.fence(ctx)
		Expect(unlimited.Delete(ctx, f)).To(Succeed())
		Expect(unlimited.Delete(ctx, na)).To(Succeed())
		Expect(unlimited.Delete(ctx, first())).To(Succeed())

		gone(na)
		w.lift(ctx, f)
		gone(f)
		// No garbage collector runs here to remove foregroundDeletion: the
		// Machine is let go, and its foreground deletion still waits for the
		// garbage collector. Dropping FinalizerRelease must not drop that
		// unowned entry with it, as an apply that carries no finalizer would.
		Expect(live().Finalizers).To(ConsistOf(metav1.FinalizerDeleteDependents))
	})

	It("lets no Fence go that the cache shows incomplete while the apiserver has it Complete", func() {
		recoverIt()
		settle(3)
		f, na := w.fence(ctx), grant()
		Expect(lifecycle.Complete(f)).To(BeFalse())
		By("completing it on the server, and ending the range by it, and the cache showing it as it was")
		enforce()
		settle(2)
		reader.FreezeFence(f)
		Expect(lifecycle.Complete(w.fence(ctx))).To(BeTrue())
		Expect(phase()).To(Equal(runtimev1alpha1.DelegationPhaseRevoked))

		By("deleting the Machine")
		Expect(unlimited.Delete(ctx, live())).To(Succeed())
		for range 3 {
			reconcile() // the Fence's change, once the cache has it, brings the next one
		}
		Expect(w.fence(ctx).Finalizers).To(ContainElement(lifecycle.FinalizerRelease),
			"a Complete Fence the cache showed incomplete was let go while a grant it covers is held")
		Expect(live().Finalizers).To(ContainElement(lifecycle.FinalizerRelease), "the Machine went before what its Fence covers")

		By("thawing the cache: the covered grant is released, then the Fence and the Machine")
		reader.Thaw()
		gone(na)
		Expect(w.machine(ctx)).To(BeNil())
		w.lift(ctx, w.fence(ctx))
		settle(2)
		noFence()
	})

	It("lets a Fence go whose Machine is gone, once what it covers is released", func() {
		na, f := fencedAndWaiting(), w.fence(ctx)

		By("forcing the Machine away without its release, as an operator removing its finalizer does")
		m := live()
		Expect(unlimited.Delete(ctx, m)).To(Succeed())
		w.change(ctx, func(m *computev1alpha1.Machine) { m.Finalizers = nil })
		Expect(w.machine(ctx)).To(BeNil())

		Expect(unlimited.Delete(ctx, f)).To(Succeed())
		Expect(unlimited.Delete(ctx, na)).To(Succeed())
		gone(na)
		w.lift(ctx, f)
		gone(f)
	})

	It("rolls back no offline move whose range is being ended, though the cache does not show that", func() {
		w.annotate(ctx, computev1alpha1.AnnotationMigrate)
		for range 12 {
			reconcile()
			if m := live(); m.Status.Migration != nil && m.Status.Migration.Phase == computev1alpha1.MigrationPhaseStopping {
				break
			}
			_, err := (&instance.Reconciler{Client: indexed(unlimited), APIReader: unlimited}).Reconcile(ctx, ctrl.Request{NamespacedName: w.key("web")})
			Expect(err).NotTo(HaveOccurred())
			w.play(ctx)
		}
		By("its guest stopped, and nothing asking for the move any more")
		reader.FreezeInstance(first())
		w.change(ctx, func(m *computev1alpha1.Machine) { delete(m.Annotations, computev1alpha1.AnnotationMigrate) })
		Expect(live().Status.Migration).To(HaveValue(HaveField("Phase", computev1alpha1.MigrationPhaseStopping)))
		a := first()
		ends := a.DeepCopy()
		ends.Status.Delegation.Phase = runtimev1alpha1.DelegationPhaseRevoking
		Expect(unlimited.Status().Patch(ctx, ends, client.MergeFrom(a))).To(Succeed())

		settle(2)
		Expect(live().Status.Migration).To(HaveValue(HaveField("Phase", computev1alpha1.MigrationPhaseStopping)),
			"a move whose range is being ended runs forward: rolling it back would give the guest its power back")
	})
})

// complete marks f Complete under a manager of the test's.
func complete(ctx context.Context, f *runtimev1alpha1.Fence) {
	GinkgoHelper()
	Expect(unlimited.Status().Apply(ctx, runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).WithReason(runtimev1alpha1.ReasonEnforced).
		WithMessage("test").WithLastTransitionTime(metav1.Now()))), client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
}

// fenceReplaced is a reader after whose first read of a Fence during goes on. The read is
// answered as it was before.
type fenceReplaced struct {
	client.Reader
	during func()
}

func (r *fenceReplaced) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)
	if _, ok := obj.(*runtimev1alpha1.Fence); ok && r.during != nil {
		during := r.during
		r.during = nil
		during()
	}
	return err
}
