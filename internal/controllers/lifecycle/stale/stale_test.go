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
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/testenv"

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
	// instanceUID is the UID of web.e1, which a grant of it names.
	instanceUID := func() types.UID {
		inst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), inst)).To(Succeed())
		return inst.UID
	}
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

	// placeInstance creates web's instance web.e1, changed by mutate when it is not
	// nil, in a cell that is Connected, as the instance controller and the scheduler
	// would have left it.
	placeInstance := func(mutate func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
		cell := testenv.CreateCell(ctx, k8sClient, ns.Name, nil)
		DeferCleanup(k8sClient.Delete, ctx, cell)
		cell.Status.Conditions = append(cell.Status.Conditions, metav1.Condition{Type: computev1alpha1.ConditionConnected, Status: metav1.ConditionTrue,
			Reason: "Test", LastTransitionTime: metav1.Now()})
		Expect(k8sClient.Status().Update(ctx, cell)).To(Succeed())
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
				CellRef:    &runtimev1alpha1.CellObjectReference{Name: cell.Name, UID: cell.UID},
			},
		}
		if mutate != nil {
			mutate(inst)
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		return inst
	}
	// newInstance is placeInstance, and the cell asks for the recovery from a lost host.
	newInstance := func(mutate func(*runtimev1alpha1.MachineInstance)) {
		inst := placeInstance(mutate)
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
	// advancesLater has web wait an hour before it leaves an epoch that is fenced, as if
	// it had moved on again and again.
	advancesLater := func() {
		got := live()
		got.Status.LastRecovery = &computev1alpha1.MachineRecoveryRecord{EndedAt: metav1.Now(), AdvancedAt: metav1.NewTime(time.Now().Add(time.Hour))}
		Expect(k8sClient.Status().Update(ctx, got)).To(Succeed())
	}
	noFence := func() {
		err := k8sClient.Get(ctx, key("web.e1"), &runtimev1alpha1.Fence{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no Fence of epoch 1, got %v", err)
	}

	It("sees a lost host that only an instance past the cache reports, and recovers an epoch whose instance is gone like any other", func() {
		newInstance(nil)
		reader.HideInstances()
		reconcile() // closes the epoch
		Expect(live().Status.Release).To(HaveValue(HaveField("Reason", computev1alpha1.ReleaseReasonHostLost)))
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "its instance is still there")
		noFence() // it had no grant, so there is nothing to cut off

		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(2)))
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

		reconcile() // closes the epoch
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the Fence the cache shows Complete is not the one on the server")
		Expect(recovery()).NotTo(BeNil())
		Expect(recovery().Reason).To(Equal(computev1alpha1.ReasonFencing))
		Expect(recovery().Message).To(ContainSubstring("waiting for: evpn"))
	})

	// newGrant creates web's network grant web.e1.eth0 of the evpn provider,
	// held by the broker's finalizer as a delivered grant is.
	newGrant := func() *runtimev1alpha1.NetworkAttachment {
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(m.UID),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
				runtimev1alpha1.LabelProvider:   "evpn",
			}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web.e1", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		// A grant names its instance's UID and is created only for an
		// existing instance: without web.e1, a stand-in that is gone once
		// the grant exists.
		inst := &runtimev1alpha1.MachineInstance{}
		err := k8sClient.Get(ctx, key("web.e1"), inst)
		standIn := apierrors.IsNotFound(err)
		if standIn {
			inst = &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: m.UID},
					Epoch: 1, Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
			}
			Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}
		na.Spec.InstanceUID = inst.UID
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		if standIn {
			Expect(k8sClient.Delete(ctx, inst)).To(Succeed())
			Eventually(k8sClient.Get).WithArguments(ctx, key("web.e1"), &runtimev1alpha1.MachineInstance{}).Should(Satisfy(apierrors.IsNotFound))
		}
		hold := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker)
		Expect(k8sClient.Apply(ctx, hold, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
		DeferCleanup(func() {
			release := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID)
			Expect(applyutil.IgnoreGone(k8sClient.Apply(ctx, release, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
		})
		return na
	}
	// enforce reports enforcer Enforced on the Fence web.e1, as it would.
	enforce := func(enforcer string) {
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		obj := runtimeac.Fence(f.Name, ns.Name).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithEnforcers(
			runtimeac.FenceEnforcerStatus().WithName(enforcer).WithPhase(runtimev1alpha1.FenceEnforcerEnforced).WithMessage("test").WithObservedGeneration(f.Generation)))
		Expect(provider.Status().Apply(ctx, obj, client.FieldOwner(runtimev1alpha1.FenceEnforcerFieldManager(enforcer)), client.ForceOwnership)).To(Succeed())
	}

	It("advances only from the Machine it read", func() {
		newInstance(nil)
		newGrant()
		By("fencing epoch 1")
		reconcile() // closes the epoch
		reconcile() // creates the Fence, which waits for evpn
		enforce("evpn")
		reconcile() // completes it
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

	It("derives the Fence from the grants the apiserver shows, not the cache's", func() {
		placeInstance(nil)
		By("the operator ordering the recovery, though the host is not lost")
		asked := live()
		metav1.SetMetaDataAnnotation(&asked.ObjectMeta, computev1alpha1.AnnotationRecover, "1")
		Expect(k8sClient.Update(ctx, asked)).To(Succeed())
		newGrant()
		Expect(k8sClient.Create(ctx, &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.data", Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(m.UID),
				runtimev1alpha1.LabelMachine:    "web",
				runtimev1alpha1.LabelEpoch:      "1",
				storagev1alpha1.LabelVolumeUID:  "v-data",
				storagev1alpha1.LabelVolumePool: "vpool-a",
			}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: "web.e1", InstanceUID: instanceUID(), Volume: "data",
				Epoch: 3, Mode: runtimev1alpha1.GrantModeActive,
			},
		})).To(Succeed())
		reader.HideGrants()

		reconcile()
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(f.Spec.Network).To(Equal(&runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 1, Interfaces: []string{"eth0"},
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}}}))
		Expect(f.Spec.Volumes).To(Equal([]runtimev1alpha1.FenceVolume{{VolumeUID: "v-data", UpToEpoch: 3, Pool: "vpool-a"}}))
		Expect(f.Spec.Enforcers).To(Equal([]string{"evpn", "volumepool/vpool-a"}), "grants the cache does not show yet are fenced all the same")
		Expect(lifecycle.Complete(f)).To(BeFalse())
	})

	It("takes an epoch for over without a Fence only once the apiserver shows no grant of it", func() {
		newInstance(nil)
		na := newGrant()
		reconcile() // closes the epoch
		Expect(live().Status.Release).To(HaveValue(HaveField("Reason", computev1alpha1.ReleaseReasonHostLost)))

		By("a cache that has not seen the grant, and an instance that is gone")
		reader.HideGrants()
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		reconcile()
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the epoch after it started while the apiserver still has a grant")
		noFence()

		By("the grant going")
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		release := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID)
		Expect(applyutil.IgnoreGone(k8sClient.Apply(ctx, release, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(na), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(2)))
	})

	It("closes the epoch of a lost host for good, and makes no Fence if the host is back before that and lets go", func() {
		newInstance(nil)
		na := newGrant()
		reconcile() // closes the epoch
		Expect(live().Status.Release).To(HaveValue(HaveField("Reason", computev1alpha1.ReleaseReasonHostLost)))
		noFence()

		By("the host coming back, with the grant still on it")
		back := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(instanceUID()).WithStatus(runtimeac.MachineInstanceStatus().WithState(runtimev1alpha1.InstanceStateRunning))
		Expect(k8sClient.Status().Apply(ctx, back, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		for range 3 {
			reconcile()
		}
		noFence()
		Expect(live().Status.Epoch).To(Equal(int64(1)), "the host has not let go yet")
		Expect(live().Status.Release).NotTo(BeNil())
		Expect(recovery()).To(HaveValue(HaveField("Reason", computev1alpha1.ReasonReleasing)))

		By("the host letting go")
		release := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID)
		Expect(applyutil.IgnoreGone(k8sClient.Apply(ctx, release, client.FieldOwner(broker.FieldManager), client.ForceOwnership))).To(Succeed())
		Eventually(k8sClient.Get).WithArguments(ctx, client.ObjectKeyFromObject(na), &runtimev1alpha1.NetworkAttachment{}).Should(Satisfy(apierrors.IsNotFound))
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		reconcile()
		Expect(live().Status.Epoch).To(Equal(int64(2)))
		noFence()
	})

	It("completes only the Fence it evaluated", func() {
		newInstance(nil)
		By("a Fence without enforcers, not Complete yet, which the cache keeps showing")
		first := newFence(m.UID, nil)
		reader.FreezeFence(first)

		By("replacing it on the server")
		Expect(k8sClient.Delete(ctx, first)).To(Succeed())
		second := newFence(m.UID, nil)

		reconcile()
		Expect(k8sClient.Get(ctx, key("web.e1"), second)).To(Succeed())
		Expect(lifecycle.Complete(second)).To(BeFalse(), "the Complete meant for the Fence the cache showed landed on its replacement")
	})

	It("drops the broker's hold only from grants being deleted", func() {
		newInstance(nil)
		advancesLater()
		na := newGrant()
		reconcile() // closes the epoch
		reconcile() // creates the Fence, which waits for evpn
		enforce("evpn")
		reconcile() // completes it
		f := &runtimev1alpha1.Fence{}
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(lifecycle.Complete(f)).To(BeTrue())
		reconcile() // holds the fenced epoch, and releases what is being deleted
		Expect(recovery().Reason).To(Equal(computev1alpha1.ReasonBackingOff))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		Expect(na.DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerBroker)).To(BeTrue(),
			"a covered grant nobody deletes keeps the broker's hold")
	})

	// settle reconciles n times, as the events of what the passes write have it.
	settle := func(n int) {
		for range n {
			reconcile()
		}
	}

	It("holds a fenced Machine's deletion until the grants its Complete Fence covers are released", func() {
		newInstance(nil)
		newGrant()
		Expect(live().Finalizers).To(BeEmpty(), "a Machine without a Fence needs no release")
		reconcile() // closes the epoch
		noFence()
		Expect(live().Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "held from before the Fence exists")
		reconcile() // creates the Fence, which waits for evpn
		enforce("evpn")
		reconcile() // completes it
		reconcile() // advances
		Expect(live().Status.Epoch).To(Equal(int64(2)))

		By("deleting the Machine before the instance controller pruned epoch 1")
		Expect(k8sClient.Delete(ctx, live())).To(Succeed())
		settle(3)
		Expect(live().Finalizers).To(ConsistOf(lifecycle.FinalizerRelease), "held while its instance is there")
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		settle(3)
		err := k8sClient.Get(ctx, key("web.e1.eth0"), &runtimev1alpha1.NetworkAttachment{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the fenced epoch's grant, which no dead pool releases, is still there: %v", err)
		err = k8sClient.Get(ctx, key("web"), &computev1alpha1.Machine{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Machine goes once the release is done: %v", err)
		err = k8sClient.Get(ctx, key("web.e2"), &runtimev1alpha1.Fence{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "epoch 2 was fenced for the loss of epoch 1's host, which epoch 1's Fence cut off: %v", err)
	})

	// fencedAndWaiting fences epoch 1 of web, which has the broker-held grant
	// web.e1.eth0, and has web wait before it leaves that epoch.
	fencedAndWaiting := func() *runtimev1alpha1.NetworkAttachment {
		newInstance(nil)
		advancesLater()
		na := newGrant()
		reconcile() // closes the epoch
		reconcile() // creates the Fence, which waits for evpn
		enforce("evpn")
		reconcile() // completes it
		reconcile() // holds the fenced epoch
		Expect(recovery().Reason).To(Equal(computev1alpha1.ReasonBackingOff))
		return na
	}
	gone := func(obj client.Object) {
		err := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s is still there: %v", obj.GetName(), err)
	}

	It("lets no Machine go while its fenced epoch's instance may still get a grant", func() {
		fencedAndWaiting()
		Expect(k8sClient.Delete(ctx, live())).To(Succeed())
		settle(5)
		Expect(live().Status.Epoch).To(Equal(int64(1)))
		Expect(recovery().Message).To(ContainSubstring("waiting for the deletion of the instance web.e1"))
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		settle(3)
		gone(&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}})
	})

	It("releases what a Complete Fence covers when the Machine is deleted in the foreground, its Fence gone first", func() {
		na := fencedAndWaiting()

		By("deleting the Machine in the foreground: the garbage collector deletes its dependents first, the Fence among them")
		Expect(k8sClient.Delete(ctx, live(), client.PropagationPolicy(metav1.DeletePropagationForeground))).To(Succeed())
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		settle(5)

		gone(&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0"}})
		gone(&runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})
		// No garbage collector runs here to remove foregroundDeletion: the
		// Machine is let go, and its foreground deletion still waits for the
		// garbage collector. Dropping FinalizerRelease must not drop that
		// unowned entry with it, as an apply that carries no finalizer would.
		Expect(live().Finalizers).To(ConsistOf(metav1.FinalizerDeleteDependents))
	})

	It("lets no Fence go that the cache shows incomplete while the apiserver has it Complete", func() {
		f := newFence(m.UID, func(f *runtimev1alpha1.Fence) {
			f.Spec.Network = &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 1, Interfaces: []string{"eth0"}}
			f.Spec.Enforcers = []string{"evpn"}
		})
		na := newGrant()
		By("holding the Fence and the Machine, as the lifecycle controller does")
		Expect(k8sClient.Apply(ctx, runtimeac.Fence(f.Name, ns.Name).WithUID(f.UID).WithFinalizers(lifecycle.FinalizerRelease),
			client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Apply(ctx, computeac.Machine("web", ns.Name).WithUID(m.UID).WithFinalizers(lifecycle.FinalizerRelease),
			client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())

		By("freezing the Fence incomplete, then completing it on the server")
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(lifecycle.Complete(f)).To(BeFalse())
		reader.FreezeFence(f)
		enforce("evpn")
		completeAsTest(f)

		By("deleting the Machine")
		Expect(k8sClient.Delete(ctx, live())).To(Succeed())
		res := reconcile()
		Expect(res.RequeueAfter).To(Equal(time.Second), "the Fence the cache showed is looked at again shortly")
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(f.Finalizers).To(ContainElement(lifecycle.FinalizerRelease),
			"a Complete Fence the cache showed incomplete was let go while a grant it covers is held")
		Expect(live().Finalizers).To(ContainElement(lifecycle.FinalizerRelease), "the Machine went before what its Fence covers")

		By("thawing the cache: the covered grant is released, then the Fence and the Machine")
		reader.Thaw()
		settle(5)
		gone(na)
		gone(&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}})
		Expect(k8sClient.Get(ctx, key("web.e1"), f)).To(Succeed())
		Expect(f.Finalizers).NotTo(ContainElement(lifecycle.FinalizerRelease))
	})

	It("drops the broker's finalizer from a covered grant being deleted, whichever manager owns it", func() {
		na := fencedAndWaiting()
		By("handing the finalizer's ownership to another manager")
		Expect(k8sClient.Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker),
			client.FieldOwner("test-other-broker"), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID),
			client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		Expect(na.Finalizers).To(ConsistOf(runtimev1alpha1.FinalizerBroker))

		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		settle(3)
		gone(na)
	})

	It("lets a Fence go whose Machine is gone, once what it covers is released", func() {
		na := fencedAndWaiting()

		By("forcing the Machine away without its release, as an operator removing its finalizer does")
		Expect(k8sClient.Delete(ctx, live())).To(Succeed())
		forced := live()
		patch := client.MergeFrom(forced.DeepCopy())
		forced.Finalizers = nil
		Expect(k8sClient.Patch(ctx, forced, patch)).To(Succeed())
		gone(&computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"}})

		Expect(k8sClient.Delete(ctx, &runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})).To(Succeed())
		Expect(k8sClient.Delete(ctx, na)).To(Succeed())
		settle(5)

		gone(&runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0"}})
		gone(&runtimev1alpha1.Fence{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"}})
	})
})

var _ = Describe("an offline migration under a stale cache", func() {
	ctx := context.Background()

	It("rolls back no offline attempt whose epoch the apiserver shows released, though the cache does not", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
		key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

		By("a Machine at epoch 1 whose offline attempt to epoch 2 is Stopping, its source running, and nothing asking for it any more")
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		epoch := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(1))
		Expect(k8sClient.Status().Apply(ctx, epoch, client.FieldOwner(instance.EpochFieldManager), client.ForceOwnership)).To(Succeed())
		attempt := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithMigration(
			computeac.MachineMigrationStatus().WithTargetEpoch(2).WithLastAttemptEpoch(2).WithSourceEpoch(1).
				WithPhase(computev1alpha1.MigrationPhaseStopping).WithMode(computev1alpha1.MigrationModeOffline).
				WithTrigger(computev1alpha1.MigrationTriggerManual).WithStartTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, attempt, client.FieldOwner(lifecycle.MigrationFieldManager), client.ForceOwnership)).To(Succeed())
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
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())

		By("the release of epoch 1, which the cache has not seen")
		live := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, key("web"), live)).To(Succeed())
		reader := newStaleClient(k8sClient)
		reader.Freeze(live)
		released := lifecycle.ReleaseStatus(live, computev1alpha1.ReleaseReasonMigration, metav1.Now())
		Expect(k8sClient.Status().Apply(ctx, released, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())
		r := &lifecycle.Reconciler{Client: reader, APIReader: k8sClient}

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "looked at again once the cache shows the release")
		Expect(k8sClient.Get(ctx, key("web"), live)).To(Succeed())
		Expect(live.Status.Migration.Phase).To(Equal(computev1alpha1.MigrationPhaseStopping),
			"a released offline attempt runs forward: rolling it back would give the source its power back")
		Expect(live.Status.Release).NotTo(BeNil())
	})
})

var _ = Describe("a live migration under a stale cache", func() {
	ctx := context.Background()
	const endpoint, attemptID = "fake://web.e2", "attempt-1"
	var (
		ns     *corev1.Namespace
		m      *computev1alpha1.Machine
		reader *staleClient
		r      *lifecycle.Reconciler
	)

	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }
	reconcile := func() {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key("web")})
		Expect(err).NotTo(HaveOccurred())
	}
	live := func() *computev1alpha1.Machine {
		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, key("web"), got)).To(Succeed())
		return got
	}
	source := func() *runtimev1alpha1.MachineInstance {
		got := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, key("web.e1"), got)).To(Succeed())
		return got
	}
	// attempt is web's live attempt from epoch 1 to epoch 2 in phase,
	// started now, that handed the source the endpoint.
	attempt := func(phase computev1alpha1.MigrationPhase) *computev1alpha1.MachineMigrationStatus {
		return &computev1alpha1.MachineMigrationStatus{
			Phase: phase, Mode: computev1alpha1.MigrationModeLive, Trigger: computev1alpha1.MigrationTriggerManual,
			TargetEpoch: 2, LastAttemptEpoch: 2, SourceEpoch: 1, HandedOff: endpoint, AttemptID: attemptID, StartTime: ptr.To(metav1.Now()),
		}
	}
	// setAttempt writes st as web's migration status, and the Migration
	// condition the lifecycle controller writes for it.
	setAttempt := func(st *computev1alpha1.MachineMigrationStatus, c metav1.Condition) {
		got := live()
		got.Status.Migration = st
		c.Type, c.LastTransitionTime = computev1alpha1.ConditionMigration, metav1.Now()
		meta.SetStatusCondition(&got.Status.Conditions, c)
		Expect(k8sClient.Status().Update(ctx, got)).To(Succeed())
	}
	// handOff applies spec.migration to the source as the lifecycle
	// controller does.
	handOff := func(withdrawn bool) {
		mig := runtimeac.InstanceMigration().WithTargetEndpoint(endpoint).WithAttemptID(attemptID)
		if withdrawn {
			mig.WithWithdrawn(true)
		}
		obj := runtimeac.MachineInstance("web.e1", ns.Name).WithUID(source().UID).WithSpec(runtimeac.MachineInstanceSpec().WithMigration(mig))
		Expect(k8sClient.Apply(ctx, obj, client.FieldOwner(lifecycle.MigrationFieldManager), client.ForceOwnership)).To(Succeed())
	}

	// BeforeEach makes the Machine web at epoch 1, asked to migrate, and its
	// running source instance web.e1, which has not been handed an endpoint.
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "lifecycle-stale-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)

		m = &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web", Annotations: map[string]string{computev1alpha1.AnnotationMigrate: "1"}},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		epoch := computeac.Machine("web", ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().WithEpoch(1))
		Expect(k8sClient.Status().Apply(ctx, epoch, client.FieldOwner(instance.EpochFieldManager), client.ForceOwnership)).To(Succeed())
		Expect(k8sClient.Create(ctx, &runtimev1alpha1.MachineInstance{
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
		})).To(Succeed())

		reader = newStaleClient(k8sClient)
		r = &lifecycle.Reconciler{Client: reader, APIReader: k8sClient}
	})

	It("hands no endpoint again from a stale Machine still Migrating, undoing its withdrawal", func() {
		By("a Migrating attempt, and a source whose cache does not show the hand-off yet")
		migrating := attempt(computev1alpha1.MigrationPhaseMigrating)
		setAttempt(migrating, lifecycle.MigrationProgress(migrating))
		stale := live()
		unhanded := source()

		By("the attempt cancelled, rolling back with the endpoint withdrawn")
		rolling := attempt(computev1alpha1.MigrationPhaseRollingBack)
		rolling.Message = "cancelled: nothing asks for the migration any more"
		setAttempt(rolling, lifecycle.MigrationProgress(rolling))
		handOff(true)

		By("a pass that reads both from before")
		reader.Freeze(stale)
		reader.FreezeInstance(unhanded)
		reconcile()
		Expect(source().Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attemptID, Withdrawn: true}),
			"the source still answers for the withdrawn endpoint")
		Expect(live().Status.Migration.Phase).To(Equal(computev1alpha1.MigrationPhaseRollingBack))

		By("the hand-off still re-applied once the apiserver shows the attempt Migrating")
		setAttempt(migrating, lifecycle.MigrationProgress(migrating))
		reader.Freeze(live())
		reconcile()
		Expect(source().Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attemptID}))
	})

	It("clears the source's target endpoint once the attempt has ended", func() {
		ended := lifecycle.End(attempt(computev1alpha1.MigrationPhaseRollingBack), metav1.Now())
		setAttempt(ended, lifecycle.MigrationRolledBack("cancelled: nothing asks for the migration any more"))
		patch := client.MergeFrom(live())
		got := live()
		delete(got.Annotations, computev1alpha1.AnnotationMigrate)
		Expect(k8sClient.Patch(ctx, got, patch)).To(Succeed())
		handOff(true)

		reconcile()
		Expect(source().Spec.Migration).To(BeNil(), "no endpoint dangles after the attempt")
	})

	It("clears no endpoint from a stale Machine whose attempt the apiserver shows in progress", func() {
		ended := lifecycle.End(attempt(computev1alpha1.MigrationPhaseRollingBack), metav1.Now())
		setAttempt(ended, lifecycle.MigrationRolledBack("cancelled: nothing asks for the migration any more"))
		stale := live()
		migrating := attempt(computev1alpha1.MigrationPhaseMigrating)
		migrating.TargetEpoch, migrating.LastAttemptEpoch = 3, 3
		setAttempt(migrating, lifecycle.MigrationProgress(migrating))
		handOff(false)

		reader.Freeze(stale)
		reconcile()
		Expect(source().Spec.Migration).To(Equal(&runtimev1alpha1.InstanceMigration{TargetEndpoint: endpoint, AttemptID: attemptID}),
			"the hand-off of the attempt in progress stays")
	})
})
