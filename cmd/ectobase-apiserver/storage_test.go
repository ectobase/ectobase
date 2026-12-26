// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	storageac "github.com/ectobase/ectobase/client-go/applyconfigurations/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("storage", func() {
	ctx := envtest.Context()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "storage-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	newVolume := func(name string) *storagev1alpha1.Volume {
		return &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "standard"},
				Size:           resource.MustParse("10Gi"),
			},
		}
	}

	It("serves cluster-scoped VolumeClasses and validates them", func() {
		class := &storagev1alpha1.VolumeClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "class-"},
			Spec: storagev1alpha1.VolumeClassSpec{
				Provisioner:    "ceph.ectobase.dev",
				Parameters:     map[string]string{"pool": "rbd"},
				AllowExpansion: true,
			},
		}
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, class)
		Expect(class.Namespace).To(BeEmpty())

		err := k8sClient.Create(ctx, &storagev1alpha1.VolumeClass{ObjectMeta: metav1.ObjectMeta{GenerateName: "class-"}})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a class without a provisioner: expected Invalid, got %v", err)
	})

	It("serves cluster-scoped VolumePools with a status subresource and generation tracking", func() {
		pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{GenerateName: "vpool-"}, Spec: storagev1alpha1.VolumePoolSpec{IdentityRef: providerRef}}
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, pool)
		Expect(pool.Namespace).To(BeEmpty())
		Expect(pool.Generation).To(Equal(int64(1)))

		pool.Status = storagev1alpha1.VolumePoolStatus{
			Classes: []storagev1alpha1.VolumePoolClassStatus{{Name: "standard"}},
			Capacity: storagev1alpha1.VolumePoolCapacity{
				Total:     resource.MustParse("100Gi"),
				Allocated: resource.MustParse("0"),
				Available: resource.MustParse("100Gi"),
			},
			ReachableFrom: &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}},
			Conditions: []metav1.Condition{{
				Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: storagev1alpha1.ReasonReady,
				LastTransitionTime: metav1.Now(), ObservedGeneration: 1,
			}},
		}
		Expect(provider.Status().Update(ctx, pool)).To(Succeed())

		got := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), got)).To(Succeed())
		Expect(got.Status.Classes).To(ConsistOf(storagev1alpha1.VolumePoolClassStatus{Name: "standard"}))
		Expect(got.Status.Capacity.Available.String()).To(Equal("100Gi"))
		Expect(got.Status.ReachableFrom.MatchLabels).To(HaveKeyWithValue("zone", "a"))
		Expect(got.Generation).To(Equal(int64(1)), "a status update does not bump the generation")
	})

	It("merges the status applies of the Volume's three writers", func() {
		vol := newVolume("data")
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		Expect(vol.Generation).To(Equal(int64(1)))

		apply := func(manager string, status *storageac.VolumeStatusApplyConfiguration) {
			obj := storageac.Volume(vol.Name, ns.Name).WithUID(vol.UID).WithStatus(status)
			Expect(k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)).To(Succeed())
		}
		condition := func(t string) *metav1ac.ConditionApplyConfiguration {
			return metav1ac.Condition().WithType(t).WithStatus(metav1.ConditionTrue).WithReason(t).WithMessage(t).
				WithObservedGeneration(1).WithLastTransitionTime(metav1.Now())
		}
		apply("test-volume-scheduler", storageac.VolumeStatus().
			WithVolumePoolRef(storageac.LocalObjectReference().WithName("vpool-a")).
			WithConditions(condition(storagev1alpha1.ConditionScheduled)))
		apply("test-volumeprovider", storageac.VolumeStatus().
			WithPhase(storagev1alpha1.VolumePhaseAvailable).
			WithCapacity(resource.MustParse("10Gi")).
			WithHandle("h").
			WithConditions(condition(storagev1alpha1.ConditionReady)))
		apply("test-instance-controller", storageac.VolumeStatus().WithAttachmentEpoch(3))
		apply("test-volumeprovider", storageac.VolumeStatus().
			WithPhase(storagev1alpha1.VolumePhaseAvailable).
			WithCapacity(resource.MustParse("10Gi")).
			WithHandle("h2").
			WithConditions(condition(storagev1alpha1.ConditionReady)))

		got := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), got)).To(Succeed())
		Expect(got.Status.VolumePoolRef).NotTo(BeNil())
		Expect(got.Status.VolumePoolRef.Name).To(Equal("vpool-a"))
		Expect(got.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		Expect(got.Status.Handle).To(Equal("h2"))
		Expect(got.Status.AttachmentEpoch).To(Equal(int64(3)))
		Expect(got.Status.Conditions).To(HaveLen(2), "Scheduled and Ready, from two writers")

		By("rejecting a counter apply guarded by a stale resourceVersion")
		stale := storageac.Volume(vol.Name, ns.Name).WithResourceVersion(vol.ResourceVersion).
			WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(4))
		err := k8sClient.Status().Apply(ctx, stale, client.FieldOwner("test-instance-controller"), client.ForceOwnership)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "expected Conflict, got %v", err)
	})

	It("clears a Volume's holder by a write without it, and gives the Volume to another Machine only after that", func() {
		vol := newVolume("data")
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		apply := func(status *storageac.VolumeStatusApplyConfiguration) error {
			return k8sClient.Status().Apply(ctx, storageac.Volume(vol.Name, ns.Name).WithStatus(status), client.FieldOwner("test-instance-controller"), client.ForceOwnership)
		}
		holder := func() *storagev1alpha1.VolumeHolder {
			got := &storagev1alpha1.Volume{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), got)).To(Succeed())
			return got.Status.Holder
		}
		a, b := storageac.VolumeHolder().WithName("a").WithUID("a-uid"), storageac.VolumeHolder().WithName("b").WithUID("b-uid")
		Expect(apply(storageac.VolumeStatus().WithHolder(a).WithAttachmentEpoch(3))).To(Succeed())
		Expect(apply(storageac.VolumeStatus().WithHolder(b).WithAttachmentEpoch(6))).To(MatchError(ContainSubstring("a holder is cleared, not replaced")))
		Expect(holder()).To(Equal(&storagev1alpha1.VolumeHolder{Name: "a", UID: "a-uid"}))
		of := func(machine string) int {
			vols := &storagev1alpha1.VolumeList{}
			Expect(k8sClient.List(ctx, vols, client.InNamespace(ns.Name), client.MatchingFields{storagev1alpha1.VolumeHolderField: machine})).To(Succeed())
			return len(vols.Items)
		}
		Expect(of("a")).To(Equal(1))
		Expect(of("b")).To(BeZero())
		Expect(apply(storageac.VolumeStatus().WithAttachmentEpoch(3))).To(Succeed())
		Expect(holder()).To(BeNil())
		Expect(apply(storageac.VolumeStatus().WithHolder(b).WithAttachmentEpoch(6))).To(Succeed())
	})

	It("refuses a Volume that is created with a status", func() {
		vol := newVolume("data")
		vol.Status.AttachmentEpoch = 7
		Expect(k8sClient.Create(ctx, vol)).To(MatchError(ContainSubstring("created without a status")))
	})

	It("lets a Volume grow but not shrink or change its class, and tracks its generation", func() {
		vol := newVolume("data")
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())

		vol.Spec.Size = resource.MustParse("20Gi")
		Expect(k8sClient.Update(ctx, vol)).To(Succeed())
		Expect(vol.Generation).To(Equal(int64(2)))

		vol.Spec.AccessMode = storagev1alpha1.AccessModeSingleWriter
		Expect(k8sClient.Update(ctx, vol)).To(Succeed(), "an empty access mode is SingleWriter")

		shrunk := vol.DeepCopy()
		shrunk.Spec.Size = resource.MustParse("5Gi")
		err := k8sClient.Update(ctx, shrunk)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "shrinking: expected Invalid, got %v", err)

		reclassed := vol.DeepCopy()
		reclassed.Spec.VolumeClassRef.Name = "fast"
		err = k8sClient.Update(ctx, reclassed)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "changing the class: expected Invalid, got %v", err)
	})

	It("rejects an invalid Volume", func() {
		zero := newVolume("zero")
		zero.Spec.Size = resource.MustParse("0")
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, zero))).To(BeTrue())

		dotted := newVolume("data.1")
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, dotted))).To(BeTrue(), "Volume names are DNS labels")
	})

	It("keeps a Volume's source, validates it, and never lets it change", func() {
		vol := newVolume("imported")
		vol.Spec.Source = &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{
			Reference:     "registry.example.com/disks/ubuntu:24.04",
			PullSecretRef: &storagev1alpha1.LocalObjectReference{Name: "regcred"},
		}}
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		got := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), got)).To(Succeed())
		Expect(got.Spec.Source).NotTo(BeNil())
		Expect(got.Spec.Source.Image.Reference).To(Equal("registry.example.com/disks/ubuntu:24.04"))
		Expect(got.Spec.Source.Image.PullSecretRef.Name).To(Equal("regcred"))

		changed := got.DeepCopy()
		changed.Spec.Source.Image.Reference = "registry.example.com/disks/ubuntu:26.04"
		err := k8sClient.Update(ctx, changed)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a changed source: expected Invalid, got %v", err)
		dropped := got.DeepCopy()
		dropped.Spec.Source = nil
		err = k8sClient.Update(ctx, dropped)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a removed source: expected Invalid, got %v", err)

		plain := newVolume("plain")
		Expect(k8sClient.Create(ctx, plain)).To(Succeed())
		plain.Spec.Source = got.Spec.Source.DeepCopy()
		err = k8sClient.Update(ctx, plain)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "an added source: expected Invalid, got %v", err)

		untagged := newVolume("untagged")
		untagged.Spec.Source = &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: "registry.example.com/disks/ubuntu"}}
		err = k8sClient.Create(ctx, untagged)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a reference without a tag or digest: expected Invalid, got %v", err)
	})

	It("keeps a VolumePool's capabilities and rejects a duplicate", func() {
		pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{GenerateName: "vpool-"}, Spec: storagev1alpha1.VolumePoolSpec{IdentityRef: providerRef}}
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, pool)

		pool.Status.Capabilities = []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
		Expect(provider.Status().Update(ctx, pool)).To(Succeed())
		got := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), got)).To(Succeed())
		Expect(got.Status.Capabilities).To(Equal([]string{"oci-disk"}))

		got.Status.Capabilities = []string{"oci-disk", "oci-disk"}
		err := provider.Status().Update(ctx, got)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a duplicate capability: expected Invalid, got %v", err)
	})

	// The volume of the grants below, as its assignment has it on record.
	volumeLabels := map[string]string{storagev1alpha1.LabelVolumeUID: "v-data", storagev1alpha1.LabelVolumePool: "ssd"}
	onRecord := runtimev1alpha1.FenceVolume{VolumeUID: "v-data", Pool: "ssd", UpToEpoch: testenv.DelegatedRange(4).UpToEpoch}

	It("lets a VolumeAttachment carry conditions and tracks its generation", func() {
		inst := createInstance(ctx, ns.Name, "web.e1", cellA, onRecord)
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root", Labels: volumeLabels},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef:    runtimev1alpha1.LocalObjectReference{Name: "data"},
				InstanceName: "web.e1",
				InstanceUID:  inst.UID,
				Volume:       "root",
				Epoch:        4,
				Mode:         runtimev1alpha1.GrantModeActive,
				Delegation:   testenv.DelegatedRange(4),
			},
		}
		Expect(k8sClient.Create(ctx, va)).To(Succeed())
		Expect(va.Generation).To(Equal(int64(1)))

		ready := runtimeac.VolumeAttachment(va.Name, ns.Name).WithUID(va.UID).WithStatus(runtimeac.VolumeAttachmentStatus().
			WithConditions(metav1ac.Condition().WithType(runtimev1alpha1.ConditionReady).WithStatus(metav1.ConditionFalse).
				WithReason(runtimev1alpha1.ReasonSuperseded).WithMessage("stale").WithObservedGeneration(1).
				WithLastTransitionTime(metav1.Now())))
		Expect(k8sClient.Status().Apply(ctx, ready, client.FieldOwner("test-volumeprovider"), client.ForceOwnership)).To(Succeed())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(va), va)).To(Succeed(), "the status apply moved the resourceVersion")
		va.Spec.CellRef = cellA
		Expect(k8sClient.Update(ctx, va)).To(Succeed())
		got := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(va), got)).To(Succeed())
		Expect(got.Generation).To(Equal(int64(2)))
		Expect(got.Status.Conditions).To(HaveLen(1), "a spec update keeps the status")
	})

	It("keeps a VolumeAttachment's epoch and Volume immutable, also under apply", func() {
		inst := createInstance(ctx, ns.Name, "web.e1", nil, onRecord)
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.root", Labels: volumeLabels},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}, InstanceName: "web.e1", InstanceUID: inst.UID,
				Volume: "root", Epoch: 4, Mode: runtimev1alpha1.GrantModeActive, Delegation: testenv.DelegatedRange(4),
			},
		}
		Expect(k8sClient.Create(ctx, va)).To(Succeed())

		reEpoched := va.DeepCopy()
		reEpoched.Spec.Epoch = 5
		err := k8sClient.Update(ctx, reEpoched)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a new epoch: expected Invalid, got %v", err)
		Expect(err.Error()).To(ContainSubstring("spec.epoch"))

		reVolumed := va.DeepCopy()
		reVolumed.Spec.VolumeRef.Name = "other"
		err = k8sClient.Update(ctx, reVolumed)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "another Volume: expected Invalid, got %v", err)

		apply := runtimeac.VolumeAttachment(va.Name, ns.Name).WithSpec(runtimeac.VolumeAttachmentSpec().
			WithVolumeRef(runtimeac.LocalObjectReference().WithName("data")).WithInstanceName("web.e1").WithInstanceUID(inst.UID).
			WithVolume("root").WithEpoch(6).WithMode(runtimev1alpha1.GrantModeActive).
			WithDelegation(runtimeac.EpochDelegation().WithUpToEpoch(testenv.DelegatedRange(4).UpToEpoch)))
		err = k8sClient.Apply(ctx, apply, client.FieldOwner("test-instance-controller"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a new epoch by apply: expected Invalid, got %v", err)
		Expect(err.Error()).To(ContainSubstring("spec.epoch"))

		got := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(va), got)).To(Succeed())
		Expect(got.Spec.Epoch).To(Equal(int64(4)))
		Expect(got.Spec.VolumeRef.Name).To(Equal("data"))
	})

	It("never lets a Volume's attachment epoch decrease", func() {
		vol := newVolume("data")
		Expect(k8sClient.Create(ctx, vol)).To(Succeed())
		counter := func(epoch int64) error {
			obj := storageac.Volume(vol.Name, ns.Name).WithUID(vol.UID).
				WithStatus(storageac.VolumeStatus().WithAttachmentEpoch(epoch))
			return k8sClient.Status().Apply(ctx, obj, client.FieldOwner("test-instance-controller"), client.ForceOwnership)
		}
		Expect(counter(3)).To(Succeed())
		Expect(counter(3)).To(Succeed(), "the same epoch again")

		err := counter(2)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a lower epoch: expected Invalid, got %v", err)

		By("rejecting an apply that drops the counter, which would remove it")
		drop := storageac.Volume(vol.Name, ns.Name).WithUID(vol.UID).
			WithStatus(storageac.VolumeStatus().WithHandle("h"))
		err = k8sClient.Status().Apply(ctx, drop, client.FieldOwner("test-instance-controller"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a removed epoch: expected Invalid, got %v", err)

		got := &storagev1alpha1.Volume{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vol), got)).To(Succeed())
		Expect(got.Status.AttachmentEpoch).To(Equal(int64(3)))
	})
})
