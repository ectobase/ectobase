// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("migration fields", func() {
	ctx := envtest.Context()

	var ns *corev1.Namespace
	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "migration-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, ns)
	})

	It("keeps a migration's target above the epoch, and its last attempt from going down", func() {
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		apply := func(manager string, status *computeac.MachineStatusApplyConfiguration) error {
			obj := computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(status)
			return k8sClient.Status().Apply(ctx, obj, client.FieldOwner(manager), client.ForceOwnership)
		}
		Expect(apply("test-lifecycle", computeac.MachineStatus().WithEpoch(1))).To(Succeed())
		attempt := func(target int64, phase computev1alpha1.MigrationPhase) *computeac.MachineStatusApplyConfiguration {
			return computeac.MachineStatus().WithMigration(computeac.MachineMigrationStatus().
				WithTargetEpoch(target).WithLastAttemptEpoch(target).WithSourceEpoch(1).WithPhase(phase).
				WithMode(computev1alpha1.MigrationModeLive).WithTrigger(computev1alpha1.MigrationTriggerManual))
		}

		Expect(apply("test-migration", attempt(2, computev1alpha1.MigrationPhasePreparing))).To(Succeed())
		err := apply("test-migration", attempt(1, computev1alpha1.MigrationPhasePreparing))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a target at the epoch: expected Invalid, got %v", err)

		By("switching over: the phase first, then the epoch, under the lifecycle controller's two managers")
		Expect(apply("test-migration", attempt(2, computev1alpha1.MigrationPhaseSwitchingOver))).To(Succeed())
		Expect(apply("test-lifecycle", computeac.MachineStatus().WithEpoch(2))).To(Succeed())

		By("ending the attempt, keeping its last epoch")
		ended := computeac.MachineStatus().WithMigration(computeac.MachineMigrationStatus().WithLastAttemptEpoch(2).WithSourceEpoch(1))
		Expect(apply("test-migration", ended)).To(Succeed())
		lowered := computeac.MachineStatus().WithMigration(computeac.MachineMigrationStatus().WithLastAttemptEpoch(1))
		err = apply("test-migration", lowered)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a lower last attempt: expected Invalid, got %v", err)

		got := &computev1alpha1.Machine{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), got)).To(Succeed())
		Expect(got.Status.Epoch).To(Equal(int64(2)))
		Expect(got.Status.Migration).To(Equal(&computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 2, SourceEpoch: 1}))
	})

	It("carries a class's migration modes, an empty list included, and a VolumeClass's live migration", func() {
		never := &computev1alpha1.MachineClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "pinned-"},
			Spec: computev1alpha1.MachineClassSpec{
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
				Migration: &computev1alpha1.MachineClassMigration{},
			},
		}
		Expect(k8sClient.Create(ctx, never)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, never)
		got := &computev1alpha1.MachineClass{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(never), got)).To(Succeed())
		Expect(got.Spec.Migration).NotTo(BeNil(), "an empty migration stanza means the class never migrates")
		Expect(got.Spec.Migration.Modes).To(BeEmpty())

		bad := never.DeepCopy()
		bad.ObjectMeta = metav1.ObjectMeta{GenerateName: "auto-"}
		bad.Spec.Migration.Modes = []computev1alpha1.MigrationMode{computev1alpha1.MigrationModeAuto}
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, bad))).To(BeTrue())

		vc := &storagev1alpha1.VolumeClass{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "dual-"},
			Spec:       storagev1alpha1.VolumeClassSpec{Provisioner: "fake", LiveMigration: true},
		}
		Expect(k8sClient.Create(ctx, vc)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, vc)
		gotVC := &storagev1alpha1.VolumeClass{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(vc), gotVC)).To(Succeed())
		Expect(gotVC.Spec.LiveMigration).To(BeTrue())
	})
})
