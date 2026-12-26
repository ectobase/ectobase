// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"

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
			Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				Volumes: []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "root"}}}},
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

	It("rejects a malformed migrate or recover annotation, and a hint that names no cell", func() {
		machine := func(annotations map[string]string) *computev1alpha1.Machine {
			return &computev1alpha1.Machine{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, GenerateName: "web-", Annotations: annotations},
				Spec: computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
					Volumes: []computev1alpha1.MachineVolume{{Name: "root", VolumeRef: computev1alpha1.LocalObjectReference{Name: "root"}}}},
			}
		}
		for _, bad := range []map[string]string{
			{computev1alpha1.AnnotationMigrate: "01"},
			{computev1alpha1.AnnotationMigrate: "0"},
			{computev1alpha1.AnnotationMigrate: "1", computev1alpha1.AnnotationMigrateMode: "Fast"},
			{computev1alpha1.AnnotationMigrate: "1", computev1alpha1.AnnotationMigrateCell: "Cell_B"},
			{computev1alpha1.AnnotationRecover: "one"},
		} {
			err := k8sClient.Create(ctx, machine(bad))
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "create with %v: expected Invalid, got %v", bad, err)
		}

		m := machine(map[string]string{
			computev1alpha1.AnnotationMigrate: "1", computev1alpha1.AnnotationMigrateMode: "Offline",
			computev1alpha1.AnnotationMigrateCell: "cell-b",
		})
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		By("an update that makes a hint invalid")
		m.Annotations[computev1alpha1.AnnotationMigrateCell] = "cell-b.example"
		err := k8sClient.Update(ctx, m)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "an invalid cell hint on update: expected Invalid, got %v", err)

		By("a status whose attempt carries a hint that names no cell")
		Expect(k8sClient.Status().Apply(ctx, computeac.Machine(m.Name, ns.Name).WithUID(m.UID).
			WithStatus(computeac.MachineStatus().WithEpoch(1)), client.FieldOwner("test-lifecycle"), client.ForceOwnership)).To(Succeed())
		attempt := func(cell string) *computeac.MachineApplyConfiguration {
			return computeac.Machine(m.Name, ns.Name).WithUID(m.UID).WithStatus(computeac.MachineStatus().
				WithMigration(computeac.MachineMigrationStatus().WithTargetEpoch(2).WithLastAttemptEpoch(2).WithSourceEpoch(1).
					WithPhase(computev1alpha1.MigrationPhasePreparing).WithMode(computev1alpha1.MigrationModeLive).
					WithTrigger(computev1alpha1.MigrationTriggerManual).WithTargetCell(cell)))
		}
		err = k8sClient.Status().Apply(ctx, attempt("cell_b"), client.FieldOwner("test-migration"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "an invalid status.migration.targetCell: expected Invalid, got %v", err)
		Expect(k8sClient.Status().Apply(ctx, attempt("cell-b"), client.FieldOwner("test-migration"), client.ForceOwnership)).To(Succeed())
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

	// What central has of a live migration between cells: the assignment that it goes to,
	// and its base grants. test/cell has the target of a move inside a cell.
	It("carries an assignment's migration fields, and a base grant's source and live migration", func() {
		from := &runtimev1alpha1.DelegationSource{AssignmentUID: "a-uid"}
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2", Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
				Epoch:      2,
				Role:       runtimev1alpha1.RoleAssignment,
				CellRef:    cellA,
				Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 2 + runtimev1alpha1.DelegatedEpochs, From: from},
				Migration:  &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"},
				Class: runtimev1alpha1.InstanceClass{Name: "small",
					Migration: &runtimev1alpha1.InstanceClassMigration{Modes: []runtimev1alpha1.MigrationMode{runtimev1alpha1.MigrationModeLive}}},
				MigrationGroup: "rack-a",
			},
		}
		Expect(k8sClient.Create(ctx, inst)).To(Succeed())
		inst.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing, Subjects: &runtimev1alpha1.DelegatedSubjects{
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0"}}},
			Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v-root", Pool: "ssd", UpToEpoch: inst.Spec.Delegation.UpToEpoch}}}}
		Expect(k8sClient.Status().Update(ctx, inst)).To(Succeed())
		report := runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).WithStatus(runtimeac.MachineInstanceStatus().
			WithHostCapabilities(runtimev1alpha1.HostCapabilityLiveMigration).
			WithHostMigrationGroup("rack-a").
			WithHostDraining(true))
		Expect(k8sClient.Status().Apply(ctx, report, client.FieldOwner("test-broker"), client.ForceOwnership)).To(Succeed())
		gotInst := &runtimev1alpha1.MachineInstance{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(inst), gotInst)).To(Succeed())
		Expect(gotInst.Spec.Delegation.From).To(Equal(from))
		Expect(gotInst.Spec.MigrationGroup).To(Equal("rack-a"))
		Expect(gotInst.Spec.Migration.ReceiveAttemptID).To(Equal("a1"))
		Expect(gotInst.Spec.Class.Migration.Modes).To(ConsistOf(runtimev1alpha1.MigrationModeLive))
		Expect(gotInst.Status.HostCapabilities).To(ConsistOf(runtimev1alpha1.HostCapabilityLiveMigration))
		Expect(gotInst.Status.HostMigrationGroup).To(Equal("rack-a"))
		Expect(gotInst.Status.HostDraining).To(BeTrue())

		delegated := func(grant types.UID) *runtimev1alpha1.EpochDelegation {
			return &runtimev1alpha1.EpochDelegation{UpToEpoch: inst.Spec.Delegation.UpToEpoch,
				From: &runtimev1alpha1.DelegationSource{AssignmentUID: "a-uid", GrantUID: grant}}
		}
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0", Labels: map[string]string{runtimev1alpha1.LabelProvider: "evpn"}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e2", InstanceUID: inst.UID, Interface: "eth0",
				Epoch: 2, Mode: runtimev1alpha1.GrantModeActive, CellRef: cellA, Delegation: delegated("na-uid")},
		}
		Expect(k8sClient.Create(ctx, na)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithLiveMigration(true)), client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())
		gotNA := &runtimev1alpha1.NetworkAttachment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(na), gotNA)).To(Succeed())
		Expect(gotNA.Status.LiveMigration).To(BeTrue())
		Expect(gotNA.Spec.Delegation).To(Equal(delegated("na-uid")))
		va := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.root", Labels: map[string]string{
				storagev1alpha1.LabelVolumeUID: "v-root", storagev1alpha1.LabelVolumePool: "ssd"}},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "web-root"},
				InstanceName: "web.e2", InstanceUID: inst.UID, Volume: "root", Epoch: 2, Mode: runtimev1alpha1.GrantModeActive,
				CellRef: cellA, Delegation: delegated("va-uid")},
		}
		Expect(k8sClient.Create(ctx, va)).To(Succeed())
		Expect(k8sClient.Status().Apply(ctx, runtimeac.VolumeAttachment(va.Name, ns.Name).WithUID(va.UID).
			WithStatus(runtimeac.VolumeAttachmentStatus().WithLiveMigration(true)), client.FieldOwner("test-provider"), client.ForceOwnership)).To(Succeed())
		gotVA := &runtimev1alpha1.VolumeAttachment{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(va), gotVA)).To(Succeed())
		Expect(gotVA.Status.LiveMigration).To(BeTrue())
		Expect(gotVA.Spec.Delegation).To(Equal(delegated("va-uid")))

		By("refusing a promotion of a base grant, and a migration group that is no label value")
		err := k8sClient.Status().Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).
			WithStatus(runtimeac.NetworkAttachmentStatus().WithPromotedEpoch(2)), client.FieldOwner("test-provider"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a promoted interface: expected Invalid, got %v", err)
		err = k8sClient.Status().Apply(ctx, runtimeac.VolumeAttachment(va.Name, ns.Name).WithUID(va.UID).
			WithStatus(runtimeac.VolumeAttachmentStatus().WithPromotedEpoch(2)), client.FieldOwner("test-provider"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a promoted volume: expected Invalid, got %v", err)
		err = k8sClient.Status().Apply(ctx, runtimeac.MachineInstance(inst.Name, ns.Name).WithUID(inst.UID).
			WithStatus(runtimeac.MachineInstanceStatus().WithHostMigrationGroup("rack a")), client.FieldOwner("test-broker"), client.ForceOwnership)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a host migration group with a space: expected Invalid, got %v", err)
	})

	It("grants nothing to an instance that is no assignment", func() {
		target := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2"},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 2,
				Role: runtimev1alpha1.RoleMigrationTarget, CellRef: cellA, AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: "web.e1", UID: "a-uid"},
				Migration: &runtimev1alpha1.InstanceMigration{ReceiveAttemptID: "a1"}, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
		}
		Expect(k8sClient.Create(ctx, target)).To(Succeed())
		err := k8sClient.Create(ctx, &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e2.eth0"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e2", InstanceUID: target.UID, Interface: "eth0",
				Epoch: 2, Mode: runtimev1alpha1.GrantModeMigrationTarget, CellRef: cellA,
				AssignmentRef: &runtimev1alpha1.GrantAssignmentReference{Name: "web.e1", UID: "a-uid", GrantUID: "na-uid"}},
		})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "expected Forbidden, got %v", err)
		Expect(err).To(MatchError(ContainSubstring("is no assignment")))
	})
})
