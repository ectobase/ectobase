// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The restore procedure's step 1 (cell allocation and fencing design §4.17,
// B7.4b.12 Step 5b, §7 #39 in its unit form), in a cell of its own: the
// restore marker and the barrier are cell-wide.
var _ = Describe("the restore barrier", Ordered, func() {
	var rc *testenv.Cell
	var radmin client.Client
	BeforeAll(func() {
		rc = testenv.StartCell()
		var err error
		radmin, err = client.New(rc.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
	})

	newHost := func(ctx context.Context) string {
		GinkgoHelper()
		h := &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "r-" + uuidShort(), Labels: map[string]string{runtimev1alpha1.LabelPool: "pool-a"}},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}}}
		Expect(radmin.Create(ctx, h)).To(Succeed())
		return h.Name
	}
	// cleared gives a new Host a record cleared as a running cell has it.
	cleared := func(ctx context.Context) string {
		GinkgoHelper()
		// A cell whose last restore completed: its marker removed.
		Eventually(func() error {
			cfg := &runtimev1alpha1.CellConfiguration{}
			if err := radmin.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg); err != nil {
				return err
			}
			if cfg.Spec.Restore == nil {
				return nil
			}
			cfg.Spec.Restore = nil
			return radmin.Update(ctx, cfg)
		}).WithContext(ctx).Should(Succeed())
		h := newHost(ctx)
		Expect(testenv.ReadyHost(ctx, radmin, h)).To(Succeed())
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		Expect(rec.Spec.Quarantine).To(BeNil())
		Expect(rec.Spec.RestorePending).To(BeFalse())
		return h
	}
	phase := func(ctx context.Context) runtimev1alpha1.CellRestorePhase {
		cfg := &runtimev1alpha1.CellConfiguration{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellConfigurationName}, cfg)).To(Succeed())
		if cfg.Spec.Restore == nil {
			return ""
		}
		return cfg.Spec.Restore.Phase
	}
	// barred is the names of the records behind the barrier: restorePending
	// and quarantined.
	barred := func(ctx context.Context) map[string]bool {
		recs := &runtimev1alpha1.HostAllocationList{}
		Expect(radmin.List(ctx, recs)).To(Succeed())
		out := map[string]bool{}
		for _, r := range recs.Items {
			if r.Spec.RestorePending && r.Spec.Quarantine != nil {
				out[r.Name] = true
			}
		}
		return out
	}
	establish := func(ctx context.Context, after func(hostscheduler.RestoreStep) error) error {
		return hostscheduler.EstablishRestore(ctx, radmin, hostscheduler.RestoreOptions{Reason: "restored from the 03:00 snapshot", After: after})
	}

	It("sets restorePending and a quarantine on every record, creates the missing ones, then is Established", func(ctx SpecContext) {
		a, b := cleared(ctx), newHost(ctx)
		Expect(establish(ctx, nil)).To(Succeed())
		Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablished))
		Expect(barred(ctx)).To(HaveKey(a), "a cleared record")
		Expect(barred(ctx)).To(HaveKey(b), "a Host without a record")
		rec := &runtimev1alpha1.HostAllocation{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: a}, rec)).To(Succeed())
		Expect(rec.Spec.Quarantine.Reason).To(Equal(runtimev1alpha1.QuarantineInventoryPending))
	})

	It("converges when interrupted after any step and run again, and never lowers a barrier", func(ctx SpecContext) {
		for _, step := range []hostscheduler.RestoreStep{hostscheduler.RestoreMarked, hostscheduler.RestoreBarrier,
			hostscheduler.RestoreRecordCreated, hostscheduler.RestoreCovered} {
			By(fmt.Sprintf("interrupting after %q", step))
			a, b := cleared(ctx), newHost(ctx)
			before := barred(ctx)
			interrupted := errors.New("interrupted")
			err := establish(ctx, func(s hostscheduler.RestoreStep) error {
				if s == step {
					return interrupted
				}
				return nil
			})
			Expect(err).To(MatchError(interrupted))
			Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablishing), "never Established after an interrupted run")
			for name := range before {
				Expect(barred(ctx)).To(HaveKey(name), "a barrier set before is never lowered")
			}
			Expect(establish(ctx, nil)).To(Succeed())
			Expect(phase(ctx)).To(Equal(runtimev1alpha1.CellRestoreEstablished))
			Expect(barred(ctx)).To(And(HaveKey(a), HaveKey(b)))
		}
	})

	It("refuses a record created without restorePending while the cell restores, and never lets the scheduler change it", func(ctx SpecContext) {
		Expect(phase(ctx)).NotTo(BeEmpty(), "the marker of the specs before")
		scheduler, err := client.New(rc.Fenced(ctx, rc.SchedulerConfig(), policy.GroupCellScheduler), client.Options{Scheme: testenv.CellScheme()})
		Expect(err).NotTo(HaveOccurred())
		h := newHost(ctx)
		host := &runtimev1alpha1.Host{}
		Expect(radmin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		rec := &runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: h}, Spec: runtimev1alpha1.HostAllocationSpec{
			HostUID: host.UID, Capacity: testenv.Capacity(host), ForeignUsage: testenv.ForeignUsage(host),
			Quarantine: &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending, Message: "new",
				Since: metav1.Now(), InventoryNonce: "n-" + uuidShort()}}}
		err = scheduler.Create(ctx, rec.DeepCopy())
		Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "created without the barrier: %v", err)
		rec.Spec.RestorePending = true
		Expect(scheduler.Create(ctx, rec)).To(Succeed(), "created behind the barrier")

		By("the scheduler adding a quarantine reason keeps the barrier; lowering it is refused")
		Expect(scheduler.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		// Reasons are independent: InventoryPending stays until its own
		// evidence removes it.
		rec.Spec.Quarantine = &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineMissingReservation,
			Reasons: []runtimev1alpha1.QuarantineReason{runtimev1alpha1.QuarantineMissingReservation, runtimev1alpha1.QuarantineInventoryPending},
			Message: "found", Since: metav1.Now(), InventoryNonce: "n-" + uuidShort()}
		lowered := rec.DeepCopy()
		lowered.Spec.RestorePending = false
		err = scheduler.Update(ctx, lowered)
		Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "the scheduler lowering restorePending: %v", err)
		Expect(scheduler.Update(ctx, rec)).To(Succeed(), "a reason change that leaves the barrier")
		Expect(scheduler.Get(ctx, client.ObjectKey{Name: h}, rec)).To(Succeed())
		Expect(rec.Spec.RestorePending).To(BeTrue())
	})
})
