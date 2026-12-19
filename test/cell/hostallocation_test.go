// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"encoding/json"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/cellserver/policy"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// newRecord is the record a new Host incarnation h gets: its UID, its
// reported capacity at its revision, quarantined InventoryPending (cell
// allocation and fencing design §4.5 Create).
func newRecord(h *runtimev1alpha1.Host) *runtimev1alpha1.HostAllocation {
	return &runtimev1alpha1.HostAllocation{
		ObjectMeta: metav1.ObjectMeta{Name: h.Name},
		Spec: runtimev1alpha1.HostAllocationSpec{
			HostUID: h.UID,
			Capacity: runtimev1alpha1.AllocationCapacity{CPU: h.Spec.Resources[corev1.ResourceCPU], Memory: h.Spec.Resources[corev1.ResourceMemory],
				HostResourceVersion: h.ResourceVersion},
			Quarantine: &runtimev1alpha1.AllocationQuarantine{Reason: runtimev1alpha1.QuarantineInventoryPending,
				Message: "waiting for a complete runtime inventory", InventoryNonce: "n-" + uuidShort(), Since: metav1.Now()},
		},
	}
}

var _ = Describe("HostAllocation on a cell", func() {
	It("round-trips a record, derives its status and overwrites what a client sends", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())

		rec := newRecord(host)
		rec.Status.Entries = 7 // a client's status is overwritten
		Expect(admin.Create(ctx, rec)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(admin.Delete(ctx, rec))).To(Succeed()) })

		got := &runtimev1alpha1.HostAllocation{}
		Expect(admin.Get(ctx, client.ObjectKeyFromObject(rec), got)).To(Succeed())
		Expect(got.Spec.HostUID).To(Equal(host.UID))
		Expect(got.Status.Entries).To(BeZero())
		Expect(got.Status.Available.CPU.Cmp(resource.MustParse("4"))).To(BeZero())
		c := meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionAllocationConsistent)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(string(runtimev1alpha1.QuarantineInventoryPending)))

		By("an update: a new quarantine message and nonce")
		got.Spec.Quarantine.InventoryNonce = "n-" + uuidShort()
		got.Status.Conditions = nil
		Expect(admin.Update(ctx, got)).To(Succeed())
		Expect(meta.FindStatusCondition(got.Status.Conditions, runtimev1alpha1.ConditionOvercommitted)).NotTo(BeNil(), "derived again")
	})
	// B7.4a review, minor 10: the cell scheduler's record writes carry its
	// fencing token on the serving path, as every other write of its does:
	// a write without one, or with one of a tenure that is over, is refused
	// before the allocation rules look at it.
	It("checks the fencing token of the scheduler's record writes", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		unfenced := clientFor(cell.SchedulerConfig())

		err := unfenced.Create(ctx, newRecord(host))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("missing fencing token"))

		fenced := clientFor(cell.Fenced(ctx, cell.SchedulerConfig(), policy.GroupCellScheduler))
		rec := newRecord(host)
		Expect(fenced.Create(ctx, rec)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(admin.Delete(ctx, rec))).To(Succeed()) })

		rec.Spec.Quarantine.InventoryNonce = "n-" + uuidShort()
		err = unfenced.Update(ctx, rec)
		Expect(err.Error()).To(ContainSubstring("missing fencing token"))
		// A delete of a record not retired is refused by the allocation rules,
		// which run before the token check (design §4.18: the order changes
		// only which refusal a request sees first).
		Expect(apierrors.IsForbidden(unfenced.Delete(ctx, rec))).To(BeTrue())
		Expect(fenced.Update(ctx, rec)).To(Succeed())

		By("a tenure that is over: another holder takes the election Lease")
		cell.Fenced(ctx, cell.SchedulerConfig(), policy.GroupCellScheduler)
		rec.Spec.Quarantine.InventoryNonce = "n-" + uuidShort()
		err = fenced.Update(ctx, rec)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("stale fencing token"))
	})
})

// Review minor 9: the record rules hold for every write form the
// apiserver turns into an admission UPDATE or DELETE (design §4.18): a
// clear of a quarantine no inventory backs, by merge patch, JSON patch and
// a dry run; a reservation on a quarantined record by server-side apply;
// the deletion of a record whose lost-host quarantine runs, also by a
// deletecollection.
var _ = Describe("HostAllocation admission covers every verb", func() {
	It("refuses a cell admin's record writes the rules refuse, whatever the verb", func(ctx SpecContext) {
		h := "h-" + uuidShort()
		registerHost(ctx, h)
		host := &runtimev1alpha1.Host{}
		Expect(admin.Get(ctx, client.ObjectKey{Name: h}, host)).To(Succeed())
		rec := newRecord(host)
		rec.Labels = map[string]string{"test.ectobase.dev/verbs": h}
		rec.Spec.LostQuarantineUntil = &metav1.Time{Time: time.Now().Add(time.Hour)}
		Expect(admin.Create(ctx, rec)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			got := &runtimev1alpha1.HostAllocation{}
			if admin.Get(ctx, client.ObjectKeyFromObject(rec), got) == nil {
				got.Spec.LostQuarantineUntil = nil
				got.Annotations = map[string]string{runtimev1alpha1.AnnotationQuarantineReleaseReason: "test cleanup"}
				Expect(admin.Update(ctx, got)).To(Succeed())
				Expect(client.IgnoreNotFound(admin.Delete(ctx, got))).To(Succeed())
			}
		})
		rc := versioned.NewForConfigOrDie(cell.AdminConfig()).RuntimeV1alpha1().RESTClient()
		entry := map[string]any{"instanceUID": "i-" + uuidShort(), "epoch": 1, "instance": map[string]any{"namespace": "ns", "name": "web.e1"},
			"machineUID": "m1", "resources": map[string]any{"cpu": "1", "memory": "1Gi"}, "state": "Reserved", "instanceResourceVersion": "1"}
		apply, err := json.Marshal(map[string]any{"apiVersion": runtimev1alpha1.SchemeGroupVersion.String(), "kind": "HostAllocation",
			"metadata": map[string]any{"name": h}, "spec": map[string]any{"entries": []any{entry}}})
		Expect(err).NotTo(HaveOccurred())
		for _, tc := range []struct {
			name, want string
			do         func() error
		}{
			{"a merge patch clearing the quarantine", "does not clear", func() error {
				return rc.Patch(types.MergePatchType).Resource("hostallocations").Name(h).Body([]byte(`{"spec":{"quarantine":null}}`)).Do(ctx).Error()
			}},
			{"a JSON patch clearing the quarantine", "does not clear", func() error {
				return rc.Patch(types.JSONPatchType).Resource("hostallocations").Name(h).
					Body([]byte(`[{"op":"remove","path":"/spec/quarantine"}]`)).Do(ctx).Error()
			}},
			{"a dry-run merge patch clearing the quarantine", "does not clear", func() error {
				return rc.Patch(types.MergePatchType).Resource("hostallocations").Name(h).Param("dryRun", metav1.DryRunAll).
					Body([]byte(`{"spec":{"quarantine":null}}`)).Do(ctx).Error()
			}},
			{"a server-side apply reserving on the quarantined record", "quarantined", func() error {
				return rc.Patch(types.ApplyPatchType).Resource("hostallocations").Name(h).Param("fieldManager", "repair").Param("force", "true").
					Body(apply).Do(ctx).Error()
			}},
			{"a delete while the lost-host quarantine runs", "lostQuarantineUntil", func() error {
				return rc.Delete().Resource("hostallocations").Name(h).Do(ctx).Error()
			}},
			{"a deletecollection while the lost-host quarantine runs", "lostQuarantineUntil", func() error {
				return rc.Delete().Resource("hostallocations").Param("labelSelector", "test.ectobase.dev/verbs="+h).Do(ctx).Error()
			}},
		} {
			err := tc.do()
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s: %v", tc.name, err)
			Expect(err.Error()).To(ContainSubstring(tc.want), tc.name)
			got := &runtimev1alpha1.HostAllocation{}
			Expect(admin.Get(ctx, client.ObjectKeyFromObject(rec), got)).To(Succeed(), tc.name)
			Expect(got.Spec.Quarantine).NotTo(BeNil(), tc.name)
			Expect(got.Spec.Entries).To(BeEmpty(), tc.name)
		}
	})
})
