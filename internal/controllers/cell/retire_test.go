// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("retirement", func() {
	// placedInstance creates an instance committed to cc (its cellRef and
	// its cell label), in a namespace of its own.
	placedInstance := func(ctx context.Context, cc *computev1alpha1.ComputeCell) *runtimev1alpha1.MachineInstance {
		return placedWith(ctx, cc.Name, cc.UID, map[string]string{runtimev1alpha1.LabelCell: cc.Name})
	}
	exists := func(ctx context.Context, obj client.Object) func() bool {
		return func() bool {
			err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object))
			Expect(client.IgnoreNotFound(err)).To(Succeed())
			return !apierrors.IsNotFound(err)
		}
	}
	// The label is derived and may be removed; the cellRef alone assigns.
	unlabelled := func(ctx context.Context, cc *computev1alpha1.ComputeCell) *runtimev1alpha1.MachineInstance {
		return placedWith(ctx, cc.Name, cc.UID, nil)
	}
	setLifecycle := func(ctx context.Context, cc *computev1alpha1.ComputeCell, l computev1alpha1.CellLifecycle) {
		patch := []byte(`{"spec":{"lifecycle":"` + string(l) + `"}}`)
		Expect(central.Patch(ctx, cc, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
	}

	It("blocks deletion until Retired and empty, then removes the cell's objects", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-r1")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(cc.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
		}).Should(Succeed())
		inst := placedInstance(ctx, cc)
		Expect(central.Delete(ctx, cc)).To(Succeed())
		Consistently(exists(ctx, cc), "2s").Should(BeTrue(), "an Active cell with workloads is not deleted")
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonDeletionWaits), "it says why")
		By("a cell being deleted is still reconciled: its heartbeat counts")
		register(ctx, cc, "identity-r1")
		// Connected needs a renewal seen to happen: two renewals the
		// CellReconciler's cache may coalesce into one are not enough, so
		// keep renewing until it is seen.
		Eventually(func() metav1.ConditionStatus {
			renew(ctx, "cell-r1", "identity-r1", 10)
			return condition(ctx, cc, computev1alpha1.ConditionConnected)()
		}).WithPolling(time.Second).Should(Equal(metav1.ConditionTrue))
		setLifecycle(ctx, cc, computev1alpha1.CellCordoned)
		setLifecycle(ctx, cc, computev1alpha1.CellDraining)
		setLifecycle(ctx, cc, computev1alpha1.CellRetired)
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonNotEmpty))
		Consistently(exists(ctx, cc), "2s").Should(BeTrue(), "Retired but not empty")
		Expect(central.Delete(ctx, inst)).To(Succeed())
		Eventually(exists(ctx, cc)).Should(BeFalse())
		Eventually(exists(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-cells", Name: cell.HeartbeatRoleName("cell-r1")}})).Should(BeFalse())
		Eventually(exists(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-cells", Name: "cell-cell-r1"}})).Should(BeFalse())
	})

	// A workload's cell label always equals its cellRef now (validation):
	// the pass finds it by either.
	It("frees a Retired cell once its last workload is deleted", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-r3")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(cc.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
		}).Should(Succeed())
		inst := placedInstance(ctx, cc)
		setLifecycle(ctx, cc, computev1alpha1.CellCordoned)
		setLifecycle(ctx, cc, computev1alpha1.CellDraining)
		setLifecycle(ctx, cc, computev1alpha1.CellRetired)
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonNotEmpty))
		Expect(central.Delete(ctx, inst)).To(Succeed())
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonEmpty), "emptied")
		Expect(central.Delete(ctx, cc)).To(Succeed())
		Eventually(exists(ctx, cc)).Should(BeFalse())
	})

	// The cell label is an index only (validation keeps it equal to the
	// cellRef's name, or absent): a workload that names its cell by its cellRef
	// alone still keeps a Retired cell.
	It("frees a Retired cell once its last workload, assigned by cellRef only, is deleted", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-r5")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(cc.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
		}).Should(Succeed())
		inst := unlabelled(ctx, cc)
		setLifecycle(ctx, cc, computev1alpha1.CellCordoned)
		setLifecycle(ctx, cc, computev1alpha1.CellDraining)
		setLifecycle(ctx, cc, computev1alpha1.CellRetired)
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonNotEmpty), "the cellRef alone keeps it")
		Expect(central.Delete(ctx, cc)).To(Succeed())
		Consistently(exists(ctx, cc), "2s").Should(BeTrue(), "Retired but not empty")
		Expect(central.Delete(ctx, inst)).To(Succeed())
		Eventually(exists(ctx, cc)).Should(BeFalse())
	})

	// Emptiness goes by name: an assignment of an earlier cell of the name
	// (another UID, which the boundary never shows the cell) still keeps
	// a recreated cell from Retired, on the safe side.
	It("counts an assignment of an earlier cell of its name as not empty", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-r4")
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(cc), cc)).To(Succeed())
			g.Expect(cc.Finalizers).To(ContainElement(computev1alpha1.FinalizerCellProtection))
		}).Should(Succeed())
		inst := placedWith(ctx, cc.Name, "uid-of-an-earlier-cell-r4", map[string]string{runtimev1alpha1.LabelCell: cc.Name})
		setLifecycle(ctx, cc, computev1alpha1.CellCordoned)
		setLifecycle(ctx, cc, computev1alpha1.CellDraining)
		setLifecycle(ctx, cc, computev1alpha1.CellRetired)
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonNotEmpty))
		Expect(central.Delete(ctx, inst)).To(Succeed())
		Eventually(reason(ctx, cc, computev1alpha1.ConditionRetired)).Should(Equal(computev1alpha1.ReasonEmpty))
	})

	It("revokes at once and separately from retirement", func(ctx SpecContext) {
		cc := newCell(ctx, "cell-r2")
		register(ctx, cc, "identity-r2")
		Eventually(condition(ctx, cc, computev1alpha1.ConditionRegistered)).Should(Equal(metav1.ConditionTrue))
		Expect(central.Patch(ctx, cc, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"revoked":true}}`)))).To(Succeed())
		Eventually(condition(ctx, cc, computev1alpha1.ConditionRegistered)).Should(Equal(metav1.ConditionFalse))
		Expect(cc.Spec.Lifecycle).To(Equal(computev1alpha1.CellActive), "revocation does not retire")
		Expect(condition(ctx, cc, computev1alpha1.ConditionRetired)()).To(BeEmpty(), "Retired is written only for a Retired cell")
	})
})

// placedWith creates an instance committed to the cell name, uid (its
// cellRef) with labels, in a namespace of its own.
func placedWith(ctx context.Context, name string, uid types.UID, labels map[string]string) *runtimev1alpha1.MachineInstance {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "retire-"}}
	Expect(central.Create(ctx, ns)).To(Succeed())
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1", Labels: labels},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1, Role: runtimev1alpha1.RoleAssignment, Delegation: testenv.DelegatedRange(1),
			Class: runtimev1alpha1.InstanceClass{Name: "small"}, CellRef: &runtimev1alpha1.CellObjectReference{Name: name, UID: uid},
		},
	}
	Expect(central.Create(ctx, inst)).To(Succeed())
	return inst
}
