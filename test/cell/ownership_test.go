// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"encoding/json"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// runHostScheduler runs the host scheduler on the cell, as the cell
// scheduler does, over namespace ns only, until the spec ends.
func runHostScheduler(ns string) {
	GinkgoHelper()
	mgr, err := ctrl.NewManager(cell.Fenced(context.Background(), cell.SchedulerConfig(), policy.GroupCellScheduler), ctrl.Options{
		Scheme:  testenv.CellScheme(),
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Leases are listed in the host Lease namespace only (§5.3).
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{
			ns: {}, runtimev1alpha1.DefaultHostLeaseNamespace: {},
		}, ByObject: map[client.Object]cache.ByObject{
			&coordinationv1.Lease{}: {Namespaces: map[string]cache.Config{runtimev1alpha1.DefaultHostLeaseNamespace: {}}},
		}},
	})
	Expect(err).NotTo(HaveOccurred())
	Expect((&hostscheduler.Reconciler{
		Client:         mgr.GetClient(),
		APIReader:      mgr.GetAPIReader(),
		LeaseNamespace: runtimev1alpha1.DefaultHostLeaseNamespace,
		Config:         cellconfig.NewReader(mgr.GetClient()).Get,
	}).SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
}

var _ = Describe("field ownership on a cell", func() {
	It("lets no host keep a binding by its managed fields: the takeback unbinds it (§4.2 field ownership)", func(ctx SpecContext) {
		ns, h := "ecto-"+uuidShort(), "h-"+uuidShort()
		registerHost(ctx, h)
		inst := bindInstance(ctx, ns, "web.e1", h)
		na := grantFor(ctx, inst, h, "eth0")
		instances := hostClient(h).RuntimeV1alpha1().MachineInstances(ns)

		By("the host wiping every managed fields entry while it takes its finalizer")
		mine, err := instances.Get(ctx, inst.Name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		mine.Finalizers = append(mine.Finalizers, runtimev1alpha1.FinalizerComputelet)
		mine.ManagedFields = []metav1.ManagedFieldsEntry{{}}
		_, err = instances.Update(ctx, mine, metav1.UpdateOptions{FieldManager: "ectobase-computelet"})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "wiping: %v", err)

		By("the host injecting an entry that co-owns spec.hostRef and the host label")
		mine, err = instances.Get(ctx, inst.Name, metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		mine.ManagedFields = append(mine.ManagedFields, metav1.ManagedFieldsEntry{Manager: "ectobase-computelet",
			Operation: metav1.ManagedFieldsOperationApply, APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), FieldsType: "FieldsV1",
			FieldsV1: metav1.NewFieldsV1(`{"f:metadata":{"f:labels":{"f:runtime.ectobase.dev/host":{}}},"f:spec":{"f:hostRef":{"f:name":{}}}}`)})
		raw, err := json.Marshal(map[string]any{"metadata": map[string]any{"managedFields": mine.ManagedFields}})
		Expect(err).NotTo(HaveOccurred())
		_, err = instances.Patch(ctx, inst.Name, types.MergePatchType, raw, metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "injecting: %v", err)

		By("the host co-owning them by applying their very values")
		_, err = instances.Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: h}).
			WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(h).WithUID(inst.Spec.HostRef.UID).WithGeneration(inst.Spec.HostRef.Generation))), computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "applying: %v", err)
		_, err = hostClient(h).RuntimeV1alpha1().NetworkAttachments(ns).Apply(ctx, runtimeac.NetworkAttachment(na.Name, ns).WithUID(na.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: h}).WithAnnotations(map[string]string{runtimev1alpha1.AnnotationHostUID: string(inst.Spec.HostRef.UID)}), computeletApply)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "applying the grant's label: %v", err)

		By("another manager the host cannot stop co-owning them too: the removals are explicit")
		Expect(admin.Apply(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).
			WithLabels(map[string]string{runtimev1alpha1.LabelHost: h}).
			WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(h).WithUID(inst.Spec.HostRef.UID).WithGeneration(inst.Spec.HostRef.Generation))),
			client.FieldOwner("co-owner"))).To(Succeed())

		By("the host rejecting the instance, and the host scheduler taking it back")
		_, err = instances.ApplyStatus(ctx, runtimeac.MachineInstance(inst.Name, ns).WithUID(inst.UID).WithStatus(
			runtimeac.MachineInstanceStatus().WithHost(h).WithConditions(
				cond(runtimev1alpha1.ConditionReady, metav1.ConditionFalse, runtimev1alpha1.ReasonNoFit))), computeletApply)
		Expect(err).NotTo(HaveOccurred())
		runHostScheduler(ns)
		Eventually(func(g Gomega) {
			got := &runtimev1alpha1.MachineInstance{}
			g.Expect(admin.Get(ctx, client.ObjectKeyFromObject(inst), got)).To(Succeed())
			g.Expect(got.Spec.HostRef).To(BeNil())
			g.Expect(got.Labels).NotTo(HaveKey(runtimev1alpha1.LabelHost))
			g.Expect(got.Annotations).To(HaveKeyWithValue(runtimev1alpha1.AnnotationRejectedHosts, h))
			grant := &runtimev1alpha1.NetworkAttachment{}
			g.Expect(admin.Get(ctx, client.ObjectKeyFromObject(na), grant)).To(Succeed())
			g.Expect(grant.Labels).NotTo(HaveKey(runtimev1alpha1.LabelHost))
		}).Should(Succeed())
	})
})
