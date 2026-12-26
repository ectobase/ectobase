// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Central's kinds are in cmd/ectobase-apiserver.
var _ = Describe("a status that is sent with a create in a cell", func() {
	It("is dropped, for every kind", func(ctx SpecContext) {
		said := []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Saved", LastTransitionTime: metav1.Now()}}
		var checked []string
		without := func(c client.Client, obj client.Object, want any) {
			GinkgoHelper()
			gvk, err := c.GroupVersionKindFor(obj)
			Expect(err).NotTo(HaveOccurred())
			checked = append(checked, gvk.Kind)
			testenv.ExpectCreatedWithoutStatus(ctx, c, obj, want)
		}

		h := "h-" + uuidShort()
		registerHost(ctx, h)
		d := deliverDelegated(ctx, cell)
		d.accepted(ctx)
		Expect(d.advance(ctx, d.manager, 1)).To(Succeed())
		x := d.execution(1)
		x.Status = runtimev1alpha1.MachineInstanceStatus{Host: h, State: runtimev1alpha1.InstanceStateRunning, Conditions: said,
			Execution: &runtimev1alpha1.InstanceExecution{Epoch: 9}}
		without(d.admin, x, nil)

		v, n := d.grants(1, x)
		v.Status = runtimev1alpha1.VolumeAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, PromotedEpoch: 6, Conditions: said}
		n.Status = runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, PromotedEpoch: 6, Conditions: said}
		without(d.admin, v, nil)
		without(d.admin, n, nil)
		Expect(writeStatus(ctx, d, d.pool, v, ready[*runtimev1alpha1.VolumeAttachment])).To(Succeed())
		Expect(writeStatus(ctx, d, d.evpn, n, ready[*runtimev1alpha1.NetworkAttachment])).To(Succeed())

		Expect(testenv.Reserve(ctx, admin, x, h)).To(Succeed())
		Expect(d.bind(ctx, x, h)).To(Succeed())
		host, err := testenv.HostRef(ctx, admin, h)
		Expect(err).NotTo(HaveOccurred())
		Expect(d.freeze(ctx, d.manager, host)).To(Succeed())
		f := d.fence(ctx, 1)
		f.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: ssd, Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 1}}
		without(d.admin, f, nil)

		uid := types.UID(uuidShort())
		without(d.admin, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "h-" + uuidShort()},
			Spec: runtimev1alpha1.HostSpec{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")}},
			Status: runtimev1alpha1.HostStatus{Addresses: []string{"10.9.1.1"}, Conditions: said,
				Inventory: &runtimev1alpha1.HostInventory{HostUID: uid, SessionUID: "s", Sequence: 1, ObservedAt: metav1.Now()}}}, nil)
		without(d.admin, &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(testenv.CellUID, uid, runtimev1alpha1.ProviderVolumePool, "pool-uid")},
			Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "gone", UID: uid, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: "ceph-a", UID: "pool-uid"}},
			Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: uid, ExclusionGuarantee: runtimev1alpha1.ExclusionProvided, Conditions: said}}, nil)

		// The suite's cell has its identity.
		anchors := []string{strings.Repeat("a", 64)}
		now := metav1.Now()
		without(cellAdmin(testenv.StartCell()), &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
			Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cc-uid"},
				Central: runtimev1alpha1.CentralEndpoint{Server: "https://central.example:6443", TrustAnchors: anchors}},
			Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationRegistered, ConfirmedAt: &now, TrustAnchors: anchors}},
			runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending})

		Expect(checked).To(ConsistOf(testenv.KindsWithStatus(cell.AdminConfig(), runtimev1alpha1.SchemeGroupVersion)))
	})
})
