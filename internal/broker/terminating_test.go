// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The broker's hold on a central grant is guarded by the resourceVersion it
// read (recovery spec §8, Decision 5). That guard is defence in depth: this
// apiserver already refuses a new finalizer on an object being deleted.
var _ = Describe("a central grant being deleted", func() {
	ctx := context.Background()

	It("refuses the broker's hold, guarded or not", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "terminating-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		const otherHold = "test.ectobase.dev/hold"
		inst := &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1"},
			Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web"}, Epoch: 1,
				Role: runtimev1alpha1.RoleActive, Class: runtimev1alpha1.InstanceClass{Name: "small"}},
		}
		Expect(central.Create(ctx, inst)).To(Succeed())
		na := &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "web.e1.eth0", Finalizers: []string{otherHold}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web.e1", InstanceUID: inst.UID, Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
		}
		Expect(central.Create(ctx, na)).To(Succeed())
		read := na.ResourceVersion
		DeferCleanup(func() {
			live := &runtimev1alpha1.NetworkAttachment{}
			if err := central.Get(ctx, client.ObjectKeyFromObject(na), live); err != nil {
				return
			}
			patch := client.MergeFrom(live.DeepCopy())
			live.Finalizers = nil
			Expect(central.Patch(ctx, live, patch)).To(Succeed())
		})
		Expect(central.Delete(ctx, na)).To(Succeed())

		hold := func(rv string) error {
			ac := runtimeac.NetworkAttachment(na.Name, ns.Name).WithUID(na.UID).WithFinalizers(runtimev1alpha1.FinalizerBroker)
			if rv != "" {
				ac.WithResourceVersion(rv)
			}
			return central.Apply(ctx, ac, client.FieldOwner(broker.FieldManager), client.ForceOwnership)
		}
		err := hold("")
		Expect(err).To(HaveOccurred(), "an unguarded hold on a terminating grant")
		Expect(apierrors.IsInvalid(err) || apierrors.IsForbidden(err)).To(BeTrue(), "refused as a new finalizer on an object being deleted: %v", err)
		Expect(err.Error()).To(ContainSubstring("Forbidden"))

		Expect(hold(read)).NotTo(Succeed(), "a hold guarded by the resourceVersion read before the deletion")

		live := &runtimev1alpha1.NetworkAttachment{}
		Expect(central.Get(ctx, client.ObjectKeyFromObject(na), live)).To(Succeed())
		Expect(live.Finalizers).To(ConsistOf(otherHold))
	})
})
