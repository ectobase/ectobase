// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("deleted fences", func() {
	// fenceOf creates, as the lifecycle controller would, the Fence of epoch
	// of the Machine name with uid, fencing interfaces up to the epoch, its
	// only enforcer class.
	fenceOf := func(ns, name string, uid types.UID, epoch int64, class string, interfaces ...string) *runtimev1alpha1.Fence {
		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("%s.e%d", name, epoch), Labels: map[string]string{
				runtimev1alpha1.LabelMachineUID: string(uid), runtimev1alpha1.LabelMachine: name, runtimev1alpha1.LabelEpoch: fmt.Sprint(epoch),
			}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: name, UID: uid},
				Epoch:      epoch,
				Reason:     runtimev1alpha1.FenceReasonManual,
				Network:    &runtimev1alpha1.FenceNetwork{MachineUID: uid, UpToEpoch: epoch, Interfaces: interfaces},
				Enforcers:  []string{class},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			e := runtimev1alpha1.EnforcerStatus(f, class)
			g.Expect(e).NotTo(BeNil())
			g.Expect(e.Phase).To(Equal(runtimev1alpha1.FenceEnforcerEnforced))
		}).Should(Succeed())
		return f
	}
	// fencedAt reports whether a commit of uid's iface at epoch is FENCED.
	fencedAt := func(b *backend, uid types.UID, iface string, epoch int64) bool {
		_, err := b.raw.Commit(ctx, &networkruntimev1alpha1.CommitRequest{
			AttachmentId: fmt.Sprintf("probe-%s-%d-%d", iface, epoch, time.Now().UnixNano()),
			Subject:      &corev1alpha1.NetworkSubject{MachineId: string(uid), Interface: iface}, Epoch: epoch,
			Mode: corev1alpha1.GrantMode_GRANT_MODE_ACTIVE, Binding: []byte("vtep-z"),
		})
		return eristatus.Reason(err) == eristatus.ReasonFenced
	}
	// lifted reports whether the backend was given an Unfence of uid's iface.
	lifted := func(b *backend, uid types.UID, iface string) bool {
		return slices.Contains(unfencedInterfaces(b, string(uid)), iface)
	}
	// deleteHeld deletes f, which the lifecycle controller holds, then drops
	// its hold, as the lifecycle controller does for a Fence being deleted.
	deleteHeld := func(f *runtimev1alpha1.Fence) {
		Expect(central.Delete(ctx, f)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			controllerutil.RemoveFinalizer(f, lifecycle.FinalizerRelease)
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(f), f) }).Should(Satisfy(isNotFound))
	}
	hold := func(f *runtimev1alpha1.Fence) {
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			controllerutil.AddFinalizer(f, lifecycle.FinalizerRelease)
			g.Expect(central.Update(ctx, f)).To(Succeed())
		}).Should(Succeed())
	}

	It("never unfences a deleted Fence its live Machine was not let go of, and unfences them all once the Machine is gone", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "web"},
			Spec:       computev1alpha1.MachineSpec{MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"}},
		}
		Expect(central.Create(ctx, m)).To(Succeed())

		By("deleting, while the Machine lives, a held Fence and a Fence that is not let go")
		first := fenceOf(ns, "web", m.UID, 3, b.plugin, "eth0", "eth1")
		hold(first)
		second := fenceOf(ns, "web", m.UID, 4, b.plugin, "eth0")
		hold(second)
		deleteHeld(first)
		deleteHeld(second)
		Consistently(func() int { return b.calls.count(unfenceCall) }).WithTimeout(3*time.Second).Should(BeZero(),
			"an epoch its Machine still runs at stays fenced")
		Expect(fencedAt(b, m.UID, "eth1", 3)).To(BeTrue())

		By("deleting the Machine: its deleted Fences are lifted")
		Expect(central.Delete(ctx, m)).To(Succeed())
		Eventually(func() bool { return lifted(b, m.UID, "eth0") && lifted(b, m.UID, "eth1") }).WithTimeout(30 * time.Second).Should(BeTrue())
	})

	It("unfences the interfaces of a deleted Fence no standing Fence of its Machine covers, and the rest once that one goes", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		const gone = types.UID("m-gone") // no Machine has it: its Machine is deleted
		first := fenceOf(ns, "gone", gone, 3, b.plugin, "eth0", "eth1")
		second := fenceOf(ns, "gone", gone, 4, b.plugin, "eth0")

		Expect(central.Delete(ctx, first)).To(Succeed())
		Eventually(func() bool { return lifted(b, gone, "eth1") }).Should(BeTrue(), "no standing Fence covers eth1")
		Consistently(func() bool { return lifted(b, gone, "eth0") }).WithTimeout(2*time.Second).Should(BeFalse(), "the second Fence covers eth0")

		Expect(central.Delete(ctx, second)).To(Succeed())
		Eventually(func() bool { return lifted(b, gone, "eth0") }).Should(BeTrue())
		Expect(fencedAt(b, gone, "eth0", 4)).To(BeTrue(), "an Unfence never lowers a watermark")
	})
})
