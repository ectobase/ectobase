// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/pkg/networkprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	withdrawCall = networkruntimev1alpha1.NetworkRuntime_Withdraw_FullMethodName
	// foreign is a finalizer of another holder, as the cell agent's.
	foreign = "example.ectobase.dev/hold"
)

var _ = Describe("the release of a base grant", func() {
	ended := func(b *backend) bool { return b.network.Delegation(subject("web")).Ended }

	It("ends the delegation, has the provider release the grant and lets it go, once no other finalizer holds it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", true)
		delegated(na)

		setForeign(na, true)
		Expect(central.Delete(ctx, na)).To(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ContainElement(runtimev1alpha1.FinalizerNetworkProvider))
			g.Expect(ended(b)).To(BeFalse())
			g.Expect(b.hooks.releasedCount(na.UID)).To(BeZero())
		}).WithTimeout(2 * time.Second).Should(Succeed())

		setForeign(na, false)
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(ended(b)).To(BeTrue())
		Expect(b.hooks.releasedCount(na.UID)).To(BeNumerically(">=", 1))
	})

	It("retries the same release when a grant changes before the finalizer write", func() {
		b := newBackend()
		ns := newNamespace()
		changed := make(chan error, 1)
		b.start(func(o *networkprovider.Options) {
			o.Hooks = &changeOnRelease{Hooks: o.Hooks, changed: changed}
		})
		na := b.newGrant(ns, "web", true)
		delegated(na)
		uid := na.UID

		Expect(central.Delete(ctx, na)).To(Succeed())
		var err error
		Eventually(changed).Should(Receive(&err))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(ended(b)).To(BeTrue())
		Expect(b.hooks.releasedCount(uid)).To(BeNumerically(">=", 2))
	})

	It("releases a deleted grant a Complete Fence covers, though another finalizer still holds it", func() {
		b := newBackend()
		ns := newNamespace()
		b.start()
		na := b.newGrant(ns, "web", true)
		delegated(na)

		f := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}, 1), Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"},
				Epoch:      1, Reason: runtimev1alpha1.FenceReasonManual,
				AssignmentRef: &runtimev1alpha1.AssignmentReference{Name: na.Spec.InstanceName, UID: na.Spec.InstanceUID}, DelegatedUpToEpoch: na.Spec.Delegation.UpToEpoch,
				Network:   &runtimev1alpha1.FenceNetwork{MachineUID: "m-web", Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: b.plugin, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: na.Spec.Delegation.UpToEpoch}}}}},
				Enforcers: []string{b.plugin},
			},
		}
		Expect(central.Create(ctx, f)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(f), f)).To(Succeed())
			g.Expect(runtimev1alpha1.Enforced(f, b.plugin)).To(BeTrue())
		}).Should(Succeed())
		complete := runtimeac.Fence(f.Name, f.Namespace).WithUID(f.UID).WithStatus(runtimeac.FenceStatus().WithConditions(
			metav1ac.Condition().WithType(runtimev1alpha1.ConditionComplete).WithStatus(metav1.ConditionTrue).
				WithReason(runtimev1alpha1.ReasonEnforced).WithMessage("enforced").WithLastTransitionTime(metav1.Now())))
		Expect(central.Status().Apply(ctx, complete, client.FieldOwner(lifecycle.FieldManager), client.ForceOwnership)).To(Succeed())

		setForeign(na, true)
		DeferCleanup(func() {
			if err := central.Get(ctx, client.ObjectKeyFromObject(na), na); err == nil {
				controllerutil.RemoveFinalizer(na, foreign)
				_ = central.Update(ctx, na)
			}
		})
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
			g.Expect(na.Finalizers).To(ConsistOf(foreign))
		}).Should(Succeed())
		Expect(b.calls.count(withdrawCall)).To(BeNumerically(">=", 1))
		Expect(b.hooks.releasedCount(na.UID)).To(BeNumerically(">=", 1))
	})

	It("releases a grant whose Delegate was never answered", func() {
		b := newBackend()
		ns := newNamespace()
		b.calls.failWith(delegateCall, status.Error(codes.Unavailable, "the backend restarts"))
		b.start()
		na := b.newGrant(ns, "web", true)
		Eventually(func() int { return b.calls.count(delegateCall) }).Should(BeNumerically(">=", 1))
		Expect(central.Delete(ctx, na)).To(Succeed())
		Eventually(func() error { return central.Get(ctx, client.ObjectKeyFromObject(na), na) }).Should(Satisfy(isNotFound))
		Expect(b.calls.count(withdrawCall)).To(BeNumerically(">=", 1))
		Expect(b.hooks.releasedCount(na.UID)).To(BeNumerically(">=", 1))
	})
})

// changeOnRelease lets another writer change the grant after a successful
// release. The provider can only drop its finalizer on the version it read.
type changeOnRelease struct {
	networkprovider.Hooks
	once    sync.Once
	changed chan<- error
}

func (h *changeOnRelease) Release(ctx context.Context, na *runtimev1alpha1.NetworkAttachment) error {
	if err := h.Hooks.Release(ctx, na); err != nil {
		return err
	}
	h.once.Do(func() {
		next := na.DeepCopy()
		metav1.SetMetaDataAnnotation(&next.ObjectMeta, "example.ectobase.dev/changed", "true")
		h.changed <- central.Patch(ctx, next, client.MergeFrom(na))
	})
	return nil
}

// setForeign adds (want) or removes the foreign finalizer on na, retrying
// while the networkprovider's own writes change it in between.
func setForeign(na *runtimev1alpha1.NetworkAttachment, want bool) {
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		if want {
			controllerutil.AddFinalizer(na, foreign)
		} else {
			controllerutil.RemoveFinalizer(na, foreign)
		}
		g.Expect(central.Update(ctx, na)).To(Succeed())
	}).Should(Succeed())
}
