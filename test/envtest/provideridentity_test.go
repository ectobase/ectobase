// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Two providers of each kind, each with its registered identity. RBAC lets every
// one of them write every grant and Volume; central's ProviderWrites decides whose
// they are. The suite's own two do their normal work: they delegate the Machine's
// volume and interface, serve its run in the cell, and release both. What a provider may
// write in a cell is of test/cell and internal/cellserver/cellcontrollers.
var _ = Describe("a provider's identity", func() {
	It("writes nothing of another provider's grants and Volumes, and of its own no spec", func(ctx SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "identity-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		as := func(identity string) client.Client {
			cfg, _ := testenv.ProviderIdentity(ctx, centralCfg, identity)
			return testenv.ProviderClient(cfg, scheme)
		}
		const otherPool, otherPlugin = "vpool-other", "other.test"
		DeferCleanup(func(ctx SpecContext) error {
			return client.IgnoreNotFound(central.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: otherPlugin}}))
		})
		DeferCleanup(func(ctx context.Context) { removePool(ctx, otherPool) })
		testenv.RegisterVolumePool(ctx, central, centralCfg, otherPool, otherPool)
		testenv.RegisterNetworkPlugin(ctx, central, centralCfg, otherPlugin, otherPlugin)

		vol := teststorage.NewVolume(ctx, central, ns.Name, "data")
		m := waitRunning(machineWith(ns.Name, "web", "small", vol, goldenOnly), 1)

		meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: ns.Name, Name: name} }
		const phase = `{"status":{"phase":"Pending"}}`
		for _, x := range []struct {
			obj                     client.Object
			finalizer, status, spec string
			own                     client.Client
			others                  map[string]client.Client
		}{
			{&runtimev1alpha1.VolumeAttachment{ObjectMeta: meta("web.e1.data")}, storagev1alpha1.FinalizerVolumeProvider, phase, `{"spec":{"volume":"other"}}`,
				as("vpool-golden"), map[string]client.Client{"another pool's": as(otherPool), "a network's": as("evpn")}},
			{&storagev1alpha1.Volume{ObjectMeta: meta("data")}, storagev1alpha1.FinalizerVolumeProvider, phase, `{"spec":{"size":"2Gi"}}`,
				as("vpool-golden"), map[string]client.Client{"another pool's": as(otherPool), "a network's": as("evpn")}},
			{&runtimev1alpha1.NetworkAttachment{ObjectMeta: meta("web.e1.eth0")}, runtimev1alpha1.FinalizerNetworkProvider, phase, `{"spec":{"backendRef":{"kind":"Network","name":"other"}}}`,
				as("evpn"), map[string]client.Client{"another plugin's": as(otherPlugin), "a pool's": as("vpool-golden")}},
		} {
			Expect(central.Get(ctx, client.ObjectKeyFromObject(x.obj), x.obj)).To(Succeed())
			Expect(x.obj.GetFinalizers()).To(ContainElement(x.finalizer), "its provider served it")
			write := func(c client.Client, status bool, body string) error {
				o := x.obj.DeepCopyObject().(client.Object)
				if p := client.RawPatch(types.MergePatchType, []byte(body)); status {
					return c.Status().Patch(ctx, o, p)
				} else {
					return c.Patch(ctx, o, p)
				}
			}
			// The spec of a NetworkAttachment never changes: its validation refuses that before anybody
			// asks who writes it.
			fixed := func(who string, err error) {
				GinkgoHelper()
				Expect(apierrors.IsForbidden(err) || apierrors.IsInvalid(err)).To(BeTrue(), "%s provider: the spec of the %T %s: %v", who, x.obj, x.obj.GetName(), err)
			}
			finalizers := func(f string) string { return fmt.Sprintf(`{"metadata":{"finalizers":[%s]}}`, f) }
			refused := func(who, what string, err error) {
				GinkgoHelper()
				Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%s provider: %s of the %T %s: %v", who, what, x.obj, x.obj.GetName(), err)
			}
			for who, c := range x.others {
				refused(who, "the status", write(c, true, x.status))
				refused(who, "the finalizers, all removed", write(c, false, finalizers("")))
				refused(who, "a finalizer more", write(c, false, finalizers(fmt.Sprintf("%q,%q", x.finalizer, "identity.test/x"))))
				fixed(who, write(c, false, x.spec))
				refused(who, "the deletion", c.Delete(ctx, x.obj.DeepCopyObject().(client.Object)))
			}
			fixed("its own", write(x.own, false, x.spec))
			refused("its own", "a label", write(x.own, false, `{"metadata":{"labels":{"identity.test/x":"y"}}}`))
			refused("its own", "the deletion", x.own.Delete(ctx, x.obj.DeepCopyObject().(client.Object)))
		}

		releaseMachine(m, hosts)
		deleteVolume(vol)
	})
})
