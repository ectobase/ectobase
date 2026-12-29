// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"
	"fmt"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var providerSeq atomic.Int64

// Provider identities in central (user decisions 2026-12-20; design §4.26;
// plan B PR.2's central half): each provider's facts are written only by
// the identity its provider object registers, by ServiceAccount name and
// UID, while that object is the one the fact names.
var _ = Describe("provider identities", func() {
	ctx := context.Background()

	var (
		n                int64
		poolA, pluginB   string
		identA, identB   string
		cfgA, cfgB       *rest.Config
		reportA, reportB *runtimev1alpha1.HostProviderStatus
		hostUID          types.UID
		asA, asB         client.Client
	)
	newReport := func(kind runtimev1alpha1.ProviderKind, name string, uid types.UID) *runtimev1alpha1.HostProviderStatus {
		r := &runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", hostUID, kind, uid)},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "host-1", UID: hostUID, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: name, UID: uid},
			},
		}
		Expect(k8sClient.Create(ctx, r)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, r))).To(Succeed()) })
		return r
	}
	// write writes r's status as c, declaring g, and returns the error.
	write := func(c client.Client, r *runtimev1alpha1.HostProviderStatus, g runtimev1alpha1.ExclusionGuarantee) error {
		cur := &runtimev1alpha1.HostProviderStatus{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(r), cur)).To(Succeed())
		cur.Status = runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: hostUID, ObservedGeneration: cur.Generation, ExclusionGuarantee: g,
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()}}}
		return c.Status().Update(ctx, cur)
	}
	uidOf := func(obj client.Object) types.UID {
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
		return obj.GetUID()
	}
	BeforeEach(func() {
		n = providerSeq.Add(1)
		poolA, pluginB = fmt.Sprintf("pa-%d", n), fmt.Sprintf("pb-%d.test", n)
		identA, identB = fmt.Sprintf("prov-a-%d", n), fmt.Sprintf("prov-b-%d", n)
		cfgA = testenv.RegisterVolumePool(ctx, k8sClient, admin, poolA, identA)
		cfgB = testenv.RegisterNetworkPlugin(ctx, k8sClient, admin, pluginB, identB)
		asA, asB = testenv.ProviderClient(cfgA, scheme.Scheme), testenv.ProviderClient(cfgB, scheme.Scheme)
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}}))).To(Succeed())
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: pluginB}}))).To(Succeed())
		})
		hostUID = uuid.NewUUID()
		reportA = newReport(runtimev1alpha1.ProviderVolumePool, poolA, uidOf(&storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}}))
		reportB = newReport(runtimev1alpha1.ProviderNetworkPlugin, pluginB, uidOf(&networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: pluginB}}))
	})

	It("admits each provider's own report and refuses another's", func() {
		Expect(write(asA, reportA, runtimev1alpha1.ExclusionProvided)).To(Succeed())
		Expect(write(asB, reportB, runtimev1alpha1.ExclusionProvided)).To(Succeed())
		err := write(asA, reportB, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "provider A writes B's report: %v", err)
		err = write(asB, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "provider B writes A's report: %v", err)
		err = write(k8sClient, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "an operator writes A's report: %v", err)

		By("and each provider's own pool status and Fence entry only")
		pool := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolA}, pool)).To(Succeed())
		pool.Status.Capabilities = []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
		Expect(apierrors.IsForbidden(asB.Status().Update(ctx, pool.DeepCopy()))).To(BeTrue(), "B reports A's pool")
		Expect(asA.Status().Update(ctx, pool)).To(Succeed())
	})

	It("refuses a ServiceAccount recreated under the provider's name", func() {
		cs := kubernetes.NewForConfigOrDie(admin)
		Expect(cs.CoreV1().ServiceAccounts(runtimev1alpha1.ProviderNamespace).Delete(ctx, identA, metav1.DeleteOptions{})).To(Succeed())
		Eventually(func() error {
			_, err := cs.CoreV1().ServiceAccounts(runtimev1alpha1.ProviderNamespace).Get(ctx, identA, metav1.GetOptions{})
			return err
		}).Should(Satisfy(apierrors.IsNotFound))
		again, againUID := testenv.ProviderIdentity(ctx, admin, identA)
		asAgain := testenv.ProviderClient(again, scheme.Scheme)

		err := write(asA, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err)).To(BeTrue(), "the deleted ServiceAccount's token: %v", err)
		err = write(asAgain, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the recreated ServiceAccount before its registration: %v", err)

		By("an operator registers the new ServiceAccount")
		pool := &storagev1alpha1.VolumePool{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolA}, pool)).To(Succeed())
		pool.Spec.IdentityRef = &storagev1alpha1.ProviderIdentityReference{Name: identA, UID: againUID}
		Expect(k8sClient.Update(ctx, pool)).To(Succeed())
		Expect(write(asAgain, reportA, runtimev1alpha1.ExclusionProvided)).To(Succeed())
	})

	It("leaves the reports of a provider recreated under its name unusable", func() {
		Expect(write(asA, reportA, runtimev1alpha1.ExclusionProvided)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}})).To(Succeed())
		err := write(asA, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the report of a deleted pool: %v", err)

		testenv.RegisterVolumePool(ctx, k8sClient, admin, poolA, identA)
		recreated := uidOf(&storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}})
		Expect(recreated).NotTo(Equal(reportA.Spec.ProviderRef.UID))
		err = write(asA, reportA, runtimev1alpha1.ExclusionProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the predecessor's report: %v", err)
		fresh := newReport(runtimev1alpha1.ProviderVolumePool, poolA, recreated)
		Expect(fresh.Name).NotTo(Equal(reportA.Name))
		Expect(write(asA, fresh, runtimev1alpha1.ExclusionProvided)).To(Succeed())
	})

	It("keeps a registration while a Volume, a grant or a Fence needs its provider, and lets it go afterwards", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "needed-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, context.Background(), ns)
		meta := func(name string, labels map[string]string) metav1.ObjectMeta {
			return metav1.ObjectMeta{Namespace: ns.Name, Name: name, Labels: labels}
		}
		m := runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}
		volume := &storagev1alpha1.Volume{ObjectMeta: meta("root", map[string]string{storagev1alpha1.LabelVolumePool: poolA}),
			Spec: storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: "fast"}, Size: resource.MustParse("1Gi")}}
		fence := &runtimev1alpha1.Fence{ObjectMeta: meta(runtimev1alpha1.FenceName(m, 1), nil), Spec: runtimev1alpha1.FenceSpec{
			MachineRef: m, Epoch: 1, Reason: runtimev1alpha1.FenceReasonManual,
			Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 1, Pool: poolA}},
			Network:   &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: pluginB, Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: 1}}}}},
			Enforcers: []string{runtimev1alpha1.VolumePoolEnforcer(poolA), pluginB},
		}}
		pool := &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}}
		plugin := &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: pluginB}}
		uidOf(pool)
		uidOf(plugin)
		needs := func(o client.Object, names ...string) {
			GinkgoHelper()
			err := k8sClient.Delete(ctx, o)
			Expect(err).To(Satisfy(apierrors.IsForbidden))
			for _, n := range names {
				Expect(err).To(MatchError(ContainSubstring(ns.Name + "/" + n)))
			}
		}
		Expect(k8sClient.Create(ctx, volume)).To(Succeed())
		Expect(k8sClient.Create(ctx, fence)).To(Succeed())
		needs(pool, volume.Name, fence.Name)
		needs(plugin, fence.Name)
		Expect(k8sClient.DeleteAllOf(ctx, &storagev1alpha1.VolumePool{}, client.DryRunAll)).To(Satisfy(apierrors.IsForbidden), "with all others")
		uidOf(pool)

		By("the Fence gone: nothing needs the plugin, and the Volume still the pool")
		Expect(k8sClient.Delete(ctx, fence)).To(Succeed())
		Expect(k8sClient.Delete(ctx, plugin)).To(Succeed())
		needs(pool, volume.Name)

		By("the Volume gone")
		Expect(k8sClient.Delete(ctx, volume)).To(Succeed())
		Expect(k8sClient.Delete(ctx, pool)).To(Succeed())
	})

	It("refuses withdrawing an exclusion guarantee while the provider has an obligation", func() {
		Expect(write(asA, reportA, runtimev1alpha1.ExclusionProvided)).To(Succeed())
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "obligation-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		DeferCleanup(k8sClient.Delete, context.Background(), ns)
		fence := &runtimev1alpha1.Fence{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, 1)},
			Spec: runtimev1alpha1.FenceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 1, Reason: runtimev1alpha1.FenceReasonManual,
				Volumes:   []runtimev1alpha1.FenceVolume{{VolumeUID: "v-uid", UpToEpoch: 1, Pool: poolA}},
				Enforcers: []string{runtimev1alpha1.VolumePoolEnforcer(poolA)},
			},
		}
		Expect(k8sClient.Create(ctx, fence)).To(Succeed())
		err := write(asA, reportA, runtimev1alpha1.ExclusionNotProvided)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "withdrawn with an outstanding Fence: %v", err)
		err = write(asA, reportA, "")
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "the declaration dropped with an outstanding Fence: %v", err)

		By("the provider enforces its entry; another provider cannot")
		entry := fence.DeepCopy()
		entry.Status.Enforcers = []runtimev1alpha1.FenceEnforcerStatus{{Name: runtimev1alpha1.VolumePoolEnforcer(poolA), Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: entry.Generation}}
		Expect(apierrors.IsForbidden(asB.Status().Update(ctx, entry.DeepCopy()))).To(BeTrue(), "B writes A's Fence entry")
		Expect(asA.Status().Update(ctx, entry)).To(Succeed())

		By("once the obligation is settled, the guarantee may go")
		Expect(k8sClient.Delete(ctx, fence)).To(Succeed())
		Eventually(func() error { return write(asA, reportA, runtimev1alpha1.ExclusionNotProvided) }).Should(Succeed())
	})
})
