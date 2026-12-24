// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main_test

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.opendefense.cloud/kit/envtest"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/charttest"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/providerreport"
	"github.com/ectobase/ectobase/pkg/volumeprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// anyGrant is a networkprovider's hooks that constrain nothing.
type anyGrant struct{}

func (anyGrant) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, true, nil
}
func (anyGrant) Prepare(context.Context, *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return nil, nil
}
func (anyGrant) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }

// The rights central's chart gives the providers (templates/providers.yaml),
// with what a provider's own chart adds: a Role naming its provider Lease,
// and the unnamed create its leader election needs in the same namespace.
// They suffice for both provider libraries, and give no provider another's
// Lease, report or registration.
var _ = Describe("provider rights", func() {
	ctx := envtest.Context()

	It("suffice for each provider's own facts, and reach no other provider's", func() {
		admin := testEnv.GetRESTConfig()
		n := providerSeq.Add(1)
		poolA, pluginB := fmt.Sprintf("rights-a-%d", n), fmt.Sprintf("rights-b-%d", n)
		const leaseNS = runtimev1alpha1.DefaultProviderLeaseNamespace

		By("registering A bare, its identity by a later update, and B")
		Expect(k8sClient.Create(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: poolA}})).To(Succeed())
		cfgA := testenv.RegisterVolumePool(ctx, k8sClient, admin, poolA, poolA)
		cfgB := testenv.RegisterNetworkPlugin(ctx, k8sClient, admin, pluginB, pluginB)
		pool, plugin := &storagev1alpha1.VolumePool{}, &networkingv1alpha1.NetworkPlugin{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: poolA}, pool)).To(Succeed())
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pluginB}, plugin)).To(Succeed())
		DeferCleanup(func() {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pool))).To(Succeed())
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, plugin))).To(Succeed())
		})

		By("the chart's rights in place of the suite's")
		Expect(k8sClient.Delete(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: testenv.ProviderRoleBinding}})).To(Succeed())
		asA, asB := testenv.ProviderClient(cfgA, scheme.Scheme), testenv.ProviderClient(cfgB, scheme.Scheme)
		DeferCleanup(func() {
			testenv.ProviderIdentity(ctx, admin, testenv.TestProvider) // binds them again
			Eventually(func() error {
				return provider.List(ctx, &rbacv1.ClusterRoleList{})
			}).Should(Succeed())
		})
		for _, obj := range charttest.Render(GinkgoTB(), filepath.Join("..", "..", "deploy", "helm", "ectobase"), "--show-only", "templates/providers.yaml") {
			if obj.GetKind() == "Namespace" {
				continue // the suite made it
			}
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, obj)
		}
		grant := func(name, clusterRole, lease string) {
			subject := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: runtimev1alpha1.ProviderNamespace, Name: name}}
			leases := func(verbs []string, names ...string) rbacv1.PolicyRule {
				return rbacv1.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: verbs, ResourceNames: names}
			}
			for _, obj := range []client.Object{
				&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}, Subjects: subject,
					RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: clusterRole}},
				&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: leaseNS, Name: name}, Rules: []rbacv1.PolicyRule{
					leases([]string{"get", "update", "patch"}, lease),
					leases([]string{"create"}),
				}},
				&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: leaseNS, Name: name}, Subjects: subject,
					RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}},
			} {
				Expect(k8sClient.Create(ctx, obj)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, obj)
			}
		}
		leaseA, leaseB := runtimev1alpha1.VolumeProviderLeaseName(poolA), runtimev1alpha1.ProviderLeaseName(pluginB)
		grant(poolA, "ectobase-volume-provider", leaseA)
		grant(pluginB, "ectobase-network-provider", leaseB)
		lease := func(name string) *coordinationv1.Lease {
			return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: leaseNS, Name: name}}
		}
		apply := func(c client.Client, name string) error {
			return c.Apply(ctx, coordinationv1ac.Lease(name, leaseNS).WithAnnotations(map[string]string{"by": "intruder"}), client.FieldOwner("intruder"), client.ForceOwnership)
		}
		beForbidden := Satisfy(apierrors.IsForbidden)

		By("waiting until the rights and the policy are in force: B is refused the Lease A has not made yet")
		Eventually(func(g Gomega) {
			g.Expect(asB.List(ctx, &rbacv1.ClusterRoleList{})).To(beForbidden, "the suite's rights are gone")
			err := asB.Create(ctx, lease(leaseA))
			if err == nil {
				Expect(k8sClient.Delete(ctx, lease(leaseA))).To(Succeed())
			}
			g.Expect(err).To(beForbidden)
			g.Expect(err.Error()).To(ContainSubstring("only a caller that may update this provider Lease creates it"))
		}).WithTimeout(time.Minute).Should(Succeed())
		Expect(asA.Create(ctx, lease(leaseB))).To(beForbidden)
		Expect(apply(asB, leaseA)).To(beForbidden, "created by an apply")
		election := lease(fmt.Sprintf("election-%d", n))
		Expect(asA.Create(ctx, election)).To(Succeed(), "leader election in the same namespace goes on")
		DeferCleanup(k8sClient.Delete, ctx, election)

		By("both providers doing their work with these rights")
		report := func(kind runtimev1alpha1.ProviderKind, of client.Object, label string) *runtimev1alpha1.HostProviderStatus {
			host := uuid.NewUUID()
			r := &runtimev1alpha1.HostProviderStatus{
				ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, kind, of.GetUID()), Labels: map[string]string{label: of.GetName()}},
				Spec: runtimev1alpha1.HostProviderStatusSpec{
					HostRef:     runtimev1alpha1.HostReference{Name: "host-1", UID: host, Generation: "x"},
					ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: of.GetName(), UID: of.GetUID()},
				},
			}
			Expect(k8sClient.Create(ctx, r)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, r)
			return r
		}
		reportA := report(runtimev1alpha1.ProviderVolumePool, pool, storagev1alpha1.LabelVolumePool)
		reportB := report(runtimev1alpha1.ProviderNetworkPlugin, plugin, runtimev1alpha1.LabelProvider)
		run := func(start func(context.Context) error) {
			pctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				Expect(start(pctx)).To(Succeed())
			}()
			DeferCleanup(func() {
				cancel()
				<-done
			})
		}
		volumes, networks := fake.NewVolumeRuntime(), fake.NewNetworkRuntime()
		run(func(ctx context.Context) error {
			p, err := volumeprovider.New(volumeprovider.Options{Pool: poolA, Labels: map[string]string{"zone": "a"}, Provisioner: "rights.test",
				Capacity: resource.MustParse("1Gi"), Config: rest.CopyConfig(cfgA), VolumeRuntime: fake.Serve(GinkgoT(), volumes.Register),
				ResyncInterval: time.Second, DisableLeaderElection: true})
			if err != nil {
				return err
			}
			return p.Start(ctx)
		})
		run(func(ctx context.Context) error {
			return networkprovider.Run(ctx, networkprovider.Options{Plugin: pluginB, Hooks: anyGrant{}, Config: rest.CopyConfig(cfgB),
				NetworkRuntime: fake.Serve(GinkgoT(), networks.Register), ResyncInterval: time.Second, DisableLeaderElection: true})
		})
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool)).To(Succeed())
			g.Expect(pool.Labels).To(HaveKeyWithValue("zone", "a"), "the pool stored without managed fields takes its provider's first apply")
			g.Expect(meta.IsStatusConditionTrue(pool.Status.Conditions, storagev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(plugin), plugin)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(plugin.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady)).To(BeTrue())
			for _, r := range []*runtimev1alpha1.HostProviderStatus{reportA, reportB} {
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(r), r)).To(Succeed())
				g.Expect(r.Status.ObservedGeneration).To(Equal(r.Generation))
			}
			for _, name := range []string{leaseA, leaseB} {
				l := lease(name)
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(l), l)).To(Succeed())
				g.Expect(l.Spec.RenewTime).NotTo(BeNil())
				g.Expect(providerreport.Sequence(l)).To(BeNumerically(">", 1))
			}
		}).WithTimeout(time.Minute).Should(Succeed())

		By("neither writing the other's Lease or report, nor making reports or registrations")
		for _, tc := range []struct {
			name   string
			c      client.Client
			lease  string
			report *runtimev1alpha1.HostProviderStatus
		}{{"A", asA, leaseB, reportB}, {"B", asB, leaseA, reportA}} {
			l := lease(tc.lease)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(l), l)).To(Succeed())
			Expect(tc.c.Update(ctx, l)).To(beForbidden, tc.name+" updates the other's Lease")
			Expect(apply(tc.c, tc.lease)).To(beForbidden, tc.name+" applies the other's Lease")
			Expect(tc.c.Delete(ctx, l)).To(beForbidden, tc.name+" deletes the other's Lease")

			err := tc.c.Status().Patch(ctx, tc.report.DeepCopy(), client.RawPatch("application/merge-patch+json", []byte(`{"status":{"observedGeneration":99}}`)))
			Expect(err).To(beForbidden, tc.name+" writes the other's report")
			Expect(err.Error()).To(ContainSubstring("provider identity is"), "RBAC lets it through; admission refuses it")
			forged := tc.report.DeepCopy()
			forged.ObjectMeta = metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", "forged", forged.Spec.ProviderRef.Kind, forged.Spec.ProviderRef.UID)}
			forged.Spec.HostRef.UID, forged.Status = "forged", runtimev1alpha1.HostProviderStatusStatus{}
			Expect(tc.c.Create(ctx, forged)).To(beForbidden, tc.name+" creates a report of the other's")
			Expect(tc.c.Create(ctx, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: "forged"}})).To(beForbidden, tc.name+" registers a pool")
		}

		By("an installer registering the provider its Role names, and no other")
		cfgI := installer(ctx, admin, fmt.Sprintf("installer-%d", n), fmt.Sprintf("mine-%d", n))
		asI := testenv.ProviderClient(cfgI, scheme.Scheme)
		plug := func(name string) *networkingv1alpha1.NetworkPlugin {
			return &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: networkingv1alpha1.NetworkPluginSpec{IdentityRef: plugin.Spec.IdentityRef}}
		}
		mine := plug(fmt.Sprintf("mine-%d", n))
		Eventually(func() error { return asI.Create(ctx, mine.DeepCopy()) }).Should(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, mine)
		err := asI.Create(ctx, plug(fmt.Sprintf("theirs-%d", n)))
		Expect(err).To(beForbidden)
		Expect(err.Error()).To(ContainSubstring("only a caller that may update networkplugins"))
	})
})

// installer is a ServiceAccount outside the providers' namespace that may
// create NetworkPlugins, a verb RBAC cannot restrict by name, but update
// only the one named plugin.
func installer(ctx context.Context, admin *rest.Config, name, plugin string) *rest.Config {
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: name}}
	rule := func(verbs []string, names ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{networkingv1alpha1.SchemeGroupVersion.Group}, Resources: []string{"networkplugins"}, Verbs: verbs, ResourceNames: names}
	}
	for _, obj := range []client.Object{
		sa,
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{rule([]string{"create"}), rule([]string{"get", "update"}, plugin)}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: sa.Namespace, Name: name}},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}},
	} {
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, obj)
	}
	tr, err := kubernetes.NewForConfigOrDie(admin).CoreV1().ServiceAccounts(sa.Namespace).CreateToken(ctx, name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())
	cfg := rest.AnonymousClientConfig(admin)
	cfg.BearerToken = tr.Status.Token
	return cfg
}
