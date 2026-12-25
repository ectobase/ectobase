// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"

	"github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/providerprincipal"
)

// TestProvider is the provider identity the suites register on the pools
// and plugins they fake a provider of by hand.
const TestProvider = "test-provider"

// ProviderRoleBinding grants the suites' provider identities every right
// (the group system:serviceaccounts:ectobase-providers): kube-apiserver
// lets their requests through, and central's ProviderWrites decides which
// provider facts each may write.
const ProviderRoleBinding = "ectobase-test-providers"

// ProviderIdentity returns a config that authenticates to central's
// kube-apiserver, reached through admin, as the provider identity
// ectobase-providers/<name> (a TokenRequest token; the namespace, that of
// the provider Leases, the ServiceAccount and the suites' provider rights
// are created if missing), and the ServiceAccount's UID.
func ProviderIdentity(ctx context.Context, admin *rest.Config, name string) (*rest.Config, types.UID) {
	cs := kubernetes.NewForConfigOrDie(admin)
	namespace := func(name string) func() error {
		return func() error {
			_, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
			return err
		}
	}
	for _, create := range []func() error{
		namespace(runtimev1alpha1.ProviderNamespace),
		namespace(runtimev1alpha1.DefaultProviderLeaseNamespace),
		func() error {
			_, err := cs.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: ProviderRoleBinding},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
				Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: providerprincipal.PrincipalGroup}},
			}, metav1.CreateOptions{})
			return err
		},
		func() error {
			_, err := cs.CoreV1().ServiceAccounts(runtimev1alpha1.ProviderNamespace).Create(ctx,
				&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
			return err
		},
	} {
		if err := create(); err != nil && !apierrors.IsAlreadyExists(err) {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	}
	sa, err := cs.CoreV1().ServiceAccounts(runtimev1alpha1.ProviderNamespace).Get(ctx, name, metav1.GetOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	tr, err := cs.CoreV1().ServiceAccounts(runtimev1alpha1.ProviderNamespace).CreateToken(ctx, name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](4 * 3600)}}, metav1.CreateOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cfg := rest.AnonymousClientConfig(admin)
	cfg.BearerToken = tr.Status.Token
	return cfg, sa.UID
}

// RegisterVolumePool creates VolumePool pool, or updates it, registering
// the provider identity ectobase-providers/<identity>, and returns that
// identity's config.
func RegisterVolumePool(ctx context.Context, c client.Client, admin *rest.Config, pool, identity string) *rest.Config {
	cfg, uid := ProviderIdentity(ctx, admin, identity)
	ref := &storagev1alpha1.ProviderIdentityReference{Name: identity, UID: uid}
	registerProvider(ctx, c, &storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: pool}}, func(o client.Object) {
		o.(*storagev1alpha1.VolumePool).Spec.IdentityRef = ref
	})
	return cfg
}

// RegisterNetworkPlugin creates NetworkPlugin plugin, or updates it,
// registering the provider identity ectobase-providers/<identity>, and
// returns that identity's config.
func RegisterNetworkPlugin(ctx context.Context, c client.Client, admin *rest.Config, plugin, identity string) *rest.Config {
	cfg, uid := ProviderIdentity(ctx, admin, identity)
	ref := networkingv1alpha1.ProviderIdentityReference{Name: identity, UID: uid}
	registerProvider(ctx, c, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: plugin}}, func(o client.Object) {
		o.(*networkingv1alpha1.NetworkPlugin).Spec.IdentityRef = ref
	})
	return cfg
}

// SetHostFencing makes the NetworkPlugin plugin declare subject-fencing,
// or not, as its networkprovider would: provider acts as its registered
// identity (ProviderClient).
func SetHostFencing(ctx context.Context, provider client.Client, plugin string, declared bool) {
	gomega.Eventually(func(g gomega.Gomega) {
		p := &networkingv1alpha1.NetworkPlugin{}
		g.Expect(provider.Get(ctx, client.ObjectKey{Name: plugin}, p)).To(gomega.Succeed())
		p.Status.Capabilities = nil
		if declared {
			p.Status.Capabilities = []string{networkingv1alpha1.NetworkPluginCapabilitySubjectFencing}
		}
		g.Expect(provider.Status().Update(ctx, p)).To(gomega.Succeed())
	}).Should(gomega.Succeed())
}

// ProviderClient returns a client of scheme acting as cfg's identity.
func ProviderClient(cfg *rest.Config, scheme *runtime.Scheme) client.Client {
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return c
}

// registerProvider creates obj with set applied, or applies set to the stored one.
func registerProvider(ctx context.Context, c client.Client, obj client.Object, set func(client.Object)) {
	gomega.Eventually(func(g gomega.Gomega) {
		cur := obj.DeepCopyObject().(client.Object)
		err := c.Get(ctx, client.ObjectKeyFromObject(obj), cur)
		if apierrors.IsNotFound(err) {
			set(cur)
			g.Expect(c.Create(ctx, cur)).To(gomega.Succeed())
			return
		}
		g.Expect(err).NotTo(gomega.HaveOccurred())
		set(cur)
		g.Expect(c.Update(ctx, cur)).To(gomega.Succeed())
	}).Should(gomega.Succeed())
}

// PluginUID is the registration UID the suites without central give the
// network plugins their grant copies name.
const PluginUID types.UID = "plugin-uid"

// ReportReady creates, for the current incarnation of Host host, the
// reports of its machine runtime and of the network plugins plugins (of
// registration PluginUID) that it lacks, each assessed and Ready, as its
// computelet and the cell's broker would. One that exists is left alone:
// its writer, or a spec, decides what it says (SetReport).
func ReportReady(ctx context.Context, c client.Client, host string, plugins ...string) error {
	providers := []runtimev1alpha1.ProviderReference{{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: runtimev1alpha1.MachineRuntimeProvider}}
	for _, p := range plugins {
		providers = append(providers, runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: p, UID: PluginUID})
	}
	for _, p := range providers {
		if err := SetReport(ctx, c, host, p, nil); err != nil {
			return err
		}
	}
	return nil
}

// SetReport sets the Ready condition of host's report of provider, assessed
// at its current generation, to ready; the report is created if there is
// none. With ready nil it only creates a missing one, Ready. A machine
// runtime's UID is the Host's, whatever provider says.
func SetReport(ctx context.Context, c client.Client, host string, provider runtimev1alpha1.ProviderReference, ready *metav1.Condition) error {
	return retry(ctx, func(ctx context.Context) error {
		h, err := HostRef(ctx, c, host)
		if err != nil {
			return err
		}
		if provider.Kind == runtimev1alpha1.ProviderMachineRuntime {
			provider.UID = h.UID
		}
		cell := CellUID
		id := &runtimev1alpha1.CellIdentity{}
		if err := c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err == nil {
			cell = id.Spec.ComputeCellRef.UID
		} else if !apierrors.IsNotFound(err) {
			return err
		}
		rep := &runtimev1alpha1.HostProviderStatus{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName(cell, h.UID, provider.Kind, provider.UID)},
			Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: h, ProviderRef: provider}}
		err = c.Get(ctx, client.ObjectKeyFromObject(rep), rep)
		if apierrors.IsNotFound(err) {
			err = c.Create(ctx, rep)
		}
		if err != nil {
			return err
		}
		want := metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: "Ready"}
		if ready != nil {
			want = *ready
			want.Type = runtimev1alpha1.ConditionProviderReady
		} else if rep.Status.ObservedGeneration != 0 {
			return nil
		}
		assessed(rep, want)
		return c.Status().Update(ctx, rep, client.FieldOwner("testenv-reports"))
	})
}

// assessed has rep say in memory that its provider assessed the host at rep's current
// generation, with the Ready condition ready.
func assessed(rep *runtimev1alpha1.HostProviderStatus, ready metav1.Condition) {
	rep.Status.ObservedHostUID, rep.Status.ObservedGeneration = rep.Spec.HostRef.UID, rep.Generation
	rep.Status.ExclusionGuarantee = runtimev1alpha1.ExclusionNotProvided
	if rep.Spec.ProviderRef.Kind == runtimev1alpha1.ProviderNetworkPlugin {
		// As one that can cut off a lost host: its Machines are recovered.
		rep.Status.ExclusionGuarantee = runtimev1alpha1.ExclusionProvided
		meta.SetStatusCondition(&rep.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue, Reason: "Healthy"})
	}
	meta.SetStatusCondition(&rep.Status.Conditions, ready)
}
