// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package testenv runs the ectobase aggregated apiserver under envtest for
// controller test suites. Call its functions from a Ginkgo BeforeSuite.
package testenv

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	goruntime "runtime"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
)

// Scheme returns a scheme with the client-go, apiregistration, compute,
// networking, runtime and storage types.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	// apiserver-kit's envtest reads APIService objects through the client.
	utilruntime.Must(apiregistrationv1.AddToScheme(s))
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	utilruntime.Must(storagev1alpha1.AddToScheme(s))
	utilruntime.Must(networkingv1alpha1.AddToScheme(s))
	return s
}

// Start boots central's aggregated apiserver (all API groups), waits until its
// API groups are served, and registers its shutdown with Ginkgo.
func Start(scheme *runtime.Scheme) (client.Client, *rest.Config) {
	c, cfg := start(scheme, filepath.Join(repoRoot(), "config", "apiservice"), envtest.ProcessArgs{"mode": {"central"}})
	centralConfig = cfg
	return c, cfg
}

// CreateNetworkClass creates the NetworkAttachmentClass name, served by
// plugin, live migration allowed: the class a suite's Machines name.
// Suites name class "evpn" served by plugin "evpn", the provider their
// fake NetworkPlugins report and their networkprovider serves.
func CreateNetworkClass(ctx context.Context, c client.Client, name, plugin string) {
	gomega.Expect(c.Create(ctx, &networkingv1alpha1.NetworkAttachmentClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: plugin, LiveMigration: true},
	})).To(gomega.Succeed())
}

// EvpnProfile is the network profile a suite's hand-made pools report:
// plugin evpn, the plugin of the class its Machines name, with device kind
// TAP.
func EvpnProfile() *computeac.MachinePoolNetworkProfileApplyConfiguration {
	return computeac.MachinePoolNetworkProfile().WithPlugins(computeac.MachinePoolNetworkPlugin().WithName("evpn").WithDeviceKinds("TAP"))
}

// centralConfig is the config of the central apiserver Start booted last.
var centralConfig *rest.Config

// CentralConfig returns the config of the central apiserver Start booted,
// for specs that run managers of their own.
func CentralConfig() *rest.Config {
	gomega.Expect(centralConfig).NotTo(gomega.BeNil(), "testenv.Start has not run")
	return rest.CopyConfig(centralConfig)
}

// StartPool boots a pool cluster's apiserver: the same binary run with
// --mode=pool, serving only runtime.ectobase.dev, without the
// central-only kinds. The returned client uses scheme.
func StartPool(scheme *runtime.Scheme) (client.Client, *rest.Config) {
	dir := ginkgo.GinkgoT().TempDir()
	const runtimeAPIService = "v1alpha1.runtime.ectobase.dev.yaml"
	raw, err := os.ReadFile(filepath.Join(repoRoot(), "config", "apiservice", runtimeAPIService))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(os.WriteFile(filepath.Join(dir, runtimeAPIService), raw, 0o600)).To(gomega.Succeed())
	_, cfg := start(poolScheme(), dir, envtest.ProcessArgs{"mode": {"pool"}})
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return c, cfg
}

// centralOnly reports whether a pool cluster does not serve the
// runtime.ectobase.dev kind: one of runtimeapi.CentralOnlyKinds, or its list.
func centralOnly(kind string) bool {
	return slices.Contains(runtimeapi.CentralOnlyKinds, strings.TrimSuffix(kind, "List"))
}

// poolScheme is what a pool cluster serves, for waiting until it is ready:
// apiserver-kit's envtest waits until every kind its client's scheme knows in
// a served group version is discoverable, and a pool cluster never serves
// the central-only ones.
func poolScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(apiregistrationv1.AddToScheme(s))
	all := runtime.NewScheme()
	utilruntime.Must(runtimev1alpha1.AddToScheme(all))
	gv := runtimev1alpha1.SchemeGroupVersion
	for kind, typ := range all.KnownTypes(gv) {
		if !centralOnly(kind) {
			s.AddKnownTypeWithName(gv.WithKind(kind), reflect.New(typ).Interface().(runtime.Object))
		}
	}
	metav1.AddToGroupVersion(s, gv)
	return s
}

func start(scheme *runtime.Scheme, apiServiceDir string, args envtest.ProcessArgs) (client.Client, *rest.Config) {
	env, err := envtest.NewEnvironment(
		"github.com/ectobase/ectobase/cmd/ectobase-apiserver",
		[]string{},
		[]string{apiServiceDir},
	)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	env.SetAPIServerExtraArgs(args) // --mode is required
	c, err := env.Start(scheme, ginkgo.GinkgoWriter)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(env.Stop)
	gomega.Expect(env.WaitUntilReadyWithTimeout(5 * time.Minute)).To(gomega.Succeed())
	return c, env.GetRESTConfig()
}

// RunManager starts mgr in the background and stops it when the suite ends.
func RunManager(mgr manager.Manager) {
	ctx, cancel := context.WithCancel(context.Background())
	ginkgo.DeferCleanup(cancel)
	go func() {
		defer ginkgo.GinkgoRecover()
		gomega.Expect(mgr.Start(ctx)).To(gomega.Succeed())
	}()
}

func repoRoot() string {
	_, file, _, _ := goruntime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}
