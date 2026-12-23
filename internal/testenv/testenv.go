// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package testenv runs the ectobase apiserver for controller test suites:
// central aggregated under envtest (Start), and a cell standalone on an
// etcd of its own (StartCellClient, StartCell). Call its functions from a
// Ginkgo BeforeSuite.
package testenv

import (
	"context"
	"os"
	"time"

	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"go.opendefense.cloud/kit/envtest"

	ginkgo "github.com/ectobase/ectobase/internal/harness"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	computeac "github.com/ectobase/ectobase/client-go/applyconfigurations/compute/v1alpha1"
	"github.com/ectobase/ectobase/config/apiservice"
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
// API groups are served, and registers its shutdown with Ginkgo. opts apply
// first (WithCentralFaults).
func Start(scheme *runtime.Scheme, opts ...CentralOption) (client.Client, *rest.Config) {
	for _, o := range opts {
		o()
	}
	if apiServer != "" {
		c := StartCentral(scheme)
		return c.Client, c.Config
	}
	env, c, cfg := start(scheme, apiServiceDir())
	centralEnv = env
	centralConfig = cfg
	return c, cfg
}

// apiServiceDir is a directory with central's APIServices, until the suite ends.
func apiServiceDir() string {
	dir, err := os.MkdirTemp("", "ectobase-apiservice-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, dir)
	gomega.Expect(os.CopyFS(dir, apiservice.FS)).To(gomega.Succeed())
	return dir
}

// CreateNetworkClass creates the NetworkAttachmentClass name, served by
// plugin, live migration allowed: the class a suite's Machines name. It
// registers plugin (its NetworkPlugin, for an identity nobody has) unless
// it is already; a suite with a provider of it calls RegisterNetworkPlugin
// first.
// Suites name class "evpn" served by plugin "evpn", the provider their
// fake NetworkPlugins report and their networkprovider serves.
//
// hostFencing is the class's: Required for a plugin whose provider the suite
// runs and which declares address-fencing (testnetwork), NotRequired for one
// nobody serves, which declares nothing.
func CreateNetworkClass(ctx context.Context, c client.Client, name, plugin string, hostFencing networkingv1alpha1.HostFencing) {
	gomega.Expect(client.IgnoreAlreadyExists(c.Create(ctx, &networkingv1alpha1.NetworkPlugin{
		ObjectMeta: metav1.ObjectMeta{Name: plugin},
		Spec:       networkingv1alpha1.NetworkPluginSpec{IdentityRef: networkingv1alpha1.ProviderIdentityReference{Name: "nobody", UID: "nobody"}},
	}))).To(gomega.Succeed())
	gomega.Expect(c.Create(ctx, &networkingv1alpha1.NetworkAttachmentClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       networkingv1alpha1.NetworkAttachmentClassSpec{Plugin: plugin, LiveMigration: true, HostFencing: hostFencing},
	})).To(gomega.Succeed())
}

// EvpnProfile is the network profile a suite's hand-made cells report:
// plugin evpn, the plugin of the class its Machines name, with device kind
// TAP.
func EvpnProfile() *computeac.CellNetworkProfileApplyConfiguration {
	return computeac.CellNetworkProfile().WithPlugins(computeac.CellNetworkPlugin().WithName("evpn").WithDeviceKinds("TAP"))
}

// centralConfig is the config of the central apiserver Start booted last,
// centralEnv its environment.
var (
	centralConfig *rest.Config
	centralEnv    *envtest.Environment
)

// CentralReplica starts another process of the central apiserver Start
// booted, on the same etcd, with env (KEY=value) added to its environment,
// and stops it when the spec or suite ends. It is reached directly, as
// kube-apiserver's aggregator reaches it (Replica.Config).
func CentralReplica(env ...string) *envtest.Replica {
	gomega.Expect(centralEnv).NotTo(gomega.BeNil(), "testenv.Start has not run")
	r, err := centralEnv.StartReplica(env...)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(r.Stop)
	return r
}

// CentralConfig returns the config of the central apiserver Start booted,
// for specs that run managers of their own.
func CentralConfig() *rest.Config {
	gomega.Expect(centralConfig).NotTo(gomega.BeNil(), "testenv.Start has not run")
	return rest.CopyConfig(centralConfig)
}

func start(scheme *runtime.Scheme, dir string) (*envtest.Environment, client.Client, *rest.Config) {
	env, err := envtest.NewEnvironment(
		"github.com/ectobase/ectobase/cmd/ectobase-apiserver",
		[]string{},
		[]string{dir},
	)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	env.SetAPIServerExtraArgs(envtest.ProcessArgs{"mode": {"central"}}) // --mode is required
	// Central serves no cell-only kinds.
	env.SkipReadinessKinds(CellOnlyGVKs()...)
	c, err := env.Start(scheme, ginkgo.GinkgoWriter)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(env.Stop)
	gomega.Expect(env.WaitUntilReadyWithTimeout(5 * time.Minute)).To(gomega.Succeed())
	return env, c, env.GetRESTConfig()
}

// CellOnlyGVKs are the runtime kinds only a cell serves
// (runtimeapi.CellOnlyKinds): central's readiness leaves them out.
func CellOnlyGVKs() []schema.GroupVersionKind {
	var gvks []schema.GroupVersionKind
	for _, k := range runtimeapi.CellOnlyKinds {
		gvks = append(gvks, runtimev1alpha1.SchemeGroupVersion.WithKind(k))
	}
	return gvks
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
