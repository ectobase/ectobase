// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scheduler_test

import (
	"context"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/instance"
	"github.com/ectobase/ectobase/internal/controllers/scheduler"
	"github.com/ectobase/ectobase/internal/fakes"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	k8sClient client.Client
	provider  *fakes.Provider
)

func TestScheduler(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(15 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "scheduler suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	scheme := testenv.Scheme()
	c, cfg := testenv.Start(scheme)
	k8sClient = c

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	Expect(err).NotTo(HaveOccurred())
	Expect((&instance.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	Expect((&scheduler.Reconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	Expect((&scheduler.ProviderReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr)).To(Succeed())
	provider = &fakes.Provider{Client: mgr.GetClient()}
	Expect(provider.SetupWithManager(mgr)).To(Succeed())
	testenv.RunManager(mgr)
	servePlugin("evpn")
	testenv.StartDelegates(context.Background(), k8sClient, cfg, "delegates").Pool(context.Background(), volumePool)
})

// volumePool is the pool of every Volume here.
const volumePool = "vpool-scheduler"

// servePlugin registers the NetworkPlugin name, served by provider, with a class of
// its name.
func servePlugin(name string) {
	GinkgoHelper()
	ctx := context.Background()
	identity := testenv.ProviderClient(testenv.RegisterNetworkPlugin(ctx, k8sClient, testenv.CentralConfig(), name, name), k8sClient.Scheme())
	testenv.CreateNetworkClass(ctx, k8sClient, name, name, networkingv1alpha1.HostFencingNotRequired)
	Expect(provider.Serve(ctx, k8sClient, identity, name)).To(Succeed())
}
