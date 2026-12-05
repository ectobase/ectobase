// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package testenv runs the ectobase aggregated apiserver under envtest for
// controller test suites. Call its functions from a Ginkgo BeforeSuite.
package testenv

import (
	"context"
	"path/filepath"
	goruntime "runtime"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// Scheme returns a scheme with the client-go, apiregistration, compute, and runtime types.
func Scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	// apiserver-kit's envtest reads APIService objects through the client.
	utilruntime.Must(apiregistrationv1.AddToScheme(s))
	utilruntime.Must(computev1alpha1.AddToScheme(s))
	utilruntime.Must(runtimev1alpha1.AddToScheme(s))
	return s
}

// Start boots the aggregated apiserver, waits until its API groups are served,
// and registers its shutdown with Ginkgo.
func Start(scheme *runtime.Scheme) (client.Client, *rest.Config) {
	env, err := envtest.NewEnvironment(
		"github.com/ectobase/ectobase/cmd/ectobase-apiserver",
		[]string{},
		[]string{filepath.Join(repoRoot(), "config", "apiservice")},
	)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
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
