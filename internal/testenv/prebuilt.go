// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"time"

	utilsenvtest "github.com/ironcore-dev/ironcore/utils/envtest"
	utilapiserver "github.com/ironcore-dev/ironcore/utils/envtest/apiserver"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	apiregistrationv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// apiServer is the ectobase-apiserver every server is a process of; empty,
// it is built from source.
var apiServer string

// UseAPIServer makes Start and StartCell run the ectobase-apiserver at path
// instead of building one, for a program that has no source tree. The faults
// build and CentralReplica still need the source. Call it before them.
func UseAPIServer(path string) { apiServer = path }

// startPrebuilt is what apiserver-kit's Environment does for start, which
// only knows servers it builds.
func startPrebuilt(scheme *runtime.Scheme, apiServiceDir string) (client.Client, *rest.Config) {
	env := &envtest.Environment{}
	// kube-apiserver tells central the caller's UID (since 1.33).
	env.ControlPlane.GetAPIServer().Configure().Set("requestheader-uid-headers", "X-Remote-Uid")
	ext := &utilsenvtest.EnvironmentExtensions{APIServiceDirectoryPaths: []string{apiServiceDir}, ErrorIfAPIServicePathIsMissing: true}
	// Registered first: a start that fails half way has processes to stop.
	ginkgo.DeferCleanup(func() error { return utilsenvtest.StopWithExtensions(env, ext) })
	cfg, err := utilsenvtest.StartWithExtensions(env, ext)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	server, err := utilapiserver.New(cfg, utilapiserver.Options{
		Command:     []string{apiServer},
		Args:        utilapiserver.EmptyProcessArgs().Set("mode", "central"),
		ETCDServers: []string{env.ControlPlane.Etcd.URL.String()},
		Host:        ext.APIServiceInstallOptions.LocalServingHost,
		Port:        ext.APIServiceInstallOptions.LocalServingPort,
		CertDir:     ext.APIServiceInstallOptions.LocalServingCertDir,
		Stdout:      ginkgo.GinkgoWriter,
		Stderr:      ginkgo.GinkgoWriter,
		// A machine that starts several simulators at once is slow.
		HealthTimeout: time.Minute,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(server.Stop)
	gomega.Expect(server.Start()).To(gomega.Succeed())

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Eventually(func(g gomega.Gomega) {
		services := &apiregistrationv1.APIServiceList{}
		g.Expect(c.List(context.Background(), services)).To(gomega.Succeed())
		for _, s := range services.Items {
			available := false
			for _, cond := range s.Status.Conditions {
				available = available || cond.Type == apiregistrationv1.Available && cond.Status == apiregistrationv1.ConditionTrue
			}
			g.Expect(available).To(gomega.BeTrue(), "the APIService %s is not available", s.Name)
		}
		for _, l := range []client.ObjectList{&computev1alpha1.MachineList{}, &networkingv1alpha1.NetworkPluginList{},
			&runtimev1alpha1.MachineInstanceList{}, &storagev1alpha1.VolumeList{}} {
			g.Expect(c.List(context.Background(), l)).To(gomega.Succeed())
		}
	}).WithTimeout(time.Minute).WithPolling(100 * time.Millisecond).Should(gomega.Succeed())
	return c, cfg
}
