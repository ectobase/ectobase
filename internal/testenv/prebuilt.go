// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"time"

	utilsenvtest "github.com/ironcore-dev/ironcore/utils/envtest"
	utilapiserver "github.com/ironcore-dev/ironcore/utils/envtest/apiserver"
	"github.com/onsi/gomega"
	"golang.org/x/sys/unix"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/discovery"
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

// Central is a central whose API servers can be stopped and started again
// (StartCentral).
type Central struct {
	Client client.Client
	Config *rest.Config
	// Clients is the CA of its clients, for a signer.
	Clients *ClientCA

	env     *envtest.Environment
	options utilapiserver.Options
	server  *utilapiserver.APIServer
}

// StartCentral is Start with the ectobase-apiserver of UseAPIServer.
func StartCentral(scheme *runtime.Scheme) *Central {
	c := startPrebuilt(scheme, apiServiceDir())
	centralConfig = c.Config
	return c
}

// startPrebuilt is what apiserver-kit's Environment does for start, which
// only knows servers it builds.
func startPrebuilt(scheme *runtime.Scheme, apiServiceDir string) *Central {
	env := &envtest.Environment{}
	kube := env.ControlPlane.GetAPIServer()
	// kube-apiserver tells central the caller's UID (since 1.33).
	kube.Configure().Set("requestheader-uid-headers", "X-Remote-Uid").Set("permit-port-sharing", "true").
		Set("shutdown-send-retry-after", "true") // see Stop
	// Its serving certificate and its key for tokens outlive a stop only in
	// a directory that is not its own.
	certs, err := os.MkdirTemp("", "ectobase-kube-apiserver-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(os.RemoveAll, certs)
	kube.CertDir = certs
	ext := &utilsenvtest.EnvironmentExtensions{APIServiceDirectoryPaths: []string{apiServiceDir}, ErrorIfAPIServicePathIsMissing: true}
	// Registered first: a start that fails half way has processes to stop.
	ginkgo.DeferCleanup(func() error { return utilsenvtest.StopWithExtensions(env, ext) })
	c := &Central{env: env, Clients: NewClientCA(certs)}
	kube.Authn = c.Clients
	c.Config, err = utilsenvtest.StartWithExtensions(env, ext)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	kubePort, err := strconv.Atoi(kube.Port)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	keepPort(kube.Address, kubePort)

	c.options = utilapiserver.Options{
		Command:     []string{apiServer},
		Args:        utilapiserver.EmptyProcessArgs().Set("mode", "central").Set("permit-port-sharing", "true"),
		ETCDServers: []string{env.ControlPlane.Etcd.URL.String()},
		Host:        ext.APIServiceInstallOptions.LocalServingHost,
		Port:        ext.APIServiceInstallOptions.LocalServingPort,
		CertDir:     ext.APIServiceInstallOptions.LocalServingCertDir,
		Stdout:      ginkgo.GinkgoWriter,
		Stderr:      ginkgo.GinkgoWriter,
		// A machine that starts several simulators at once is slow.
		HealthTimeout: time.Minute,
	}
	ginkgo.DeferCleanup(c.stop)
	c.startServer()
	keepPort(c.options.Host, c.options.Port)
	c.Client, err = client.New(c.Config, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	c.waitServed()
	return c
}

// startServer starts the ectobase-apiserver: a new one each time, as the
// library's cannot be started twice.
func (c *Central) startServer() {
	var err error
	c.server, err = utilapiserver.New(c.Config, c.options)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(c.server.Start()).To(gomega.Succeed())
}

// Stop stops both API servers. etcd runs on, and with it everything that
// central stored. With shutdown-send-retry-after, kube-apiserver gives open
// watches two seconds to end instead of a minute; the ectobase-apiserver has
// no such flag, but kube-apiserver is its only client.
func (c *Central) Stop() { gomega.Expect(c.stop()).To(gomega.Succeed()) }

// stop is Stop for a cleanup as well. The ectobase-apiserver would wait up to
// a minute for its watches, which end with kube-apiserver: that one goes first.
func (c *Central) stop() error {
	return errors.Join(c.env.ControlPlane.GetAPIServer().Stop(), c.server.Stop())
}

// Restart starts what Stop stopped, with the same addresses, certificates
// and tokens, and waits until central's API is served.
func (c *Central) Restart() {
	gomega.Expect(c.env.ControlPlane.GetAPIServer().Start()).To(gomega.Succeed())
	c.startServer()
	c.waitServed()
}

// waitServed waits until kube-apiserver serves every kind of central.
func (c *Central) waitServed() {
	// Lists every kind, and fails for a group that kube-apiserver calls stale: it may do so for
	// a while after the APIService is Available, and a manager that starts then ends.
	kinds, err := discovery.NewDiscoveryClientForConfig(c.Config)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Eventually(func(g gomega.Gomega) {
		services := &apiregistrationv1.APIServiceList{}
		g.Expect(c.Client.List(context.Background(), services)).To(gomega.Succeed())
		for _, s := range services.Items {
			available := false
			for _, cond := range s.Status.Conditions {
				available = available || cond.Type == apiregistrationv1.Available && cond.Status == apiregistrationv1.ConditionTrue
			}
			g.Expect(available).To(gomega.BeTrue(), "the APIService %s is not available", s.Name)
		}
		for _, l := range []client.ObjectList{&computev1alpha1.MachineList{}, &networkingv1alpha1.NetworkPluginList{},
			&runtimev1alpha1.MachineInstanceList{}, &storagev1alpha1.VolumeList{}} {
			g.Expect(c.Client.List(context.Background(), l)).To(gomega.Succeed())
		}
		_, _, err := kinds.ServerGroupsAndResources()
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}).WithTimeout(time.Minute).WithPolling(100 * time.Millisecond).Should(gomega.Succeed())
}

// keepPort keeps a port that a server with --permit-port-sharing listens on
// from everyone else's use while that server is stopped: a socket that is
// bound to it and never listens.
func keepPort(host string, port int) {
	ip := net.ParseIP(host).To4()
	gomega.Expect(ip).NotTo(gomega.BeNil(), "the address %s is not IPv4", host)
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	unix.CloseOnExec(fd)
	ginkgo.DeferCleanup(func() error { return unix.Close(fd) })
	gomega.Expect(unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)).To(gomega.Succeed())
	gomega.Expect(unix.Bind(fd, &unix.SockaddrInet4{Port: port, Addr: [4]byte(ip)})).To(gomega.Succeed())
}
