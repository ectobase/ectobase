// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/centralmanager"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/computelet"
)

const (
	networkPlugin = "fake.network.ectobase.dev"
	volumePool    = "simulated"

	// cellLabel is on every ComputeCell, with its name, for the
	// cellSelector of a Machine.
	cellLabel = "cell"

	// machinesPerHost of MachineClass fit on a host.
	machinesPerHost = 4

	// stepTimeout bounds each condition a step waits for.
	stepTimeout = time.Minute
)

// builder starts the parts of an environment. Everything it starts is
// stopped by the Program's cleanups, and what goes wrong is a failure of the
// harness, as in a suite.
type builder struct {
	wire.Config
	program *harness.Program
	log     logr.Logger

	scheme  *runtime.Scheme
	central client.Client
	config  *rest.Config
	storage *teststorage.Storage
}

type simulatedCell struct {
	wire.Cell
	index  int
	env    *testenv.Cell
	client client.Client
}

func (b *builder) fast() bool { return b.Timings != wire.DefaultTimings }

// build runs the steps of the start. ctx is checked between them, so a stop
// waits for the running step only.
func (b *builder) build(ctx context.Context) ([]wire.Cell, error) {
	gomega.SetDefaultEventuallyTimeout(stepTimeout)
	b.scheme = testenv.Scheme()
	step := func(name string, f func(context.Context)) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := time.Now()
		if err := b.program.Do(func() { f(ctx) }); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		b.log.Info("started", "part", name, "seconds", time.Since(start).Seconds())
		return nil
	}

	if err := step("central", b.startCentral); err != nil {
		return nil, err
	}
	if err := step("central's controllers and providers", b.startControllers); err != nil {
		return nil, err
	}
	cells := make([]*simulatedCell, b.Cells)
	for i := range cells {
		name := wire.CellName(i + 1)
		if err := step(name, func(ctx context.Context) { cells[i] = b.startCell(ctx, name, i) }); err != nil {
			return nil, err
		}
		if err := step("the hosts of "+name, func(context.Context) { b.startHosts(cells[i]) }); err != nil {
			return nil, err
		}
	}
	out := make([]wire.Cell, len(cells))
	for i, c := range cells {
		if err := step("the capacity of "+c.Name, func(ctx context.Context) { b.waitPlaceable(ctx, c) }); err != nil {
			return nil, err
		}
		out[i] = c.Cell
	}
	return out, nil
}

func (b *builder) startCentral(context.Context) {
	b.central, b.config = testenv.Start(b.scheme)
	path := wire.CentralKubeconfig(b.Dir)
	succeed(writeKubeconfig(b.config, "central", path))

	// testenv runs no kube-controller-manager. A deleted Machine leaves its
	// instances and grants to the garbage collector.
	cmd := exec.Command(filepath.Join(b.Dir, wire.Bin, wire.KubeControllerManager), "--kubeconfig="+path,
		"--controllers=garbage-collector-controller,namespace-controller", "--leader-elect=false", "--secure-port=0")
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	succeed(cmd.Start())
	harness.DeferCleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})
}

func (b *builder) startControllers(ctx context.Context) {
	succeed(client.IgnoreAlreadyExists(b.central.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultProviderLeaseNamespace}})))
	testenv.CellClusterRole(ctx, b.central)
	testenv.CreateCellNamespaces(ctx, b.central, testenv.CellClusterRoleName)

	o := centralmanager.Options{}
	if b.fast() {
		o.AdvanceBackoff, o.MaxAdvanceBackoff, o.OfflineStopTimeout = 2*time.Second, 10*time.Second, 10*time.Second
		o.CellGrace, o.CellHealthDeadline = 4*time.Second, 10*time.Second
	}
	mgr, err := ctrl.NewManager(b.config, ctrl.Options{
		Scheme:  b.scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   centralmanager.CacheOptions(o),
	})
	succeed(err)
	succeed(centralmanager.Assemble(mgr, o))
	testenv.RunManager(mgr)

	testnetwork.Start(b.central, b.config, networkPlugin)
	testenv.CreateNetworkClass(ctx, b.central, wire.NetworkClass, networkPlugin, networkingv1alpha1.HostFencingRequired)
	b.storage = teststorage.StartProvider(ctx, b.central, b.config, volumePool)
	succeed(b.central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: wire.MachineClass},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
	}))
}

func (b *builder) startCell(ctx context.Context, name string, index int) *simulatedCell {
	c := &simulatedCell{Cell: wire.Cell{Name: name}, index: index}
	testenv.CreateCell(ctx, b.central, name, map[string]string{cellLabel: name}, c.address(0)+"/20")
	c.client, c.env = testenv.StartCellClient(b.scheme)
	succeed(writeKubeconfig(c.env.AdminConfig(), name, wire.CellKubeconfig(b.Dir, name)))

	bc := broker.Config{Cell: name, CentralConfig: testenv.ReconciledCellPrincipal(ctx, b.central, name)}
	if b.fast() {
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration, spec.LostHostQuarantine.Duration = 2*time.Second, 5*time.Second
		spec.MaxClockSkew.Duration = 500 * time.Millisecond
		testenv.SetCellConfiguration(ctx, c.client, spec)
		bc.HeartbeatDuration, bc.Health = 12*time.Second, broker.Cadence{Interval: 2 * time.Second}
	} else {
		bc.HeartbeatDuration = broker.DefaultHeartbeatDuration
		bc.Health = broker.Cadence{Interval: broker.DefaultHealthInterval, Jitter: broker.DefaultHealthJitter}
		bc.RegistrationInterval, bc.AttachInterval = broker.DefaultRegistrationInterval, broker.DefaultAttachInterval
	}
	harness.DeferCleanup(testenv.StartBroker(c.env, b.scheme, bc))
	harness.DeferCleanup(testenv.StartCellControllers(c.env, b.scheme))
	return c
}

// address is the storage address of the cell's host n, from 1. Each cell has a
// /20 of 10.0.0.0/8 as its host range, which is room for all the hosts and all
// the cells that sim.Options allows.
func (c *simulatedCell) address(n int) string {
	return fmt.Sprintf("10.%d.%d.%d", c.index>>4, c.index&0xf<<4|n>>8, n&0xff)
}

func (b *builder) startHosts(c *simulatedCell) {
	for i := range b.HostsPerCell {
		name := wire.HostName(c.Name, i+1)
		b.startHost(c, name, c.address(i+1))
		c.Hosts = append(c.Hosts, name)
	}
}

// startHost runs a computelet that reaches its fake runtime and plugins over
// sockets, as on a host, so that a real one can take a fake's place.
func (b *builder) startHost(c *simulatedCell, name, address string) {
	dir, plugins := filepath.Join(b.Dir, wire.Hosts, name), wire.PluginDir(b.SocketDir, name)
	succeed(os.MkdirAll(dir, 0o700))
	succeed(os.MkdirAll(plugins, 0o700))

	machines, network, volumes := fake.NewMachineRuntime(), fake.NewNetworkPlugin(), fake.NewVolumePlugin()
	network.Provider = networkPlugin
	volumes.Authority, volumes.CheckCredential = b.storage.Backend.Hosts, b.storage.Backend.CheckCredential
	runtimeEndpoint := "unix://" + wire.RuntimeSocket(b.SocketDir, name)
	serve(runtimeEndpoint, machines.Register)
	serve("unix://"+filepath.Join(plugins, wire.NetworkSocket), network.Register)
	serve("unix://"+filepath.Join(plugins, wire.VolumeSocket), volumes.Register)

	conn, err := socket.Dial(runtimeEndpoint)
	succeed(err)
	harness.DeferCleanup(conn.Close)
	journal := filepath.Join(dir, "journal")
	_, err = computelet.InitJournal(journal, "", "ectobase-sim", "boot-1")
	succeed(err)

	o := computelet.Options{
		HostName:         name,
		Resources:        corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(machinesPerHost, resource.DecimalSI), corev1.ResourceMemory: resource.MustParse("8Gi")},
		Config:           c.env.HostConfig(name, net.ParseIP(address)),
		MachineRuntime:   conn,
		PluginDir:        plugins,
		StorageAddresses: []string{address},
		HostLockFile:     filepath.Join(dir, "lock"),
		JournalDir:       journal,
	}
	if b.fast() {
		o.ResyncInterval, o.LeaseDuration, o.TerminatedGrace = time.Second, 8*time.Second, 2*time.Second
	}
	testenv.RunComputelet(o, nil)
}

// waitPlaceable waits until central places Machines on every host of c.
func (b *builder) waitPlaceable(ctx context.Context, c *simulatedCell) {
	gomega.Eventually(func() error {
		got := &computev1alpha1.ComputeCell{}
		if err := b.central.Get(ctx, client.ObjectKey{Name: c.Name}, got); err != nil {
			return err
		}
		if ok, reason := cell.Placeable(got); !ok {
			return fmt.Errorf("central places nothing on it: %s", reason)
		}
		for _, class := range got.Status.Classes {
			if class.Name == wire.MachineClass && class.Allocatable == int64(machinesPerHost*len(c.Hosts)) {
				return nil
			}
		}
		return fmt.Errorf("it reports capacity %+v for %d hosts", got.Status.Classes, len(c.Hosts))
	}).WithContext(ctx).WithTimeout(2 * stepTimeout).WithPolling(100 * time.Millisecond).Should(gomega.Succeed())
}

func serve(endpoint string, register func(*grpc.Server)) {
	lis, err := socket.Listen(endpoint)
	succeed(err)
	s := grpc.NewServer()
	register(s)
	go func() { _ = s.Serve(lis) }()
	harness.DeferCleanup(s.Stop)
}

func succeed(err error) {
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
}

func writeKubeconfig(cfg *rest.Config, name, path string) error {
	k := clientcmdapi.NewConfig()
	k.Clusters[name] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	k.AuthInfos[name] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken}
	k.Contexts[name] = &clientcmdapi.Context{Cluster: name, AuthInfo: name}
	k.CurrentContext = name
	return clientcmd.WriteToFile(*k, path)
}
