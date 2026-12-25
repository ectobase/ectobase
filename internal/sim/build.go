// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	golden "github.com/ectobase/ectobase/deploy/helm/testdata"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/credagent"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
	"github.com/ectobase/ectobase/pkg/providercell"
)

const (
	// machinesPerHost of MachineClass fit on a host.
	machinesPerHost = 4

	// principalTokenLifetime is that of a deployment (cell.central.tokenLifetime).
	principalTokenLifetime = 10 * time.Minute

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

	scheme        *runtime.Scheme
	env           *environment
	central       client.Client
	config        *rest.Config
	network, flat *testnetwork.Network
	storage       *teststorage.Storage
	// migrations carries the live migrations between the hosts.
	migrations *fake.MigrationLink
	// signing has the CAs of the cells, whose hosts tell the storage backend that
	// they let go of a volume.
	signing *fake.CellCAs
}

type simulatedCell struct {
	wire.Cell
	uid    types.UID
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
	if err := step("the providers in the cells", func(context.Context) { b.serveCells(cells) }); err != nil {
		return nil, err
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

func (b *builder) startControllers(ctx context.Context) {
	succeed(client.IgnoreAlreadyExists(b.central.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultProviderLeaseNamespace}})))
	testenv.CellClusterRole(ctx, b.central)
	testenv.CreateCellNamespaces(ctx, b.central, testenv.CellClusterRoleName)

	b.env.central.startControllers()

	b.migrations, b.signing = fake.NewMigrationLink(), fake.NewCellCAs()
	b.network = testnetwork.Start(b.central, b.config, wire.NetworkPlugin)
	b.env.providers[wire.NetworkPlugin], b.env.backends[wire.NetworkPlugin] = b.network, b.network.Backend
	testenv.CreateNetworkClass(ctx, b.central, wire.NetworkClass, wire.NetworkPlugin, networkingv1alpha1.HostFencingRequired)
	b.flat = testnetwork.Start(b.central, b.config, wire.FlatNetworkPlugin, func(f *fake.NetworkRuntime) { f.SetCapability(capability.SubjectFencing, "") })
	b.env.providers[wire.FlatNetworkPlugin], b.env.backends[wire.FlatNetworkPlugin] = b.flat, b.flat.Backend
	testenv.CreateNetworkClass(ctx, b.central, wire.FlatNetworkClass, wire.FlatNetworkPlugin, networkingv1alpha1.HostFencingNotRequired)
	for _, n := range b.Networks {
		config := testenv.RegisterNetworkPlugin(ctx, b.central, b.config, n.Plugin, n.ServiceAccount)
		succeed(writeKubeconfig(config, n.Plugin, wire.ProviderKubeconfig(b.Dir, n.Plugin)))
		b.env.external[n.Plugin] = true
	}
	b.storage = teststorage.StartProvider(ctx, b.central, b.config, wire.VolumePool, func(f *fake.VolumeRuntime) { f.NeedStatements(b.signing.Roots) })
	b.env.providers[wire.VolumePool], b.env.backends[wire.VolumePool] = b.storage, b.storage.Backend
	b.chartRights(ctx)
	b.withdrawRights(ctx)
	succeed(b.central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: wire.MachineClass},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
	}))
}

// chartRights installs central's side of the providers as the chart does: the ClusterRoles
// that a provider's own chart binds, and the rule for who creates a provider Lease.
func (b *builder) chartRights(ctx context.Context) {
	docs := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(golden.Central), 4096)
	installed := 0
	for {
		u := &unstructured.Unstructured{}
		err := docs.Decode(&u.Object)
		if errors.Is(err, io.EOF) {
			break
		}
		succeed(err)
		// testenv has made the namespace.
		if u.GetLabels()["app.kubernetes.io/component"] != "providers" || u.GetKind() == "Namespace" {
			continue
		}
		succeed(b.central.Create(ctx, u))
		installed++
	}
	if installed == 0 {
		succeed(errors.New("the chart has no rights for providers"))
	}
}

// withdrawRights leaves an administrator's rights, which testenv gives to every provider,
// to the simulated ones. The caller's has what the caller gives it, as from its chart.
func (b *builder) withdrawRights(ctx context.Context) {
	accounts := &corev1.ServiceAccountList{}
	succeed(b.central.List(ctx, accounts, client.InNamespace(runtimev1alpha1.ProviderNamespace)))
	binding := &rbacv1.ClusterRoleBinding{}
	succeed(b.central.Get(ctx, client.ObjectKey{Name: testenv.ProviderRoleBinding}, binding))
	binding.Subjects = nil
	for _, a := range accounts.Items {
		if !slices.ContainsFunc(b.Networks, func(n wire.Network) bool { return n.ServiceAccount == a.Name }) {
			binding.Subjects = append(binding.Subjects, rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Namespace: a.Namespace, Name: a.Name})
		}
	}
	succeed(b.central.Update(ctx, binding))
}

// simulatedPlugins are the network plugins, beside wire.NetworkPlugin, that each host simulates.
func (b *builder) simulatedPlugins() []wire.Network {
	plugins := []wire.Network{{Plugin: wire.FlatNetworkPlugin}}
	for _, n := range b.Networks {
		if n.SimulatedHostPlugin {
			plugins = append(plugins, n)
		}
	}
	return plugins
}

func (b *builder) startCell(ctx context.Context, name string, index int) *simulatedCell {
	c := &simulatedCell{Cell: wire.Cell{Name: name}, index: index}
	c.uid = testenv.CreateCell(ctx, b.central, name, map[string]string{wire.CellLabel: name}, c.hostRange()).UID
	c.client, c.env = testenv.StartCellClient(b.scheme)
	succeed(writeKubeconfig(c.env.AdminConfig(), name, wire.CellKubeconfig(b.Dir, name)))

	link := &testenv.Link{}
	b.env.links[name] = link
	bc := broker.Config{Cell: name, CredentialToken: wire.PrincipalToken(b.Dir, name)}
	bc.CentralConfig = b.keepPrincipal(ctx, name, bc.CredentialToken, link)
	succeed(writeKubeconfig(bc.CentralConfig, name, wire.PrincipalKubeconfig(b.Dir, name)))
	bc.CentralConfig.Wrap(link.Wrap)
	bc.CentralConfig.Dial = link.Dial
	if b.fast() {
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration = 2 * time.Second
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

// keepPrincipal returns the config of cell's broker for central. Its token is in the
// file path, and a credential agent renews it there, as in a deployment: over the
// cell's link, and with the agent's own rights.
func (b *builder) keepPrincipal(ctx context.Context, cell, path string, link *testenv.Link) *rest.Config {
	cfg := testenv.ReconciledCellPrincipal(ctx, b.central, cell)
	cfg.BearerToken, cfg.BearerTokenFile = "", path

	bootstrap := rest.CopyConfig(b.config)
	bootstrap.Impersonate.UserName = serviceaccount.MakeUsername(computev1alpha1.CellAgentNamespace, cell)
	bootstrap.Wrap(link.Wrap)
	agent := &credagent.Agent{
		Bootstrap: func() (*rest.Config, error) { return bootstrap, nil },
		Namespace: computev1alpha1.CellNamespace, ServiceAccount: cell, Lifetime: principalTokenLifetime, Path: path,
	}
	succeed(os.MkdirAll(filepath.Dir(path), 0o700))
	// The agent's Role may be the last that central makes for the cell.
	gomega.Eventually(agent.RefreshOnce).WithContext(ctx).Should(gomega.Succeed())
	run, cancel := context.WithCancel(ctrl.LoggerInto(context.Background(), b.log.WithValues("credentialAgent", cell)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = agent.Run(run) // It ends only with run.
	}()
	harness.DeferCleanup(func() { cancel(); <-done })
	return cfg
}

// serveCells has both providers serve the cells directly, as delegation needs it: a
// cell recovers and moves its delegated Machines also while central is away.
func (b *builder) serveCells(cells []*simulatedCell) {
	served := func(enforcer string) (out []providercell.Cell) {
		for _, c := range cells {
			out = append(out, providercell.Cell{Name: c.Name, UID: c.uid, Config: c.env.ProviderConfig(enforcer),
				HostRanges: []netip.Prefix{netip.MustParsePrefix(c.hostRange())}})
		}
		return out
	}
	b.network.ServeCells(served(wire.NetworkPlugin)...)
	b.flat.ServeCells(served(wire.FlatNetworkPlugin)...)
	b.storage.ServeCells(served(runtimev1alpha1.VolumePoolEnforcer(wire.VolumePool))...)
}

// hostRange has the storage addresses of the cell's hosts: a /20 of 10.0.0.0/8,
// which is room for all the hosts and all the cells that sim.Options allows.
func (c *simulatedCell) hostRange() string { return c.address(0) + "/20" }

// address is the storage address of the cell's host n, from 1.
func (c *simulatedCell) address(n int) string {
	return fmt.Sprintf("10.%d.%d.%d", c.index>>4, c.index&0xf<<4|n>>8, n&0xff)
}

func (b *builder) startHosts(c *simulatedCell) {
	for i := range b.HostsPerCell {
		name := wire.HostName(c.Name, i+1)
		b.env.hosts[name] = b.startHost(c, name, c.address(i+1))
		c.Hosts = append(c.Hosts, name)
	}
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

func succeed(err error) {
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
}

func writeKubeconfig(cfg *rest.Config, name, path string) error {
	k := clientcmdapi.NewConfig()
	k.Clusters[name] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	k.AuthInfos[name] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken, TokenFile: cfg.BearerTokenFile}
	k.Contexts[name] = &clientcmdapi.Context{Cluster: name, AuthInfo: name}
	k.CurrentContext = name
	return clientcmd.WriteToFile(*k, path)
}
