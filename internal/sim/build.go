// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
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
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	golden "github.com/ectobase/ectobase/deploy/helm/testdata"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/celljoin"
	"github.com/ectobase/ectobase/internal/controllers/cell"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/testnetwork"
	"github.com/ectobase/ectobase/internal/teststorage"
)

const (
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

	scheme        *runtime.Scheme
	env           *environment
	central       client.Client
	config        *rest.Config
	network, flat *testnetwork.Network
	storage       *teststorage.Storage
	// ephemeral has the local ephemeral disks.
	ephemeral *teststorage.Storage
	// migrations carries the live migrations between the hosts.
	migrations *fake.MigrationLink
	// prepared has what the targets among them know the other hosts by.
	prepared *preparedTrust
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
	// newCA is the CA beside env.CA that addCA made.
	newCA *testenv.CA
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
		var err error
		if cells[i], err = b.startWhole(i, step); err != nil {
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

// startWhole starts the cell of this index, with its hosts.
func (b *builder) startWhole(index int, step func(string, func(context.Context)) error) (c *simulatedCell, err error) {
	name := wire.CellName(index + 1)
	if err := step(name, func(ctx context.Context) { c = b.startCell(ctx, name, index) }); err != nil {
		return nil, err
	}
	return c, step("the hosts of "+name, func(context.Context) { b.startHosts(c) })
}

// addCell starts one more cell while the others run. Central places Machines on it once
// it is Trusted, which can need the caller: a host may keep its CAs.
func (b *builder) addCell(ctx context.Context) wire.Cell {
	c, _ := b.startWhole(b.Cells, func(_ string, f func(context.Context)) error { f(ctx); return nil })
	b.Cells++
	return c.Cell
}

// findCells has the simulated providers find the cells in central and serve them directly,
// as delegation needs it: a cell recovers and moves its delegated Machines also while
// central is away.
func (b *builder) findCells(ctx context.Context) {
	find := func(name, enforcer string) *testenv.ProviderCells {
		return testenv.NewProviderCells(ctx, b.central, name, enforcer)
	}
	b.network.FindCells(find(wire.NetworkPlugin, wire.NetworkPlugin))
	b.flat.FindCells(find(wire.FlatNetworkPlugin, wire.FlatNetworkPlugin))
	b.storage.FindCells(find(wire.VolumePool, runtimev1alpha1.VolumePoolEnforcer(wire.VolumePool)))
	b.ephemeral.FindCells(find(wire.LocalEphemeralVolumePool, runtimev1alpha1.VolumePoolEnforcer(wire.LocalEphemeralVolumePool)))
}

func (b *builder) startControllers(ctx context.Context) {
	succeed(client.IgnoreAlreadyExists(b.central.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultProviderLeaseNamespace}})))
	testenv.CellClusterRole(ctx, b.central)
	testenv.CreateCellNamespaces(ctx, b.central, testenv.CellClusterRoleName)

	b.env.central.startControllers()

	b.migrations, b.signing = fake.NewMigrationLink(), fake.NewCellCAs()
	b.prepared = &preparedTrust{sides: map[string]side{}}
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
	b.ephemeral = teststorage.StartLocalEphemeral(ctx, b.central, b.config, wire.LocalEphemeralVolumeClass, wire.LocalEphemeralVolumePool)
	b.env.providers[wire.LocalEphemeralVolumePool], b.env.backends[wire.LocalEphemeralVolumePool] = b.ephemeral, b.ephemeral.Backend
	b.findCells(ctx)
	b.chartRights(ctx)
	b.withdrawRights(ctx)
	for _, n := range b.Networks {
		b.showCells(ctx, n)
	}
	succeed(b.central.Create(ctx, &computev1alpha1.MachineClass{
		ObjectMeta: metav1.ObjectMeta{Name: wire.MachineClass},
		Spec: computev1alpha1.MachineClassSpec{Resources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")}},
	}))
}

// showCells gives the caller's provider of n what it needs to find the cells and serve them:
// its certificate, and the ConfigMap of the cells that it knows.
func (b *builder) showCells(ctx context.Context, n wire.Network) {
	dir := wire.ProviderCells(b.Dir, n.Plugin)
	succeed(os.Mkdir(dir, 0o700))
	testenv.ProviderCellsIn(ctx, b.central, n.Plugin, n.Plugin, dir)
	meta := metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: wire.ProviderKnownCells(n.Plugin)}
	succeed(b.central.Create(ctx, &rbacv1.Role{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{meta.Name}, Verbs: []string{"get", "update"}}}}))
	succeed(b.central.Create(ctx, &rbacv1.RoleBinding{ObjectMeta: meta, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: meta.Name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: runtimev1alpha1.ProviderNamespace, Name: n.ServiceAccount}}}))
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
	cc := testenv.CreateCell(ctx, b.central, name, map[string]string{wire.CellLabel: name}, c.hostRange())
	c.uid = cc.UID
	c.client, c.env = testenv.StartCellClient(b.scheme)
	succeed(writeKubeconfig(c.env.AdminConfig(), name, wire.CellKubeconfig(b.Dir, name)))

	link := &testenv.Link{}
	b.env.links[name], b.env.simulated[name] = link, c
	bc := broker.Config{Cell: name, Credential: b.join(ctx, cc, link)}
	if b.fast() {
		spec := testenv.DefaultCellConfiguration()
		spec.HostGracePeriod.Duration = 2 * time.Second
		spec.MaxClockSkew.Duration = 500 * time.Millisecond
		testenv.SetCellConfiguration(ctx, c.client, spec)
		bc.HeartbeatDuration, bc.ContactDuration, bc.Health = 12*time.Second, 6*time.Second, broker.Cadence{Interval: 2 * time.Second}
		bc.TrustPatience = 30 * time.Second
	} else {
		bc.HeartbeatDuration, bc.ContactDuration = broker.DefaultHeartbeatDuration, broker.DefaultContactDuration
		bc.Health = broker.Cadence{Interval: broker.DefaultHealthInterval, Jitter: broker.DefaultHealthJitter}
		bc.RegistrationInterval, bc.AttachInterval = broker.DefaultRegistrationInterval, broker.DefaultAttachInterval
		bc.TrustInterval = broker.DefaultTrustInterval
	}
	harness.DeferCleanup(testenv.StartBroker(c.env, b.scheme, bc))
	harness.DeferCleanup(testenv.StartCellControllers(c.env, b.scheme))
	return c
}

// join lets the cell cc join central as in a deployment: with a join token its broker
// asks for a certificate, central's controller manager approves it, and
// kube-controller-manager signs it. The kubeconfig of the cell's own rights always has
// the newest one.
func (b *builder) join(ctx context.Context, cc *computev1alpha1.ComputeCell, link *testenv.Link) *celljoin.Credential {
	secrets := &testenv.CellSecrets{Updated: func(s *corev1.Secret) {
		cfg := rest.AnonymousClientConfig(b.config)
		cfg.CertData, cfg.KeyData = s.Data[corev1.TLSCertKey], s.Data[corev1.TLSPrivateKeyKey]
		if err := writeKubeconfig(cfg, cc.Name, wire.PrincipalKubeconfig(b.Dir, cc.Name)); err != nil {
			b.log.Error(err, "writing the kubeconfig of the cell's certificate", "cell", cc.Name)
		}
	}}
	secrets.Apply(testenv.JoinSecret(ctx, b.central, b.config, cc))
	credential, err := celljoin.Load(ctx, celljoin.Options{Secrets: secrets, Cell: cc.Name, Dial: link.Dial, Wrap: link.Wrap})
	succeed(err)
	return credential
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
