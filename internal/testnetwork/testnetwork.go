// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package testnetwork runs a network provider for controller test suites: a
// networkprovider serving one network plugin on a fake NetworkRuntime, with
// test hooks and knobs. Call Start from a Ginkgo BeforeSuite.
package testnetwork

import (
	"context"
	"regexp"
	"sync"
	"time"

	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"
)

// Network is the network provider Start runs.
type Network struct {
	// Plugin is the network plugin the networkprovider serves.
	Plugin string
	// Backend is the fake NetworkRuntime it drives.
	Backend *fake.NetworkRuntime
	// Provider acts as the plugin's registered provider identity, the one
	// the networkprovider runs as: a spec writes a provider fact (a Fence
	// entry) through it.
	Provider client.Client

	c     client.Client
	hooks *hooks
	run   func() (stop func())
	// stop stops the running networkprovider; nil while none runs.
	stop func()

	mu sync.Mutex
	// held are the Fences held unenforced, by name, each with the channel
	// releasing it.
	held map[client.ObjectKey]chan struct{}
	// waiting counts the Fence calls that wait on such a channel.
	waiting map[chan struct{}]int
	// fenced are the Fence calls the backend accepted, in order.
	fenced []*networkruntimev1alpha1.FenceRequest
	// stalled holds every AssessHosts call, deadline or not, until closed;
	// nil while they go through.
	stalled chan struct{}
}

// Start runs, against central at cfg until the suite ends, a networkprovider
// serving plugin on a fake NetworkRuntime: no leader election, a 1s resync.
// Its hooks allow every grant on any pool, held from two hosts unless
// DenyLiveMigration says otherwise, and prepare the context
// "<plugin>/<grant UID>". c reads the Machines HoldFence names.
//
// The networkprovider's finalizer holds every placed NetworkAttachment until
// it withdrew it, so a suite that deletes placed grants needs it running.
func Start(c client.Client, cfg *rest.Config, plugin string, setUp ...func(*fake.NetworkRuntime)) *Network {
	n := &Network{Plugin: plugin, Backend: fake.NewNetworkRuntime(), c: c, hooks: &hooks{plugin: plugin}, held: map[client.ObjectKey]chan struct{}{}, waiting: map[chan struct{}]int{}}
	for _, set := range setUp {
		set(n.Backend)
	}
	// The plugin is registered with its own provider identity, which the
	// networkprovider runs as (design §4.26).
	providerCfg := testenv.RegisterNetworkPlugin(context.Background(), c, cfg, plugin, plugin)
	n.Provider = testenv.ProviderClient(providerCfg, c.Scheme())
	conn := &holdingConn{ClientConnInterface: fake.Serve(ginkgo.GinkgoT(), n.Backend.Register), n: n}
	n.run = func() func() {
		p, err := networkprovider.New(networkprovider.Options{
			Plugin:                plugin,
			Hooks:                 n.hooks,
			Config:                providerCfg,
			NetworkRuntime:        conn,
			ResyncInterval:        time.Second,
			DisableLeaderElection: true,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		pctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(done)
			gomega.Expect(p.Start(pctx)).To(gomega.Succeed())
		}()
		return func() {
			cancel()
			<-done
		}
	}
	n.Restart()
	ginkgo.DeferCleanup(func() {
		n.mu.Lock()
		for key, release := range n.held {
			close(release)
			delete(n.held, key)
		}
		n.mu.Unlock()
		n.Stop()
	})
	return n
}

// Stop ends the networkprovider's process: nothing renews its Lease, and its
// reports turn stale. The backend stays.
func (n *Network) Stop() {
	if n.stop != nil {
		n.stop()
		n.stop = nil
	}
}

// Restart runs the networkprovider, unless it runs.
func (n *Network) Restart() {
	if n.stop == nil {
		n.stop = n.run()
	}
}

// DenyLiveMigration makes the provider constrain the grant named key as
// unable to be held from two hosts at once (status.liveMigration false), as
// a fabric without dual-hold would. Call it before the grant is created.
func (n *Network) DenyLiveMigration(key client.ObjectKey) {
	n.hooks.deny(key)
}

// HoldFence keeps the Fence named key unenforced: every Fence call for the
// interfaces of its Machine (the Fence's name is <machine>.e<epoch>) waits
// until ReleaseFence. Call it before the Fence is created.
func (n *Network) HoldFence(key client.ObjectKey) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.held[key]; !ok {
		n.held[key] = make(chan struct{})
	}
}

// ReleaseFence undoes HoldFence: the waiting Fence calls go through.
func (n *Network) ReleaseFence(key client.ObjectKey) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if release, ok := n.held[key]; ok {
		close(release)
		delete(n.held, key)
	}
}

// Holds reports whether a Fence call waits for ReleaseFence of the Fence named key.
func (n *Network) Holds(key client.ObjectKey) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.waiting[n.held[key]] > 0
}

// StallAssessments makes the backend's AssessHosts calls hang until
// ResumeAssessments, whatever their deadline: the networkprovider keeps
// running, and never learns that its assessments do not.
func (n *Network) StallAssessments() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stalled == nil {
		n.stalled = make(chan struct{})
	}
}

// ResumeAssessments undoes StallAssessments: the hanging call goes through.
func (n *Network) ResumeAssessments() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stalled != nil {
		close(n.stalled)
		n.stalled = nil
	}
}

// FencedHostAddresses returns, sorted, the host addresses the backend was
// given with the Fences of Machine machineUID's interface iface.
func (n *Network) FencedHostAddresses(machineUID types.UID, iface string) []string {
	return n.Backend.FencedHostAddresses(&corev1alpha1.NetworkSubject{MachineId: string(machineUID), Interface: iface})
}

// Fenced returns the Fence calls the backend accepted, in order.
func (n *Network) Fenced() []*networkruntimev1alpha1.FenceRequest {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]*networkruntimev1alpha1.FenceRequest, 0, len(n.fenced))
	for _, f := range n.fenced {
		out = append(out, proto.CloneOf(f))
	}
	return out
}

// fenceName parses a Fence's name: <machine>.e<epoch>.
var fenceName = regexp.MustCompile(`^(.+)\.e[0-9]+$`)

// holdFor returns the channel a Fence call for machine waits on, or nil
// when no held Fence names that Machine.
func (n *Network) holdFor(ctx context.Context, machine string) chan struct{} {
	n.mu.Lock()
	held := make(map[client.ObjectKey]chan struct{}, len(n.held))
	for k, v := range n.held {
		held[k] = v
	}
	n.mu.Unlock()
	for key, release := range held {
		m := fenceName.FindStringSubmatch(key.Name)
		if m == nil {
			continue
		}
		machineObj := &computev1alpha1.Machine{}
		if err := n.c.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: m[1]}, machineObj); err == nil && string(machineObj.UID) == machine {
			return release
		}
	}
	return nil
}

func (n *Network) wait(release chan struct{}, d int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.waiting[release] += d
}

// holdingConn makes the Fence calls of held Fences and stalled AssessHosts
// calls wait, and records the Fence calls the backend accepted.
type holdingConn struct {
	grpc.ClientConnInterface
	n *Network
}

func (h *holdingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	fence, ok := args.(*networkruntimev1alpha1.FenceRequest)
	if ok {
		if release := h.n.holdFor(ctx, fence.GetSubject().GetMachineId()); release != nil {
			h.n.wait(release, 1)
			select {
			case <-release:
				h.n.wait(release, -1)
			case <-ctx.Done():
				h.n.wait(release, -1)
				return ctx.Err()
			}
		}
	}
	if _, ok := args.(*networkruntimev1alpha1.AssessHostsRequest); ok {
		h.n.mu.Lock()
		stalled := h.n.stalled
		h.n.mu.Unlock()
		if stalled != nil {
			<-stalled
		}
	}
	if err := h.ClientConnInterface.Invoke(ctx, method, args, reply, opts...); err != nil {
		return err
	}
	if ok {
		h.n.mu.Lock()
		h.n.fenced = append(h.n.fenced, proto.CloneOf(fence))
		h.n.mu.Unlock()
	}
	return nil
}

// hooks are the test provider's: any pool, live migration unless denied.
type hooks struct {
	plugin string
	mu     sync.Mutex
	denied sets.Set[client.ObjectKey]
}

func (h *hooks) deny(key client.ObjectKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.denied == nil {
		h.denied = sets.New[client.ObjectKey]()
	}
	h.denied.Insert(key)
}

func (h *hooks) Constrain(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return nil, !h.denied.Has(client.ObjectKeyFromObject(na)), nil
}

func (h *hooks) Prepare(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return []byte(h.plugin + "/" + string(na.UID)), nil
}

func (h *hooks) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }
