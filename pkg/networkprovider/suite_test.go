// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/networkprovider"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	ctx        = context.Background()
	central    client.Client
	centralCfg *rest.Config
	seq        atomic.Int32
)

func TestNetworkprovider(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "networkprovider suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central, centralCfg = testenv.Start(testenv.Scheme())
})

// backend is one spec's network backend: a fake NetworkRuntime behind a
// recording connection, the network plugin a networkprovider serves it as,
// and that plugin's hooks. Plugins are fresh per backend, so a networkprovider
// never sees another spec's grants.
type backend struct {
	plugin  string
	network *fake.NetworkRuntime
	calls   *recorder
	// raw reaches the fake without recording.
	raw   networkruntimev1alpha1.NetworkRuntimeClient
	hooks *testHooks
	// provider acts as the plugin's registered provider identity, once
	// start ran.
	provider client.Client
}

func newBackend() *backend {
	b := &backend{
		plugin:  fmt.Sprintf("net-%d", seq.Add(1)),
		network: fake.NewNetworkRuntime(),
		hooks:   &testHooks{live: true, topology: []metav1.LabelSelector{{MatchLabels: map[string]string{"zone": "a"}}}},
	}
	conn := fake.Serve(GinkgoT(), b.network.Register)
	b.calls = &recorder{ClientConnInterface: conn}
	b.raw = networkruntimev1alpha1.NewNetworkRuntimeClient(conn)
	return b
}

// start runs a networkprovider for b against central until the spec ends: a
// 1s resync, no leader election. mutate adjusts its options.
func (b *backend) start(mutate ...func(*networkprovider.Options)) { b.run(mutate...) }

// run is start, and returns what stops the networkprovider before the end.
func (b *backend) run(mutate ...func(*networkprovider.Options)) (stop func()) {
	opts := networkprovider.Options{
		Plugin:                b.plugin,
		Hooks:                 b.hooks,
		Config:                centralCfg,
		NetworkRuntime:        b.calls,
		ResyncInterval:        time.Second,
		DisableLeaderElection: true,
	}
	for _, m := range mutate {
		m(&opts)
	}
	// The provider runs as the plugin's registered identity (design §4.26).
	if opts.Config == centralCfg {
		opts.Config = testenv.RegisterNetworkPlugin(ctx, central, centralCfg, opts.Plugin, opts.Plugin)
		b.provider = testenv.ProviderClient(opts.Config, central.Scheme())
	}
	pctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(networkprovider.Run(pctx, opts)).To(Succeed())
	}()
	stop = func() {
		cancel()
		<-done
	}
	DeferCleanup(stop)
	return stop
}

// registration returns the UID of b's NetworkPlugin, registered now if it
// is not yet.
func (b *backend) registration() types.UID {
	p := &networkingv1alpha1.NetworkPlugin{}
	err := central.Get(ctx, client.ObjectKey{Name: b.plugin}, p)
	if apierrors.IsNotFound(err) {
		testenv.RegisterNetworkPlugin(ctx, central, centralCfg, b.plugin, b.plugin)
		err = central.Get(ctx, client.ObjectKey{Name: b.plugin}, p)
	}
	Expect(err).NotTo(HaveOccurred())
	return p.UID
}

// newReport creates, as central does, the report of plugin on a fresh host.
func newReport(plugin *networkingv1alpha1.NetworkPlugin) *runtimev1alpha1.HostProviderStatus {
	host := uuid.NewUUID()
	r := &runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, runtimev1alpha1.ProviderNetworkPlugin, plugin.UID),
			Labels: map[string]string{runtimev1alpha1.LabelProvider: plugin.Name, runtimev1alpha1.LabelCell: "pool-x"}},
		Spec: runtimev1alpha1.HostProviderStatusSpec{
			HostRef:     runtimev1alpha1.HostReference{Name: "h-" + string(host)[:8], UID: host, Generation: "x"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: plugin.Name, UID: plugin.UID},
			Addresses:   []string{"192.0.2.1"},
		},
	}
	Expect(central.Create(ctx, r)).To(Succeed())
	DeferCleanup(func() error { return client.IgnoreNotFound(central.Delete(ctx, r)) })
	return r
}

// subject is the ERI subject of Machine m-<machine>'s eth0.
func subject(machine string) *corev1alpha1.NetworkSubject {
	return &corev1alpha1.NetworkSubject{MachineId: "m-" + machine, Interface: "eth0"}
}

// newGrant creates, as the instance controller would, the NetworkAttachment
// <machine>.e<epoch>.eth0 of b's plugin for Machine m-<machine> in ns, in mode;
// placed sets its cellRef, as the machine scheduler would.
func (b *backend) newGrant(ns, machine string, epoch int64, mode runtimev1alpha1.GrantMode, placed bool) *runtimev1alpha1.NetworkAttachment {
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: fmt.Sprintf("%s.e%d.eth0", machine, epoch), Labels: map[string]string{
			runtimev1alpha1.LabelProvider:   b.plugin,
			runtimev1alpha1.LabelMachine:    machine,
			runtimev1alpha1.LabelMachineUID: "m-" + machine,
			runtimev1alpha1.LabelEpoch:      fmt.Sprint(epoch),
		}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: b.plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: b.plugin, UID: b.registration()}, InstanceName: fmt.Sprintf("%s.e%d", machine, epoch), Interface: "eth0",
			Epoch: epoch, Mode: mode,
		},
	}
	var cell *runtimev1alpha1.CellObjectReference
	if placed {
		cell = testenv.TestCell()
	}
	na.Spec.InstanceUID = testenv.EnsureInstance(ctx, central, ns, na.Spec.InstanceName, cell)
	na.Spec.CellRef = cell
	Expect(central.Create(ctx, na)).To(Succeed())
	return na
}

// bind applies na's binding at its epoch, and host-1 as the host the cell
// committed it to, as the broker reflects them.
func bind(na *runtimev1alpha1.NetworkAttachment, binding string) {
	obj := runtimeac.NetworkAttachment(na.Name, na.Namespace).WithUID(na.UID).
		WithStatus(runtimeac.NetworkAttachmentStatus().WithBinding(runtimeac.NetworkBinding().
			WithData([]byte(binding)...).WithEpoch(na.Spec.Epoch)).
			WithHostBinding(runtimeac.HostBinding().WithRevision(1).WithInstanceUID(na.Spec.InstanceUID).WithMachineEpoch(na.Spec.Epoch).
				WithHostRef(runtimeac.HostReference().WithName("host-1").WithUID("host-1-uid").WithGeneration("x"))))
	Expect(central.Status().Apply(ctx, obj, client.FieldOwner(broker.FieldManager), client.ForceOwnership)).To(Succeed())
}

// setMode switches na's mode, as the lifecycle controller's switch-over does.
func setMode(na *runtimev1alpha1.NetworkAttachment, mode runtimev1alpha1.GrantMode) {
	Eventually(func(g Gomega) {
		g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
		na.Spec.Mode = mode
		g.Expect(central.Update(ctx, na)).To(Succeed())
	}).Should(Succeed())
}

// newNamespace creates a namespace for one spec.
func newNamespace() string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "networkprovider-"}}
	Expect(central.Create(ctx, ns)).To(Succeed())
	DeferCleanup(central.Delete, ctx, ns)
	return ns.Name
}

// readyOf returns na's Ready condition, read now, at na's generation.
func readyOf(g Gomega, na *runtimev1alpha1.NetworkAttachment) *metav1.Condition {
	g.Expect(central.Get(ctx, client.ObjectKeyFromObject(na), na)).To(Succeed())
	c := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady)
	g.Expect(c).NotTo(BeNil())
	g.Expect(c.ObservedGeneration).To(Equal(na.Generation))
	return c
}

// testHooks are a provider's hooks: every grant is allowed the topology and
// liveMigration they hold, and prepared with the context "ctx:<uid>".
type testHooks struct {
	mu       sync.Mutex
	topology []metav1.LabelSelector
	live     bool
	prepared map[types.UID]int
	released []types.UID
}

func (h *testHooks) Constrain(_ context.Context, _ *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.topology, h.live, nil
}

func (h *testHooks) Prepare(_ context.Context, na *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.prepared == nil {
		h.prepared = map[types.UID]int{}
	}
	h.prepared[na.UID]++
	return []byte("ctx:" + string(na.UID)), nil
}

func (h *testHooks) Release(_ context.Context, na *runtimev1alpha1.NetworkAttachment) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.released = append(h.released, na.UID)
	return nil
}

// preparedCount is how often grant uid was prepared.
func (h *testHooks) preparedCount(uid types.UID) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.prepared[uid]
}

// releasedOnce reports whether grant uid was released exactly once.
func (h *testHooks) releasedOnce(uid types.UID) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.released {
		if r == uid {
			n++
		}
	}
	return n == 1
}

// recorder is a client connection that records every call but Identity's,
// and fails the methods it has a fault for without reaching the fake.
type recorder struct {
	grpc.ClientConnInterface

	mu     sync.Mutex
	calls  []call
	faults map[string]error
	// hung are the methods whose calls wait until unhung (or their
	// context ends), by the channel that releases them.
	hung map[string]chan struct{}
	// after fails the next call to a method once a call to another was made.
	after *afterFault
}

// afterFault fails the first call to method made after a call to trigger.
type afterFault struct {
	trigger, method string
	err             error
	armed           bool
}

// call is one recorded call.
type call struct {
	method  string
	request any
}

var identityMethods = "/" + identityv1alpha1.Identity_ServiceDesc.ServiceName + "/"

func (r *recorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	r.mu.Lock()
	err := r.faults[method]
	release := r.hung[method]
	if a := r.after; a != nil {
		switch {
		case method == a.trigger:
			a.armed = true
		case method == a.method && a.armed:
			err, r.after = a.err, nil
		}
	}
	if !strings.HasPrefix(method, identityMethods) {
		r.calls = append(r.calls, call{method: method, request: args})
	}
	r.mu.Unlock()
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	return r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// count is how many calls to method were made.
func (r *recorder) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.calls {
		if c.method == method {
			n++
		}
	}
	return n
}

// requests returns the requests of every call to method, in order.
func (r *recorder) requests(method string) []any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var reqs []any
	for _, c := range r.calls {
		if c.method == method {
			reqs = append(reqs, c.request)
		}
	}
	return reqs
}

// failWith makes every later call to method fail with err; nil lets them through again.
func (r *recorder) failWith(method string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.faults == nil {
		r.faults = map[string]error{}
	}
	if err == nil {
		delete(r.faults, method)
		return
	}
	r.faults[method] = err
}

// isNotFound reports whether err is the apiserver's NotFound.
func isNotFound(err error) bool { return apierrors.IsNotFound(err) }

// hang makes every later call to method wait until unhang.
func (r *recorder) hang(method string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hung == nil {
		r.hung = map[string]chan struct{}{}
	}
	if r.hung[method] == nil {
		r.hung[method] = make(chan struct{})
	}
}

// unhang releases the calls to method hang held, and lets later ones through.
func (r *recorder) unhang(method string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c := r.hung[method]; c != nil {
		close(c)
		delete(r.hung, method)
	}
}

// failAfter makes the first call to method made after a call to trigger
// fail with err, once.
func (r *recorder) failAfter(trigger, method string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.after = &afterFault{trigger: trigger, method: method, err: err}
}
