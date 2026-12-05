// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/poollet"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const testPool = "pool-a"

var (
	pool    client.Client
	poolCfg *rest.Config
	hostSeq atomic.Int32
)

func TestPoollet(t *testing.T) {
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultEventuallyTimeout(20 * time.Second)
	RegisterFailHandler(Fail)
	RunSpecs(t, "poollet suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	pool, poolCfg = testenv.StartPool(testenv.Scheme())
	Expect(pool.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.DefaultHostLeaseNamespace}})).To(Succeed())
})

func resources(cpu, mem string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}
}

// fakeHost is one fake ERI host for one spec: a MachineRuntime and a
// NetworkNode, each served in memory. Hosts, and the Leases named after them,
// are cluster-wide, so every fake host gets a fresh name.
type fakeHost struct {
	name     string
	machines *fake.MachineRuntime
	network  *fake.NetworkNode
	// calls records every ERI call the poollet makes but Identity's, in order,
	// across both endpoints.
	calls *callLog
	// machineConn and networkConn record calls; rawMachines does not.
	machineConn, networkConn grpc.ClientConnInterface
	rawMachines              machinev1alpha1.MachineRuntimeClient
}

// newFakeHost serves a fresh fake host until the spec ends. mutate adjusts
// the fakes before they serve.
func newFakeHost(mutate ...func(*fakeHost)) *fakeHost {
	h := &fakeHost{
		name:     fmt.Sprintf("host-%d", hostSeq.Add(1)),
		machines: fake.NewMachineRuntime(),
		network:  fake.NewNetworkNode(),
		calls:    &callLog{},
	}
	for _, m := range mutate {
		m(h)
	}
	machines := fake.Serve(GinkgoT(), h.machines.Register)
	h.machineConn = &recorder{ClientConnInterface: machines, log: h.calls}
	h.networkConn = &recorder{ClientConnInterface: fake.Serve(GinkgoT(), h.network.Register), log: h.calls}
	h.rawMachines = machinev1alpha1.NewMachineRuntimeClient(machines)
	return h
}

// start runs a poollet for h against the pool cluster until the spec ends.
// The returned stop cancels it and waits for it to exit.
func (h *fakeHost) start() (stop func()) {
	p, err := poollet.New(poollet.Options{
		HostName:       h.name,
		Pool:           testPool,
		Resources:      resources("4", "8Gi"),
		Labels:         map[string]string{"zone": "a"},
		Config:         poolCfg,
		MachineRuntime: h.machineConn,
		NetworkNode:    h.networkConn,
		ResyncInterval: time.Second,
		LeaseDuration:  4 * time.Second,
	})
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(p.Start(ctx)).To(Succeed())
	}()
	stop = func() {
		cancel()
		<-done
	}
	DeferCleanup(stop)
	return stop
}

// machineCount is how many machines the fake MachineRuntime holds.
func (h *fakeHost) machineCount() int { //nolint:unused // used by the instance specs (Task 11)
	resp, err := h.rawMachines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	Expect(err).NotTo(HaveOccurred())
	return len(resp.GetMachines())
}

type call struct {
	Method  string
	Request proto.Message
}

type callLog struct {
	mu    sync.Mutex
	calls []call
}

func (l *callLog) add(c call) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, c)
}

func (l *callLog) all() []call { //nolint:unused // used by the instance specs (Task 11)
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// methods returns the methods called, in order.
func (l *callLog) methods() []string { //nolint:unused // used by the instance specs (Task 11)
	var methods []string
	for _, c := range l.all() {
		methods = append(methods, c.Method)
	}
	return methods
}

// last returns the request of the last call to method, or nil.
func (l *callLog) last(method string) proto.Message { //nolint:unused // used by the instance specs (Task 11)
	calls := l.all()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == method {
			return calls[i].Request
		}
	}
	return nil
}

// recorder is a client connection that records every call but Identity's.
type recorder struct {
	grpc.ClientConnInterface
	log *callLog
}

var identityMethods = "/" + identityv1alpha1.Identity_ServiceDesc.ServiceName + "/"

func (r *recorder) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if msg, ok := args.(proto.Message); ok && !strings.HasPrefix(method, identityMethods) {
		r.log.add(call{Method: method, Request: proto.Clone(msg)})
	}
	return r.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}
