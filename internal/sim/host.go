// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// host is a simulated host: a computelet that reaches its fake runtime and
// plugins over sockets, as on a real one, so that a real one can take a
// fake's place. environment.mu guards it.
type host struct {
	name string
	cell client.Client
	// newVolumes is a volume plugin that knows the storage backend.
	newVolumes func() *fake.VolumePlugin
	options    computelet.Options
	socketDir  string

	machines    *fake.MachineRuntime
	runs        *runs
	stopServers []func()
	run         *computeletRun
}

func (b *builder) startHost(c *simulatedCell, name, address string) *host {
	dir := filepath.Join(b.Dir, wire.Hosts, name)
	succeed(os.MkdirAll(dir, 0o700))
	succeed(os.MkdirAll(wire.PluginDir(b.SocketDir, name), 0o700))
	journal := filepath.Join(dir, "journal")
	_, err := computelet.InitJournal(journal, "", "ectobase-sim", "boot-1")
	succeed(err)

	h := &host{name: name, cell: c.client, socketDir: b.SocketDir,
		newVolumes: func() *fake.VolumePlugin {
			p := fake.NewVolumePlugin()
			p.Authority, p.CheckCredential = b.storage.Backend.Hosts, b.storage.Backend.CheckCredential
			return p
		},
		options: computelet.Options{
			HostName:         name,
			Resources:        corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(machinesPerHost, resource.DecimalSI), corev1.ResourceMemory: resource.MustParse("8Gi")},
			Config:           c.env.HostConfig(name, net.ParseIP(address)),
			PluginDir:        wire.PluginDir(b.SocketDir, name),
			StorageAddresses: []string{address},
			HostLockFile:     filepath.Join(dir, "lock"),
			JournalDir:       journal,
		},
	}
	if b.fast() {
		h.options.ResyncInterval, h.options.LeaseDuration, h.options.TerminatedGrace = time.Second, 8*time.Second, 2*time.Second
	}
	h.boot()
	harness.DeferCleanup(h.shutDown)
	h.start()
	harness.DeferCleanup(h.kill)
	return h
}

// boot starts the fakes with nothing in them, in a boot of its own. The network plugin keeps its
// node: a host that answered another binding after a reboot would make central
// recover its Machines.
func (h *host) boot() {
	h.options.BootID = string(uuid.NewUUID())
	h.machines, h.runs = fake.NewMachineRuntime(), &runs{}
	network := fake.NewNetworkPlugin()
	network.Provider, network.Node = networkPlugin, h.name
	plugins := wire.PluginDir(h.socketDir, h.name)
	h.stopServers = []func(){
		serve(wire.RuntimeSocket(h.socketDir, h.name), h.machines.Register, grpc.UnaryInterceptor(h.runs.see)),
		serve(filepath.Join(plugins, wire.NetworkSocket), network.Register),
		serve(filepath.Join(plugins, wire.VolumeSocket), h.newVolumes().Register),
	}
}

func (h *host) shutDown() {
	for _, stop := range h.stopServers {
		stop()
	}
	h.stopServers = nil
}

// runs are the machines that a host's runtime was asked to run since the host's last
// boot, in order, whatever it answered: what is not among them ran at no time.
type runs struct {
	mu  sync.Mutex
	all []wire.Run
}

func (r *runs) see(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	var ref *machinev1alpha1.MachineRef
	switch req := req.(type) {
	case *machinev1alpha1.CreateMachineRequest:
		ref = req.GetRef()
	case *machinev1alpha1.PrepareMigrationRequest:
		ref = req.GetRef()
	case *machinev1alpha1.UpdatePowerRequest:
		if req.GetPower() == machinev1alpha1.Power_POWER_ON {
			ref = req.GetRef()
		}
	}
	if ref != nil {
		r.mu.Lock()
		r.all = append(r.all, wire.Run{Machine: ref.GetMachineId(), Epoch: ref.GetEpoch()})
		r.mu.Unlock()
	}
	return next(ctx, req)
}

func (r *runs) list() []wire.Run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.all)
}

func serve(path string, register func(*grpc.Server), options ...grpc.ServerOption) (stop func()) {
	lis, err := socket.Listen("unix://" + path)
	succeed(err)
	s := grpc.NewServer(options...)
	register(s)
	go func() { _ = s.Serve(lis) }()
	return s.Stop
}

// computeletRun is a computelet's process, from a start to a kill or a crash. A
// computelet whose host was declared lost ends its session; its supervisor
// starts another one once an operator took the loss back.
type computeletRun struct {
	options computelet.Options
	faults  *testenv.JournalFaults
	stop    context.CancelFunc
	done    chan struct{}
	// armed: crashAt was called.
	armed bool

	mu         sync.Mutex
	computelet *testenv.Computelet
	// paused: its requests are held.
	paused bool
}

func (h *host) supervise(ctx context.Context, r *computeletRun) {
	defer close(r.done)
	defer harness.GinkgoRecover()
	for {
		c := r.current()
		<-c.Exited()
		if c.Killed() || ctx.Err() != nil {
			return
		}
		if err := c.Err(); !errors.Is(err, computelet.ErrHostLost) {
			succeed(fmt.Errorf("the computelet of %s ended by itself: %w", h.name, err))
		}
		if h.returned(ctx) != nil {
			return
		}
		r.restart(ctx)
	}
}

func (r *computeletRun) restart(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	r.computelet = testenv.RunComputelet(r.options, r.faults)
	if r.paused {
		r.computelet.Pause()
	}
}

func (r *computeletRun) current() *testenv.Computelet {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.computelet
}

// pause holds the requests of the computelet, or lets them go.
func (r *computeletRun) pause(on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.paused = on
	if on {
		r.computelet.Pause()
	} else {
		r.computelet.Resume()
	}
}

// running reports whether the host's computelet was started and has neither
// been killed nor crashed.
func (h *host) running() bool { return h.run != nil && !h.run.current().Killed() }

// start starts the computelet, unless it runs.
func (h *host) start() {
	if h.running() {
		return
	}
	h.kill()
	conn, err := socket.Dial("unix://" + wire.RuntimeSocket(h.socketDir, h.name))
	succeed(err)
	ctx, cancel := context.WithCancel(context.Background())
	r := &computeletRun{options: h.options, faults: &testenv.JournalFaults{}, done: make(chan struct{})}
	r.stop = func() { cancel(); r.current().Kill(); <-r.done; _ = conn.Close() }
	r.options.MachineRuntime = conn
	r.computelet = testenv.RunComputelet(r.options, r.faults)
	h.run = r
	go h.supervise(ctx, r)
}

// kill ends the computelet as a crash does: no request leaves it any more.
// The machines stay, as on a host that lost its network.
func (h *host) kill() {
	if h.run != nil {
		h.run.stop()
		h.run = nil
	}
}

// returned waits until an operator took back that the host is lost: until
// then the cell refuses its computelet.
func (h *host) returned(ctx context.Context) error {
	for {
		lease := &coordinationv1.Lease{}
		err := h.cell.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.name}, lease)
		if apierrors.IsNotFound(err) || err == nil && lease.Annotations[runtimev1alpha1.AnnotationLost] == "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func droppable(method string) error {
	if !slices.Contains(fake.DroppableAnswers, method) {
		return fmt.Errorf("the answers of %q cannot be lost, only those of %s", method, strings.Join(fake.DroppableAnswers, ", "))
	}
	return nil
}

// crashAt makes the computelet crash the next time its journal reaches
// point, whatever the call.
func (r *computeletRun) crashAt(point string) {
	r.faults.CrashAt(point, "", "")
	r.armed = true
}

// crash is closed once the crash of crashAt came, nil without one.
func (r *computeletRun) crash() <-chan struct{} {
	if !r.armed {
		return nil
	}
	return r.done
}
