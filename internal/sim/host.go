// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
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
	name       string
	cell       client.Client
	options    computelet.Options
	socketDir  string
	migrations *fake.MigrationLink

	machines *fake.MachineRuntime
	network  *fake.NetworkPlugin
	// more are the plugins of other networks.
	more    []*fake.NetworkPlugin
	volumes *fake.VolumePlugin
	// ephemeral makes the local ephemeral disks.
	ephemeral *fake.VolumePlugin
	runs      *runs
	// late is how long the volume plugin takes to begin to let go of a volume.
	late atomic.Int64
	// transfers is how the live migrations that begin here go (wire.TransfersGoOn), a
	// string.
	transfers   atomic.Value
	stopServers []func()
	trust       *hostTrust
	run         *computeletRun
	// link has the computelet's connections to the cell.
	link *testenv.Link
}

func (b *builder) startHost(c *simulatedCell, name, address string) *host {
	dir := filepath.Join(b.Dir, wire.Hosts, name)
	succeed(os.MkdirAll(dir, 0o700))
	succeed(os.MkdirAll(wire.PluginDir(b.SocketDir, name), 0o700))
	journal := filepath.Join(dir, "journal")
	_, err := computelet.InitJournal(journal, "", "ectobase-sim", "boot-1")
	succeed(err)

	config := c.env.HostConfig(name, net.ParseIP(address))
	succeed(writeKubeconfig(config, name, wire.HostKubeconfig(b.Dir, name)))

	link := &testenv.Link{}
	config.Dial = link.Dial
	h := &host{name: name, link: link, cell: c.client, socketDir: b.SocketDir, migrations: b.migrations,
		trust:   &hostTrust{cell: c.env.TrustBundle, ca: c.env.CA.PEM, all: b.prepared},
		network: fake.NewNetworkPlugin(), volumes: fake.NewVolumePlugin(), ephemeral: fake.NewLocalEphemeralPlugin(),
		options: computelet.Options{
			HostName:         name,
			Resources:        corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(machinesPerHost, resource.DecimalSI), corev1.ResourceMemory: resource.MustParse("8Gi")},
			Config:           config,
			PluginDir:        wire.PluginDir(b.SocketDir, name),
			StorageAddresses: []string{address},
			HostLockFile:     filepath.Join(dir, "lock"),
			JournalDir:       journal,
		},
	}
	if b.fast() {
		h.options.ResyncInterval, h.options.LeaseDuration, h.options.TerminatedGrace = time.Second, 8*time.Second, 2*time.Second
	}
	h.network.Provider, h.network.Node = wire.NetworkPlugin, name
	for _, simulated := range b.simulatedPlugins() {
		n := fake.NewNetworkPlugin()
		n.Provider, n.Node = simulated.Plugin, name
		maps.Copy(n.Capabilities, simulated.Capabilities)
		h.more = append(h.more, n)
	}
	backend := b.storage.Backend
	h.volumes.Authority, h.volumes.CheckCredential = backend.Hosts, backend.CheckCredential
	h.volumes.Backend, h.volumes.Signer = backend, b.signing.Signer(string(c.uid), name)
	h.ephemeral.Authority, h.ephemeral.CheckCredential = b.ephemeral.Backend.Hosts, b.ephemeral.Backend.CheckCredential
	h.boot()
	harness.DeferCleanup(h.shutDown)
	h.start()
	harness.DeferCleanup(h.kill)
	return h
}

// boot starts the host's runtime, without a machine, and serves its plugins.
func (h *host) boot() {
	h.options.BootID = string(uuid.NewUUID())
	h.machines, h.runs = fake.NewMachineRuntime(), &runs{}
	h.machines.Link(h.migrations)
	h.machines.MigrationHook = func(*machinev1alpha1.MachineRef, string) fake.MigrationOutcome {
		if h.transfers.Load() == wire.TransfersGoOn {
			return fake.MigrationNeverFinishes
		}
		return fake.MigrationSucceeds
	}
	h.volumes.SetBoot(h.options.BootID)
	h.ephemeral.SetBoot(h.options.BootID)
	plugins := wire.PluginDir(h.socketDir, h.name)
	h.stopServers = []func(){
		serve(wire.RuntimeSocket(h.socketDir, h.name), h.machines.Register, grpc.ChainUnaryInterceptor(h.runs.see, h.trust.handshake, h.unanswered)),
		serve(filepath.Join(plugins, wire.NetworkSocket), h.network.Register),
		serve(filepath.Join(plugins, wire.VolumeSocket), h.volumes.Register, grpc.UnaryInterceptor(h.letsGoLate)),
		serve(filepath.Join(plugins, wire.EphemeralSocket), h.ephemeral.Register),
	}
	for i, n := range h.more {
		h.stopServers = append(h.stopServers, serve(filepath.Join(plugins, wire.MoreNetworkSocket(i)), n.Register))
	}
	ctx, stop := context.WithCancel(context.Background())
	h.stopServers = append(h.stopServers, stop)
	go h.trust.follow(ctx, h.machines.SetTrustNumber)
}

// unanswered has nobody here hear how a transfer ended, while h.transfers says so.
func (h *host) unanswered(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if m, ok := req.(*machinev1alpha1.MigrateRequest); ok && h.transfers.Load() == wire.TransfersUnanswered {
		h.migrations.HoldAck(m.GetAttemptId())
	}
	return next(ctx, req)
}

// end ends the machine id as the death of its VM's process does. A transfer of its guest
// that is under way is over then, and the guest did not leave, unless that is unanswered.
// eri/fake ends one only as if it was cancelled.
func (h *host) end(id string) {
	h.machines.SetTerminated(id, true)
	m, err := h.machines.GetMachine(context.Background(), &machinev1alpha1.GetMachineRequest{Id: id})
	if a := m.GetMachine().GetMigration(); err == nil && a.GetPhase() == machinev1alpha1.MigrationPhase_MIGRATION_PHASE_RUNNING && h.transfers.Load() == wire.TransfersGoOn {
		_, _ = h.machines.CancelMigration(context.Background(), &machinev1alpha1.CancelMigrationRequest{Ref: m.GetMachine().GetRef(), AttemptId: a.GetAttemptId(), TargetEndpoint: a.GetTargetEndpoint()})
	}
}

// letsGoLate has an Unstage wait for h.late first.
func (h *host) letsGoLate(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if _, ok := req.(*volumepluginv1alpha1.UnstageRequest); ok {
		select {
		case <-time.After(time.Duration(h.late.Load())):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return next(ctx, req)
}

func (h *host) shutDown() {
	for _, stop := range h.stopServers {
		stop()
	}
	h.stopServers = nil
}

// reboot: no machine runs any more, and no disk or interface is there. The volume
// plugin knows nothing of those there were (see boot). The network plugin may still
// know, as real ones do from their files. It keeps its node: a host that answered
// another binding after a reboot would make central recover its Machines.
func (h *host) reboot() {
	h.kill()
	h.shutDown()
	h.network.Reboot()
	for _, n := range h.more {
		n.Reboot()
	}
	h.boot()
	h.start()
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

// active is the runtime's id of the copy of the Machine uid that runs on h.
func (h *host) active(uid string) (string, error) {
	all, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		return "", err
	}
	for _, m := range all.GetMachines() {
		if m.GetRef().GetMachineId() == uid && m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
			return m.GetRef().GetId(), nil
		}
	}
	return "", fmt.Errorf("the Machine %q does not run on %s", uid, h.name)
}

func serve(path string, register func(*grpc.Server), options ...grpc.ServerOption) (stop func()) {
	lis, err := socket.Listen("unix://" + path)
	succeed(err)
	s := grpc.NewServer(options...)
	register(s)
	go func() { _ = s.Serve(lis) }()
	return s.Stop
}

// computeletRun is a computelet's process, from a start to a kill or a crash.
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

// supervise reports a computelet that ended though nothing stopped it.
func (h *host) supervise(r *computeletRun) {
	defer close(r.done)
	defer harness.GinkgoRecover()
	if err := r.current().Supervise(); err != nil {
		succeed(fmt.Errorf("the computelet of %s failed: %w", h.name, err))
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
	r := &computeletRun{options: h.options, faults: &testenv.JournalFaults{}, done: make(chan struct{})}
	r.stop = func() { r.current().Kill(); <-r.done; _ = conn.Close() }
	r.options.MachineRuntime = conn
	r.computelet = testenv.RunComputelet(r.options, r.faults)
	h.run = r
	go h.supervise(r)
}

// kill ends the computelet as a crash does: no request leaves it any more.
// The machines stay, as on a host that lost its network.
func (h *host) kill() {
	if h.run != nil {
		h.run.stop()
		h.run = nil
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
