//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package sim starts Ectobase environments on this machine: central, cells
// and hosts, without privileges, KVM or a Kubernetes cluster. The control
// plane is the real one; the machine runtimes, networks and storage are
// simulated.
//
// The package is experimental: it may change with any version.
//
//	env, err := sim.Start(ctx, sim.Options{})
//	if err != nil {
//		return err
//	}
//	defer env.Stop()
//	c, err := client.New(env.Central().Config(), client.Options{Scheme: scheme})
//
// Every ComputeCell has the label "cell" with its own name, for a Machine's
// cellSelector.
//
// An environment is a process of its own, the command ectobase-sim, so
// several can run side by side. A consumer's go.mod names it, which also
// pins its version:
//
//	tool github.com/ectobase/ectobase/cmd/ectobase-sim
//
// It ends with the process that started it, however that ends.
package sim

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/internal/sim/wire"
)

// The classes every environment has: a Machine that names them needs no
// resource of a provider.
const (
	MachineClass = wire.MachineClass
	NetworkClass = wire.NetworkClass
	VolumeClass  = wire.VolumeClass

	// FlatNetworkClass is of a second network provider, that of the NetworkPlugin
	// FlatNetworkPlugin. It cannot cut off a lost host, and the class does not ask for it.
	FlatNetworkClass  = wire.FlatNetworkClass
	FlatNetworkPlugin = wire.FlatNetworkPlugin
)

// Timings are how fast an environment notices and retries things.
type Timings string

const (
	// FastTimings lose a silent host after seconds. It is the default.
	FastTimings Timings = wire.FastTimings
	// DefaultTimings are those of the deployed binaries.
	DefaultTimings Timings = wire.DefaultTimings
)

const (
	defaultCells        = 2
	defaultHostsPerCell = 2
	defaultStartTimeout = 3 * time.Minute
	maxHosts            = 1000

	// stopTimeout is how long the simulator gets to stop in order.
	stopTimeout = time.Minute

	// maxSocketPath is what fits into the kernel's sockaddr_un with its
	// closing zero: 108 bytes on Linux, 104 on the BSDs and macOS.
	maxSocketPath = 103

	// lockFile marks a directory as an environment's, and is locked while
	// one runs in it.
	lockFile = ".ectobase-sim"

	envBinary             = "ECTOBASE_SIM_BINARY"
	envKubernetesBinaries = "ECTOBASE_SIM_KUBERNETES_BINARIES"
	tool                  = "github.com/ectobase/ectobase/cmd/ectobase-sim"
)

// Options describe an environment. The zero value is two cells with two
// hosts each.
type Options struct {
	// Cells and HostsPerCell are the size; zero means 2.
	Cells, HostsPerCell int

	// Dir is the environment's directory (Env.Dir). It must be empty, or
	// one that an environment used before. Its log and kubeconfigs stay
	// after the environment ended. Empty means a temporary directory, which
	// is removed. The log of one that did not start or ended by itself is kept, and the
	// error of Start or Env.Wait says where.
	Dir string

	// Binary is the ectobase-sim executable. Empty means
	// $ECTOBASE_SIM_BINARY, or else the tool of the module in the current
	// directory, which Go builds if necessary.
	Binary string

	// KubernetesBinaries is a directory with etcd, kube-apiserver and
	// kube-controller-manager. Empty means
	// $ECTOBASE_SIM_KUBERNETES_BINARIES.
	KubernetesBinaries string

	Timings Timings

	// Networks are network providers that the caller runs, beside the simulated ones.
	Networks []Network

	// StartTimeout limits the start; zero means 3 minutes.
	StartTimeout time.Duration
}

// Network is a network provider that the caller runs against the environment. Its
// NetworkPlugin is registered with an identity of its own (Provider.Config), which has only
// the rights that the caller gives it, as the provider's chart does. The caller makes the
// NetworkAttachmentClass, and what else the provider needs.
//
// It has to serve the cells too (Provider.Cells), and its backend has to declare delegation:
// a cell runs the Machines of MachineClass, and gets their grants from the provider itself.
// Without the capability its NetworkPlugin is not Ready, and a Machine says so
// (DelegationReady=False, ProviderUnavailable), and does not start.
type Network struct {
	// Plugin is the name of its NetworkPlugin.
	Plugin string
	// ServiceAccount is the name of its identity; empty means that of Plugin.
	ServiceAccount string
	// SimulatedHostPlugin: every host has a simulated plugin for it, which makes no
	// device. Without it the caller serves one in Host.PluginDir.
	SimulatedHostPlugin bool
	// Capabilities are what the simulated host plugin says of itself beside what every one
	// says, as the provider's own would: the attributes by which it chooses among hosts.
	Capabilities map[string]string
}

// Env is a running environment.
type Env struct {
	dir       string
	temporary []string
	central   *Central
	cells     []*Cell
	timings   Timings
	sockets   string // the directory of the hosts' sockets

	cmd    *exec.Cmd
	answer *json.Decoder
	end    func() // asks for the end

	stop    sync.Once
	stopped chan struct{} // closed when Stop was called or ctx ended
	done    chan struct{} // closed when the simulator is gone
	err     error         // of the end, set before done closes
	stopErr error         // of a stop that was not orderly, likewise
}

// Central is the environment's central control plane.
type Central struct {
	env    *Env
	config *rest.Config
}

// Cell is one cell.
type Cell struct {
	env    *Env
	name   string
	config *rest.Config
	hosts  []*Host
}

// Host is a simulated host.
type Host struct {
	env  *Env
	name string
}

// ErrStart is the error of an environment that did not come up, though the Options are in
// order. Nothing was tested in it.
var ErrStart = errors.New("starting the simulator")

// Start starts an environment and returns once every cell takes Machines.
//
// ctx bounds the whole life of the environment, as in exec.CommandContext: a
// context with a timeout meant for the start ends the environment too. The
// start has a limit of its own, Options.StartTimeout.
func Start(ctx context.Context, o Options) (*Env, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := o.complete(ctx); err != nil {
		return nil, fmt.Errorf("starting the simulator: %w", err)
	}
	e := &Env{stopped: make(chan struct{}), done: make(chan struct{})}
	if err := e.launch(o); err != nil {
		e.remove()
		return nil, fmt.Errorf("%w: %w", ErrStart, err)
	}
	if err := e.ready(ctx, o); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStart, err)
	}
	return e, nil
}

// complete fills in the defaults and checks the rest.
func (o *Options) complete(ctx context.Context) error {
	if o.Cells == 0 {
		o.Cells = defaultCells
	}
	if o.HostsPerCell == 0 {
		o.HostsPerCell = defaultHostsPerCell
	}
	if o.StartTimeout == 0 {
		o.StartTimeout = defaultStartTimeout
	}
	switch {
	case o.Cells < 0 || o.HostsPerCell < 0:
		return errors.New("the numbers of cells and hosts must not be negative")
	case o.Cells > maxHosts || o.HostsPerCell > maxHosts || o.Cells*o.HostsPerCell > maxHosts:
		return fmt.Errorf("more than %d hosts", maxHosts)
	case o.StartTimeout < 0:
		return errors.New("StartTimeout must not be negative")
	case o.Timings != FastTimings && o.Timings != DefaultTimings:
		return fmt.Errorf("unknown timings %q", o.Timings)
	}
	names := map[string]bool{FlatNetworkPlugin: true, wire.NetworkPlugin: true}
	o.Networks = slices.Clone(o.Networks)
	for i := range o.Networks {
		n := &o.Networks[i]
		n.ServiceAccount = cmp.Or(n.ServiceAccount, n.Plugin)
		for _, name := range []string{n.Plugin, n.ServiceAccount} {
			if wrong := validation.IsDNS1123Subdomain(name); len(wrong) > 0 {
				return fmt.Errorf("the network provider %q: %q: %s", n.Plugin, name, strings.Join(wrong, "; "))
			}
		}
		if names[n.Plugin] {
			return fmt.Errorf("there are two network providers %q", n.Plugin)
		}
		if slices.Contains([]string{wire.NetworkPlugin, FlatNetworkPlugin, wire.VolumePool, wire.LocalEphemeralVolumePool}, n.ServiceAccount) {
			return fmt.Errorf("the network provider %q: the ServiceAccount %q is a simulated provider's", n.Plugin, n.ServiceAccount)
		}
		names[n.Plugin] = true
	}

	if o.KubernetesBinaries == "" {
		o.KubernetesBinaries = os.Getenv(envKubernetesBinaries)
	}
	if o.KubernetesBinaries == "" {
		return fmt.Errorf("no Kubernetes binaries: set Options.KubernetesBinaries or $%s to a directory with %s",
			envKubernetesBinaries, strings.Join(wire.KubernetesExecutables, ", "))
	}
	var err error
	if o.KubernetesBinaries, err = filepath.Abs(o.KubernetesBinaries); err != nil {
		return err
	}
	for _, name := range wire.KubernetesExecutables {
		if _, err := exec.LookPath(filepath.Join(o.KubernetesBinaries, name)); err != nil {
			return fmt.Errorf("the Kubernetes binaries: %w", err)
		}
	}

	if o.Binary == "" {
		o.Binary = os.Getenv(envBinary)
	}
	if o.Binary == "" {
		cmd := exec.CommandContext(ctx, "go", "tool", "-n", tool)
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("no ectobase-sim: set Options.Binary or $%s, or add \"tool %s\" to go.mod: go tool: %w: %s",
				envBinary, tool, err, strings.TrimSpace(stderr.String()))
		}
		o.Binary = strings.TrimSpace(string(out))
	}
	return nil
}

// launch prepares the directories and starts the simulator.
func (e *Env) launch(o Options) error {
	lock, err := e.openDir(o.Dir)
	if err != nil {
		return err
	}
	// The simulator has its own descriptor of it, and with it the lock.
	defer func() { _ = lock.Close() }()

	sockets, control, err := e.socketDirs(o)
	if err != nil {
		return err
	}
	logFile, err := os.OpenFile(filepath.Join(e.dir, wire.LogFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()

	var networks []wire.Network
	for _, n := range o.Networks {
		networks = append(networks, wire.Network(n))
	}
	config, err := json.Marshal(wire.Config{
		Dir:                e.dir,
		SocketDir:          sockets,
		ControlSocket:      wire.ControlSocket(control),
		Temporary:          e.temporary,
		KubernetesBinaries: o.KubernetesBinaries,
		Cells:              o.Cells,
		HostsPerCell:       o.HostsPerCell,
		Timings:            string(o.Timings),
		Networks:           networks,
	})
	if err != nil {
		return err
	}
	e.cmd = exec.Command(o.Binary, wire.ServeCommand)
	e.cmd.Stderr = logFile
	e.cmd.ExtraFiles = []*os.File{lock} // wire.LockFD
	// Ctrl-C in a terminal reaches the caller only, which then stops the
	// environment in order.
	e.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := e.cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := e.cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := e.cmd.Start(); err != nil {
		return err
	}
	e.answer = json.NewDecoder(stdout)
	e.end = func() {
		_ = stdin.Close()
		kill := time.AfterFunc(stopTimeout, func() { _ = e.cmd.Process.Kill() })
		<-e.done
		kill.Stop()
	}
	// A simulator that died already shows in its missing answer.
	_, _ = stdin.Write(config)
	return nil
}

// openDir makes dir, or a temporary directory, the environment's own and
// empty, and returns its lock.
func (e *Env) openDir(dir string) (*os.File, error) {
	if dir == "" {
		dir, err := os.MkdirTemp("", "ectobase-sim-")
		if err != nil {
			return nil, err
		}
		e.dir, e.temporary = dir, []string{dir}
		return lockDir(dir)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	own := func(e os.DirEntry) bool { return e.Name() == lockFile }
	if len(entries) > 0 && !slices.ContainsFunc(entries, own) {
		return nil, fmt.Errorf("%s is neither empty nor an environment's directory", dir)
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	// It holds administrator credentials.
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	// Read again: until the lock was taken, another environment ran here.
	if entries, err = os.ReadDir(dir); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	for _, entry := range entries {
		n := entry.Name()
		if n == wire.LogFile || n == wire.Hosts || n == wire.Bin || n == wire.Tmp || n == wire.Control || wire.IsKubeconfig(n) {
			if err := os.RemoveAll(filepath.Join(dir, n)); err != nil {
				return nil, errors.Join(err, lock.Close())
			}
		}
	}
	e.dir = dir
	e.temporary = []string{filepath.Join(dir, wire.Bin), filepath.Join(dir, wire.Tmp)}
	return lock, nil
}

func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another environment runs in %s", dir)
		}
		return nil, fmt.Errorf("locking %s: %w", dir, err)
	}
	return f, nil
}

// socketDirs are where the hosts' sockets and the control socket go: with
// the environment's other files, or in a directory of their own if the hosts'
// paths would be too long for a socket.
func (e *Env) socketDirs(o Options) (hosts, control string, err error) {
	host := wire.HostName(wire.CellName(o.Cells), o.HostsPerCell)
	fits := func(dir string) bool {
		return max(len(wire.RuntimeSocket(dir, host)),
			len(filepath.Join(wire.PluginDir(dir, host), wire.MoreNetworkSocket(len(o.Networks)))),
			len(filepath.Join(wire.PluginDir(dir, host), wire.EphemeralSocket))) <= maxSocketPath
	}
	if dir := filepath.Join(e.dir, wire.Hosts); fits(dir) {
		return dir, e.dir, nil
	}
	for _, parent := range []string{os.TempDir(), "/tmp"} {
		dir, err := os.MkdirTemp(parent, "ectobase-sim-")
		if err != nil {
			return "", "", err
		}
		if fits(dir) {
			e.temporary = append(e.temporary, dir)
			return dir, dir, nil
		}
		if err := os.RemoveAll(dir); err != nil {
			return "", "", err
		}
	}
	return "", "", fmt.Errorf("the paths of the hosts' sockets are longer than %d bytes in %s, and in the temporary directory too", maxSocketPath, e.dir)
}

// ready waits for the simulator's answer, and then leaves it to run.
func (e *Env) ready(ctx context.Context, o Options) error {
	status := make(chan wire.Status, 1)
	go e.watch(status)
	go func() {
		select {
		case <-ctx.Done():
			_ = e.Stop()
		case <-e.done:
		}
	}()

	timeout := time.NewTimer(o.StartTimeout)
	defer timeout.Stop()
	select {
	case s, answered := <-status:
		if !answered || s.Error != "" {
			<-e.done
			if err := ctx.Err(); err != nil {
				return err
			}
			return e.err
		}
		if err := e.connect(s); err != nil {
			return errors.Join(err, e.Stop())
		}
		return nil
	case <-timeout.C:
		err := e.keepLog(fmt.Errorf("it was not ready after %s; the end of its log:\n%s", o.StartTimeout, e.logTail()))
		return errors.Join(err, e.Stop())
	}
}

// watch passes on the simulator's first answer and waits for its end.
func (e *Env) watch(first chan<- wire.Status) {
	var s wire.Status
	failure := ""
	if err := e.answer.Decode(&s); err == nil {
		failure = s.Error
		if failure == "" {
			first <- s
			if err := e.answer.Decode(&s); err == nil {
				failure = s.Error
			}
		}
	}
	// It closed its stdout or said its last word.
	end := e.cmd.Wait()
	select {
	case <-e.stopped:
		if end != nil {
			e.stopErr = fmt.Errorf("stopping the simulator: %w", errors.Join(end, asError(failure)))
		}
	default:
		if failure == "" {
			failure = fmt.Sprintf("the simulator ended by itself (%s)", e.cmd.ProcessState)
		}
		e.err = e.keepLog(fmt.Errorf("%s; the end of its log:\n%s", failure, e.logTail()))
	}
	e.remove()
	close(e.done)
	close(first)
}

// keepLog keeps the log if its directory is removed, and adds to why where it is.
func (e *Env) keepLog(why error) error {
	if !slices.Contains(e.temporary, e.dir) {
		return why
	}
	kept, err := logs.Keep(e.dir, nil)
	if err != nil {
		return fmt.Errorf("%w\nkeeping all of it: %w", why, err)
	}
	if kept == "" {
		return why
	}
	return fmt.Errorf("%w\nall of it is kept in %s", why, kept)
}

func asError(s string) error {
	if s == "" {
		return nil
	}
	return errors.New(s)
}

// remove removes the temporary directories. The children of a killed
// simulator may write to them for a moment longer.
func (e *Env) remove() {
	for _, dir := range e.temporary {
		for range 20 {
			if os.RemoveAll(dir) == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (e *Env) connect(s wire.Status) error {
	config, err := load(wire.CentralKubeconfig(e.dir))
	if err != nil {
		return err
	}
	e.central, e.timings, e.sockets = &Central{env: e, config: config}, Timings(s.Timings), s.SocketDir
	return e.addCells(s.Cells)
}

func (e *Env) addCells(cells []wire.Cell) error {
	for _, c := range cells {
		config, err := load(wire.CellKubeconfig(e.dir, c.Name))
		if err != nil {
			return err
		}
		cell := &Cell{env: e, name: c.Name, config: config}
		for _, h := range c.Hosts {
			cell.hosts = append(cell.hosts, &Host{env: e, name: h})
		}
		e.cells = append(e.cells, cell)
	}
	return nil
}

func load(kubeconfig string) (*rest.Config, error) {
	c, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	// The client-side rate limit protects shared servers.
	c.QPS = -1
	return c, nil
}

// Stop stops the environment and returns when none of its processes is left. An
// environment of Attach runs on.
// It may be called again, and from several goroutines.
func (e *Env) Stop() error {
	e.stop.Do(func() {
		close(e.stopped)
		e.end()
	})
	<-e.done
	return e.stopErr
}

// Wait returns when the environment ended: nil if Stop was called or the
// context of Start ended, and otherwise why.
func (e *Env) Wait() error {
	<-e.done
	return e.err
}

// Dir is the environment's directory: central.kubeconfig, a kubeconfig per
// cell, those of the cells' and hosts' own identities (Cell.Principal,
// Host.Config), the log sim.log, and hosts/ with a directory per host.
func (e *Env) Dir() string { return e.dir }

// Central is the environment's central.
func (e *Env) Central() *Central { return e.central }

// Cells are the environment's cells.
func (e *Env) Cells() []*Cell { return slices.Clone(e.cells) }

// Timings are those that the environment was started with.
func (e *Env) Timings() Timings { return e.timings }

// Config reaches central as its administrator.
func (c *Central) Config() *rest.Config { return rest.CopyConfig(c.config) }

// Name is the name of the cell's ComputeCell.
func (c *Cell) Name() string { return c.name }

// Config reaches the cell as its administrator.
func (c *Cell) Config() *rest.Config { return rest.CopyConfig(c.config) }

// Principal reaches central as the cell's broker does, with no more than the
// cell's own rights. Disconnect does not cut it off.
func (c *Cell) Principal() (*rest.Config, error) {
	return load(wire.PrincipalKubeconfig(c.env.dir, c.name))
}

// PluginDir is the directory in which the host's computelet looks for the sockets of its
// plugins, at every heartbeat.
func (h *Host) PluginDir() string { return wire.PluginDir(h.env.sockets, h.name) }

// Hosts are the cell's hosts.
func (c *Cell) Hosts() []*Host { return slices.Clone(c.hosts) }

// Config reaches the host's cell as its computelet does, with no more than the
// host's own rights.
func (h *Host) Config() (*rest.Config, error) { return load(wire.HostKubeconfig(h.env.dir, h.name)) }

// Name is the name of the host's Host in its cell.
func (h *Host) Name() string { return h.name }

// logTailLines are enough for the failure and what led to it.
const logTailLines = 40

func (e *Env) logTail() string {
	b, err := os.ReadFile(filepath.Join(e.dir, wire.LogFile))
	if err != nil {
		return err.Error()
	}
	return wire.Tail(b, logTailLines)
}
