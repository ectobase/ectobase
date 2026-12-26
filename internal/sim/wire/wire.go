// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package wire is what pkg/sim and the simulator process (internal/sim) say
// to each other. It is apart from internal/sim, so that a consumer's test
// does not import Ginkgo and Gomega with it.
//
// The caller writes a Config to the simulator's stdin and keeps the pipe
// open: its end, by a stop or by the caller's death, stops the simulator.
// The simulator answers on stdout with a Status once it is ready or has
// failed, and with another one if it ends by itself later. Its stderr is the
// log.
//
// A ready simulator listens on Config.ControlSocket. Each connection has one
// Request, which is answered with a Status, in JSON.
package wire

import (
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ServeCommand is the hidden command of ectobase-sim that serves a Config.
const ServeCommand = "serve"

// LockFD is the simulator's file descriptor of the directory's lock, which
// its caller took.
const LockFD = 3

// Names in the environment's directory.
const (
	LogFile = "sim.log"
	// Hosts holds a directory per host.
	Hosts = "hosts"
	// Bin and Tmp are the running simulator's own.
	Bin = "bin"
	Tmp = "tmp"
	// Control is the control socket, or a link to it.
	Control = "control.sock"

	kubeconfigSuffix = ".kubeconfig"
)

// The executables taken from Config.KubernetesBinaries.
const (
	Etcd                  = "etcd"
	KubeAPIServer         = "kube-apiserver"
	KubeControllerManager = "kube-controller-manager"
)

// KubernetesExecutables are all of them.
var KubernetesExecutables = []string{Etcd, KubeAPIServer, KubeControllerManager}

// The classes every environment has.
const (
	MachineClass = "small"
	NetworkClass = "standard"
	VolumeClass  = "standard"

	FlatNetworkClass  = "flat"
	FlatNetworkPlugin = "flat.network.ectobase.dev"

	// NetworkPlugin is the plugin of NetworkClass.
	NetworkPlugin = "fake.network.ectobase.dev"

	// VolumePool is the simulated storage's. Each simulated provider's ServiceAccount has
	// the name of its plugin or pool.
	VolumePool = "simulated"

	// The class and the pool of the local ephemeral disks (pkg/sim).
	LocalEphemeralVolumeClass = "local-ephemeral"
	LocalEphemeralVolumePool  = "local-ephemeral"
)

// CellLabel is on every ComputeCell, with the name of the cell.
const CellLabel = "cell"

// The timings (Config.Timings).
const (
	FastTimings    = ""
	DefaultTimings = "default"
)

// Config is the environment to start.
type Config struct {
	Dir string
	// SocketDir holds the hosts' Unix sockets.
	SocketDir string
	// ControlSocket is ControlSocket(Dir), or a shorter path.
	ControlSocket string
	// Temporary directories are removed when the environment ends.
	Temporary []string
	// KubernetesBinaries is the directory of the KubernetesExecutables.
	KubernetesBinaries  string
	Cells, HostsPerCell int
	Timings             string
	Networks            []Network
}

// Network is a network provider that the caller runs (pkg/sim, Network).
type Network struct {
	Plugin, ServiceAccount string
	SimulatedHostPlugin    bool
	Capabilities           map[string]string `json:",omitempty"`
}

// Status is the simulator's answer: Error, or the environment.
type Status struct {
	Error string `json:",omitempty"`
	// External: the part is not simulated, so it has no faults.
	External bool   `json:",omitempty"`
	Cells    []Cell `json:",omitempty"`
	// Timings are the environment's (Config.Timings).
	Timings string `json:",omitempty"`
	// SocketDir is Config.SocketDir.
	SocketDir string `json:",omitempty"`
	// Runs answers HostRuns.
	Runs []Run `json:",omitempty"`
	// Devices answers HostDevices.
	Devices []string `json:",omitempty"`
	// EphemeralDisks answers HostEphemeralDisks.
	EphemeralDisks []EphemeralDisk `json:",omitempty"`
	// Holdings answers Holdings.
	Holdings []Holding `json:",omitempty"`
	// Silences answers Silences.
	Silences []Silence `json:",omitempty"`
}

// Silence is a time in which a fault kept a host, a cell or central from being heard
// (pkg/sim, Silence).
type Silence struct {
	Name        string `json:",omitempty"`
	From, Until time.Time
}

// Holding is what a part of a provider keeps (pkg/sim, Holdings).
type Holding struct {
	Part                string
	Attachments, Blocks []string `json:",omitempty"`
	Blocked             int      `json:",omitempty"`
	HalfPromoted        []string `json:",omitempty"`
	Contested           []string `json:",omitempty"`
	Delegations         []string `json:",omitempty"`
}

// EphemeralDisk is a local ephemeral disk on a host (pkg/sim, EphemeralDisk).
type EphemeralDisk struct{ Attachment, Path string }

// Run is a machine that a host's runtime was asked to run.
type Run struct {
	Machine string // the Machine's UID
	Epoch   int64
}

// Cell is a cell and the names of its hosts.
type Cell struct {
	Name  string
	Hosts []string
}

// CentralKubeconfig is central's administrator kubeconfig in dir.
func CentralKubeconfig(dir string) string { return filepath.Join(dir, "central"+kubeconfigSuffix) }

// CellKubeconfig is the administrator kubeconfig of cell in dir.
func CellKubeconfig(dir, cell string) string { return filepath.Join(dir, cell+kubeconfigSuffix) }

// PrincipalKubeconfig is the kubeconfig in dir with which cell's broker reaches
// central, HostKubeconfig the one with which host's computelet reaches its cell.
func PrincipalKubeconfig(dir, cell string) string {
	return filepath.Join(dir, cell+"-principal"+kubeconfigSuffix)
}
func HostKubeconfig(dir, host string) string { return filepath.Join(dir, host+kubeconfigSuffix) }

// ProviderKubeconfig is the kubeconfig in dir with which the caller's provider of the
// NetworkPlugin plugin reaches central.
func ProviderKubeconfig(dir, plugin string) string {
	return filepath.Join(dir, "provider-"+plugin+kubeconfigSuffix)
}

// ProviderCells is the directory in dir with what the caller's provider of the NetworkPlugin
// plugin needs to serve the cells: in certificate its certificate for them, and in known the
// cells it knows, as they are in the ConfigMap ProviderKnownCells of the providers' namespace.
func ProviderCells(dir, plugin string) string { return filepath.Join(dir, "provider-"+plugin+"-cells") }

// ProviderKnownCells is the name of that ConfigMap.
func ProviderKnownCells(plugin string) string { return plugin + "-known-cells" }

// CellName is the name of the i-th cell, from 1.
func CellName(i int) string { return "cell-" + strconv.Itoa(i) }

// HostName is the name of the i-th host of cell, from 1.
func HostName(cell string, i int) string { return cell + "-host-" + strconv.Itoa(i) }

// RuntimeSocket is the socket of host's machine runtime.
func RuntimeSocket(socketDir, host string) string {
	return filepath.Join(socketDir, host, "runtime.sock")
}

// PluginDir is the directory of host's plugin sockets.
func PluginDir(socketDir, host string) string { return filepath.Join(socketDir, host, "plugins") }

// The sockets of the simulated plugins in a PluginDir.
const (
	NetworkSocket = "network.sock"
	VolumeSocket  = "volume.sock"
	// EphemeralSocket is of the plugin of the local ephemeral disks.
	EphemeralSocket = "ephemeral.sock"
)

// MoreNetworkSocket is the socket of the i-th simulated network plugin beside NetworkSocket.
func MoreNetworkSocket(i int) string { return "network-" + strconv.Itoa(i) + ".sock" }

// IsKubeconfig reports whether name is a kubeconfig's of the directory.
func IsKubeconfig(name string) bool { return strings.HasSuffix(name, kubeconfigSuffix) }

// Tail is the last lines of log.
func Tail(log []byte, lines int) string {
	all := strings.Split(strings.TrimRight(string(log), "\n"), "\n")
	return strings.Join(all[max(0, len(all)-lines):], "\n")
}

// ControlSocket is where the control socket of the environment in dir is
// found: the socket, or a symbolic link to it if the path is too long for one.
func ControlSocket(dir string) string { return filepath.Join(dir, Control) }

// Request asks for a fault (Request.Do), or attaches the caller.
type Request struct {
	Do string
	// Name is the host, cell or provider.
	Name string `json:",omitempty"`

	Method string `json:",omitempty"` // HostLoseAnswers, HostFailsCheck
	Count  int    `json:",omitempty"` // HostLoseAnswers
	Point  string `json:",omitempty"` // HostCrashAt, HostTransfers
	On     bool   `json:",omitempty"` // HostIgnoreStops, HostLosesWrites, HostKeepsDisks, HostKeepsADisk, HostKeepsCAs, HostFailsCheck, HostLacksDriver, HostFullOfDisks, ProviderHalfPromotes, ProviderLosesBackend
	// Delay is of HostLateStatements.
	Delay time.Duration `json:",omitempty"`
	// Machine is the UID of a Machine.
	Machine string `json:",omitempty"` // HostEndMachine
}

// How the live migrations that begin on a host go, for HostTransfers.
const (
	TransfersEnd        = ""
	TransfersGoOn       = "go-on"
	TransfersUnanswered = "unanswered"
)

// What a Request can ask for. The faults of "ectobase-sim ctl" have their
// names there.
const (
	// AttachRequest is answered with the ready Status. The connection then
	// stays open until the environment ends.
	AttachRequest = "attach"
	// Holdings is answered with what the simulated providers keep.
	Holdings = "holdings"
	// Silences is answered with the silences since the environment started.
	Silences = "silences"

	HostKill        = "host kill"
	HostStart       = "host start"
	HostPause       = "host pause"
	HostResume      = "host resume"
	HostReboot      = "host reboot"
	HostLoseAnswers = "host lose-answers"
	HostCrashAt     = "host crash-at"
	HostIgnoreStops = "host ignore-stops"
	// HostLateStatements is Host.LateStatements of pkg/sim.
	HostLateStatements = "host late-statements"
	// HostLosesWrites and HostKeepsDisks are Host.LosesWrites and Host.KeepsDisks of pkg/sim.
	HostLosesWrites = "host loses-writes"
	HostKeepsDisks  = "host keeps-disks"
	// HostFailsCheck is Host.FailsCheck; the plugin is in Method.
	HostFailsCheck = "host fails-check"
	// HostLacksDriver is Host.LacksDriver of pkg/sim.
	HostLacksDriver = "host lacks-driver"
	// HostKeepsADisk is Host.KeepsADisk of pkg/sim.
	HostKeepsADisk = "host keeps-a-disk"
	// HostKeepsCAs is Host.KeepsCAs of pkg/sim.
	HostKeepsCAs = "host keeps-cas"
	// HostTransfers is Host.Transfers of pkg/sim.
	HostTransfers  = "host transfers"
	HostStall      = "host stall"
	HostRuns       = "host runs"
	HostDevices    = "host devices"
	HostEndMachine = "host end-machine"
	// HostEphemeralDisks and HostFullOfDisks are Host.EphemeralDisks and Host.FullOfDisks
	// of pkg/sim.
	HostEphemeralDisks = "host ephemeral-disks"
	HostFullOfDisks    = "host full-of-disks"
	// CellAdd is answered with the new cell.
	CellAdd = "cell add"
	// CellAddCA and CellUseCA are Cell.AddCA and Cell.UseNewCA of pkg/sim.
	CellAddCA     = "cell add-ca"
	CellUseCA     = "cell use-ca"
	CellCut       = "cell cut"
	CellJoin      = "cell join"
	CellStall     = "cell stall"
	CentralStop   = "central stop"
	CentralStart  = "central start"
	ProviderStop  = "provider stop"
	ProviderStart = "provider start"
	// ProviderHalfPromotes is Provider.HalfPromotes of pkg/sim.
	ProviderHalfPromotes = "provider half-promotes"
	// ProviderLosesBackend is Provider.LosesBackend of pkg/sim.
	ProviderLosesBackend = "provider loses-backend"
)

// The points of HostCrashAt.
const (
	CrashBeforeCall = "before-call"
	CrashAfterCall  = "after-call"
)
