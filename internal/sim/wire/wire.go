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
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// ServeCommand is the hidden command of ectoctl-sim that serves a Config.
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

// FastReleaseTimeout is how long a host that is alive may take to stop a VM, and to let go of one that is
// over, with FastTimings (see --release-timeout of the cell controller manager).
const FastReleaseTimeout = 15 * time.Second

// MaxLiveVolumes is how many volumes a VM of a simulated environment may have that moves live
// (see --live-migration-max-volumes of the two controller managers).
const MaxLiveVolumes = 3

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
	// BlockByAddress is Options.BlockByAddress of pkg/sim.
	BlockByAddress bool
	Networks       []Network
	Storages       []Storage
}

// Storage is a volume provider that the caller runs (pkg/sim, Storage).
type Storage struct{ Pool, ServiceAccount string }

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
	// BlockByAddress is Config.BlockByAddress.
	BlockByAddress bool `json:",omitempty"`
	// SocketDir is Config.SocketDir.
	SocketDir string `json:",omitempty"`
	// Runs answers HostRuns.
	Runs []Run `json:",omitempty"`
	// Devices answers HostDevices.
	Devices []string `json:",omitempty"`
	// GroupLabel is the label value to expect after HostMigrationGroup.
	GroupLabel string `json:",omitempty"`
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

// BackendPart and VolumePluginPart are the names in Holding.Part.
func BackendPart(provider string) string  { return "the backend of " + provider }
func VolumePluginPart(host string) string { return "the volume plugin of " + host }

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

// PrincipalKubeconfig is the kubeconfig in dir with which cell's agent reaches
// central, HostKubeconfig the one with which host's computelet reaches its cell.
func PrincipalKubeconfig(dir, cell string) string {
	return filepath.Join(dir, cell+"-principal"+kubeconfigSuffix)
}
func HostKubeconfig(dir, host string) string { return filepath.Join(dir, host+kubeconfigSuffix) }

// ProviderKubeconfig is the kubeconfig in dir with which the caller's provider of the
// NetworkPlugin or VolumePool name reaches central.
func ProviderKubeconfig(dir, name string) string {
	return filepath.Join(dir, "provider-"+name+kubeconfigSuffix)
}

// ProviderCells is the directory in dir with what the caller's provider of the NetworkPlugin
// or VolumePool name needs to serve the cells: in certificate its certificate for them, and in
// known the cells it knows, as they are in the ConfigMap ProviderKnownCells of the providers'
// namespace.
func ProviderCells(dir, name string) string { return filepath.Join(dir, "provider-"+name+"-cells") }

// ProviderKnownCells is the name of that ConfigMap.
func ProviderKnownCells(name string) string { return name + "-known-cells" }

// VolumePluginCertificate are the files of the certificate and the key with which a volume
// plugin of host signs its release statements, of the CA of the host's cell.
func VolumePluginCertificate(dir, host string) (certFile, keyFile string) {
	return filepath.Join(dir, Hosts, host, "volume-plugin.crt"), filepath.Join(dir, Hosts, host, "volume-plugin.key")
}

// BootIDFile has the boot id of host while it is on.
func BootIDFile(dir, host string) string { return filepath.Join(dir, Hosts, host, "boot_id") }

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

	Method string `json:",omitempty"` // HostLoseAnswers, HostDelaysCalls, HostFailsCheck, HostKeepsRestarting
	Count  int    `json:",omitempty"` // HostLoseAnswers, HostTakesInterfaces
	Point  string `json:",omitempty"` // HostCrashAt, HostTransfers
	Group  string `json:",omitempty"` // HostMigrationGroup
	On     bool   `json:",omitempty"` // HostDelaysCalls, HostIgnoreStops, HostLosesWrites, HostKeepsDisks, HostKeepsADisk, HostKeepsCAs, HostFailsCheck, HostKeepsRestarting, HostLacksDriver, HostFullOfDisks, ProviderHalfPromotes, ProviderLosesBackend, ProviderReleases
	// Delay is of HostLateStatements.
	Delay time.Duration `json:",omitempty"`
	// Machine is the UID of a Machine.
	Machine string `json:",omitempty"` // HostEndMachine
	// Grant is a base grant, as the API has it.
	Grant json.RawMessage `json:",omitempty"` // ProviderReleases
}

// How the live migrations that begin on a host go, for HostTransfers.
const (
	TransfersEnd        = ""
	TransfersGoOn       = "go-on"
	TransfersUnanswered = "unanswered"
)

// What a Request can ask for. The faults of "ectoctl-sim ctl" have their
// names there.
const (
	// AttachRequest is answered with the ready Status. The connection then
	// stays open until the environment ends.
	AttachRequest = "attach"
	// Holdings is answered with what the simulated providers keep.
	Holdings = "holdings"
	// Silences is answered with the silences since the environment started.
	Silences = "silences"

	HostKill           = "host kill"
	HostStart          = "host start"
	HostPause          = "host pause"
	HostResume         = "host resume"
	HostReboot         = "host reboot"
	HostPowerOff       = "host power-off"
	HostMigrationGroup = "host migration-group"
	HostLoseAnswers    = "host lose-answers"
	HostDelaysCalls    = "host delays-calls"
	HostCrashAt        = "host crash-at"
	HostIgnoreStops    = "host ignore-stops"
	// HostLateStatements is Host.LateStatements of pkg/sim.
	HostLateStatements = "host late-statements"
	// HostLosesWrites and HostKeepsDisks are Host.LosesWrites and Host.KeepsDisks of pkg/sim.
	HostLosesWrites = "host loses-writes"
	HostKeepsDisks  = "host keeps-disks"
	// HostFailsCheck is Host.FailsCheck; the plugin is in Method.
	HostFailsCheck = "host fails-check"
	// HostKeepsRestarting is Host.KeepsRestarting of pkg/sim; the plugin is in Method.
	HostKeepsRestarting = "host keeps-restarting"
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
	// HostTakesInterfaces is Host.TakesInterfaces of pkg/sim.
	HostTakesInterfaces = "host takes-interfaces"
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
	// ProviderReleases is Provider.TakesBack and Provider.Releases of pkg/sim.
	ProviderReleases = "provider releases"
	// ProviderLosesBackend is Provider.LosesBackend of pkg/sim.
	ProviderLosesBackend = "provider loses-backend"
)

// The points of HostCrashAt.
const (
	CrashBeforeCall = "before-call"
	CrashAfterCall  = "after-call"
)
