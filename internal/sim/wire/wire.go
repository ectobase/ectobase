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
package wire

import (
	"path/filepath"
	"strconv"
	"strings"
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
)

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
	// Temporary directories are removed when the environment ends.
	Temporary []string
	// KubernetesBinaries is the directory of the KubernetesExecutables.
	KubernetesBinaries  string
	Cells, HostsPerCell int
	Timings             string
}

// Status is the simulator's answer: Error, or the environment.
type Status struct {
	Error string `json:",omitempty"`
	Cells []Cell `json:",omitempty"`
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
)

// IsKubeconfig reports whether name is a kubeconfig's of the directory.
func IsKubeconfig(name string) bool { return strings.HasSuffix(name, kubeconfigSuffix) }

// Tail is the last lines of log.
func Tail(log []byte, lines int) string {
	all := strings.Split(strings.TrimRight(string(log), "\n"), "\n")
	return strings.Join(all[max(0, len(all)-lines):], "\n")
}
