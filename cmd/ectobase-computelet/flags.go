// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/internal/flaghelp"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// config is the parsed command line. Its computelet options lack the cell's
// config and the MachineRuntime connection, which main builds from
// cellKubeconfig and machineRuntime.
type config struct {
	cellKubeconfig string
	machineRuntime string

	cellAPI clientrate.Limit
	options computelet.Options
	zap     zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := flaghelp.Parse(fs, args); err != nil {
		return nil, err
	}
	return finish()
}

// newFlagSet returns the binary's flags, and a function that checks them
// once parsed and returns the config.
func newFlagSet() (*flag.FlagSet, func() (*config, error)) {
	fs := flag.NewFlagSet("ectobase-computelet", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	c := &config{}
	var cpu, memory, hostLabels string
	fs.StringVar(&c.cellKubeconfig, "cell-kubeconfig", "", "Kubeconfig of the cell-apiserver, with this host's certificate (required).")
	fs.StringVar(&c.options.HostName, "host-name", "", "Name of this host's Host and Lease (required).")
	fs.StringVar(&cpu, "cpu", "", "CPU the host offers to instances, e.g. 32 (required).")
	fs.StringVar(&memory, "memory", "", "Memory the host offers to instances, e.g. 128Gi (required).")
	fs.StringVar(&hostLabels, "host-labels", "", "Topology labels of the Host, as k=v,k2=v2.")
	fs.StringVar(&c.machineRuntime, "machine-runtime-endpoint", "unix:///run/ectobase/machine-runtime.sock", "MachineRuntime ERI endpoint: unix:///abs/path.")
	fs.StringVar(&c.options.PluginDir, "plugin-dir", computelet.DefaultPluginDir, "Directory of the host's network and volume plugin sockets, scanned at every heartbeat: each socket says itself which plugin it serves. An absolute path.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", computelet.DefaultResyncInterval, "How often a bound instance's machine is observed.")
	fs.DurationVar(&c.options.RestageInterval, "restage-interval", computelet.DefaultRestageInterval, "After how long the next pass repeats Stage for unchanged disks of a running guest.")
	fs.DurationVar(&c.options.MigrationPollInterval, "migration-poll-interval", computelet.DefaultMigrationPollInterval, "How often a source's machine is observed while its live migration runs, instead of every resync; the switch-over waits for it. Capped at --resync-interval.")
	fs.DurationVar(&c.options.LeaseDuration, "lease-duration", computelet.DefaultLeaseDuration, "Duration of the Host's Lease; it is renewed every --probe-period.")
	fs.DurationVar(&c.options.ProbePeriod, "probe-period", 0, "How often the machine runtime and the plugins are probed, and the Host's Lease is renewed. 0: a quarter of --lease-duration.")
	fs.DurationVar(&c.options.ProbeTimeout, "probe-timeout", 0, "How long an endpoint may take to pass its probe. 0: --probe-period. The period and twice the timeout must be shorter than --lease-duration.")
	fs.IntVar(&c.options.ProbeFailureThreshold, "probe-failure-threshold", computelet.DefaultProbeFailureThreshold, "How many probes in a row must fail before the machine runtime counts as not ready, which makes the host not Ready, or a plugin, which makes only itself not ready. One that passes makes it ready at once. The Host's Lease is renewed only after a probe that the machine runtime passed, whatever this is.")
	fs.IntVar(&c.options.RuntimeStallThreshold, "runtime-stall-threshold", computelet.DefaultRuntimeStallThreshold, "How many ListMachines calls in a row must run into --call-timeout before the host is not Ready although its machine runtime passes the probe; any call that the runtime answers in between starts the count anew. A call about one VM never counts.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", computelet.DefaultCallTimeout, "How long one ERI call about a VM, or ListMachines, may take.")
	fs.DurationVar(&c.options.TerminatedGrace, "terminated-grace", computelet.DefaultTerminatedGrace, "How long a machine must stay TERMINATED while it should run before the computelet asks the cell to recover it.")
	fs.StringVar(&c.options.LeaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the Host's Lease.")
	fs.StringVar(&c.options.HostLockFile, "host-lock-file", computelet.DefaultHostLockFile, "The host lock's file: one computelet per host reconciles at a time.")
	fs.StringVar(&c.options.JournalDir, "journal-dir", computelet.DefaultJournalDir, "The operation journal's directory: persistent across reboots, initialised once by ectobase-computelet journal init.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")
	fs.Func("storage-address", "A storage-network (underlay) address of this host, a plain IP, never a CIDR; repeat it for each. A lost host is fenced at them. Default: the host's global unicast addresses, detected; configure it in production.", func(s string) error {
		c.options.StorageAddresses = append(c.options.StorageAddresses, s)
		return nil
	})
	fs.StringVar(&c.options.ConsoleAddress, "console-address", "", "Where the consoles of the host's VMs are served to the cell-apiserver, as IP:PORT, an address of the host. Empty: the host has no consoles.")
	c.cellAPI.Register(fs, "cell-api", "the cell-apiserver", clientrate.Host)
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		if c.cellKubeconfig == "" || c.options.HostName == "" || cpu == "" || memory == "" {
			return nil, errors.New("--cell-kubeconfig, --host-name, --cpu and --memory are required")
		}
		if !filepath.IsAbs(c.options.PluginDir) {
			return nil, errors.New("--plugin-dir must be an absolute path")
		}
		if c.options.ProbeFailureThreshold < 1 {
			return nil, errors.New("--probe-failure-threshold must be at least 1")
		}
		if c.options.RuntimeStallThreshold < 1 {
			return nil, errors.New("--runtime-stall-threshold must be at least 1")
		}
		// An IPv6 address needs no brackets: the chart gets it from the node.
		if a := c.options.ConsoleAddress; strings.Contains(a, ":") {
			i := strings.LastIndex(a, ":")
			c.options.ConsoleAddress = net.JoinHostPort(strings.Trim(a[:i], "[]"), a[i+1:])
		}
		if err := c.cellAPI.Check("cell-api"); err != nil {
			return nil, err
		}
		cpuQ, err := resource.ParseQuantity(cpu)
		if err != nil {
			return nil, fmt.Errorf("--cpu: %w", err)
		}
		memQ, err := resource.ParseQuantity(memory)
		if err != nil {
			return nil, fmt.Errorf("--memory: %w", err)
		}
		c.options.Resources = corev1.ResourceList{corev1.ResourceCPU: cpuQ, corev1.ResourceMemory: memQ}
		if hostLabels != "" {
			set, err := labels.ConvertSelectorToLabelsMap(hostLabels)
			if err != nil {
				return nil, fmt.Errorf("--host-labels: %w", err)
			}
			c.options.Labels = set
		}
		return c, nil
	}
}
