// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellauthority"
	"github.com/ectobase/ectobase/internal/clientrate"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// config is the parsed command line. Its computelet options lack the cell's
// config and the ERI connections, which main builds from cellKubeconfig and
// the endpoints.
type config struct {
	cellKubeconfig string
	machineRuntime string
	networkPlugins []string
	volumePlugin   string
	cellAPI        clientrate.Limit
	options        computelet.Options
	zap            zap.Options
}

func parseFlags(args []string) (*config, error) {
	fs, finish := newFlagSet()
	if err := fs.Parse(args); err != nil {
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
	fs.StringVar(&c.machineRuntime, "machine-runtime-endpoint", "unix:///run/ectobase/machine-runtime.sock", "MachineRuntime ERI endpoint: unix:///abs/path or tcp://host:port.")
	fs.Func("network-plugin-endpoint", "A NetworkPlugin ERI endpoint, unix:///abs/path or tcp://host:port; repeat it for each network plugin of the host. Each interface is attached through the endpoint of its grant's plugin; required for instances with interfaces.", func(s string) error {
		if s == "" {
			return errors.New("an empty endpoint")
		}
		c.networkPlugins = append(c.networkPlugins, s)
		return nil
	})
	fs.StringVar(&c.volumePlugin, "volume-plugin-endpoint", "", "VolumePlugin ERI endpoint; when set, every volume is staged on it before its machine is created, and the machine gets the staged device.")
	fs.DurationVar(&c.options.ResyncInterval, "resync-interval", computelet.DefaultResyncInterval, "How often a bound instance's machine is observed.")
	fs.DurationVar(&c.options.MigrationPollInterval, "migration-poll-interval", computelet.DefaultMigrationPollInterval, "How often a source's machine is observed while its live migration runs, instead of every resync; the switch-over waits for it. Capped at --resync-interval.")
	fs.DurationVar(&c.options.LeaseDuration, "lease-duration", computelet.DefaultLeaseDuration, "Duration of the Host's Lease; it is renewed every quarter of it.")
	fs.DurationVar(&c.options.CallTimeout, "call-timeout", computelet.DefaultCallTimeout, "How long one ERI call of the instance reconciler may take.")
	fs.DurationVar(&c.options.TerminatedGrace, "terminated-grace", computelet.DefaultTerminatedGrace, "How long a machine must stay TERMINATED while it should run before the computelet asks central to recover it.")
	fs.DurationVar(&c.options.MaxClockSkew, "max-clock-skew", cellauthority.DefaultMaxClockSkew, "The clock skew assumed between this host and the cell's broker: the cell's execution authority counts as expired this long, plus a margin, before its validUntil.")
	fs.StringVar(&c.options.LeaseNamespace, "lease-namespace", runtimev1alpha1.DefaultHostLeaseNamespace, "Namespace of the Host's Lease.")
	fs.StringVar(&c.options.HostLockFile, "host-lock-file", computelet.DefaultHostLockFile, "The host lock's file: one computelet per host reconciles at a time.")
	fs.StringVar(&c.options.JournalDir, "journal-dir", computelet.DefaultJournalDir, "The operation journal's directory: persistent across reboots, initialised once by `ectobase-computelet journal init`.")
	fs.StringVar(&c.options.MetricsBindAddress, "metrics-bind-address", "0", "Address the metrics endpoint binds to; 0 disables it.")
	fs.Func("storage-address", "A storage-network (underlay) address of this host, a plain IP, never a CIDR; repeat it for each. A lost host is fenced at them. Default: the host's global unicast addresses, detected; configure it in production.", func(s string) error {
		c.options.StorageAddresses = append(c.options.StorageAddresses, s)
		return nil
	})
	c.cellAPI.Register(fs, "cell-api", "the cell-apiserver", clientrate.Host)
	c.zap.BindFlags(fs)
	return fs, func() (*config, error) {
		if c.cellKubeconfig == "" || c.options.HostName == "" || cpu == "" || memory == "" {
			return nil, errors.New("--cell-kubeconfig, --host-name, --cpu and --memory are required")
		}
		if c.options.MaxClockSkew < 0 {
			return nil, errors.New("--max-clock-skew must not be negative")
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
