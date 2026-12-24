// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/clientrate"
)

const (
	// DefaultResyncInterval is how often a bound instance's machine is observed.
	DefaultResyncInterval = 10 * time.Second
	// DefaultLeaseDuration is how long a Host stays live without a renewal.
	// The computelet renews every quarter of it.
	DefaultLeaseDuration = 40 * time.Second
	// DefaultCallTimeout is how long one ERI call of the instance reconciler may take.
	DefaultCallTimeout = 30 * time.Second
	// DefaultTerminatedGrace is how long a machine must stay TERMINATED
	// while it should run before the computelet asks central to recover it.
	DefaultTerminatedGrace = 30 * time.Second
	// DefaultMigrationPollInterval is how often a source's machine is
	// observed while its live migration runs.
	DefaultMigrationPollInterval = 500 * time.Millisecond
)

// Options configure one computelet, the agent of one host.
type Options struct {
	// HostName names the Host, its Lease, and the runtime.ectobase.dev/host
	// label value of the instances bound to it.
	HostName string
	// Resources are the cpu and memory the host offers to instances.
	Resources corev1.ResourceList
	// Labels are the host's topology labels. They must not set the labels
	// the computelet sets itself: the live-migration and migration-group labels its MachineRuntime's
	// capabilities give (see MigrationLabels).
	Labels map[string]string
	// Config reaches the cell.
	Config *rest.Config
	// MachineRuntime is the host's MachineRuntime endpoint, which also serves
	// Identity. Required.
	MachineRuntime grpc.ClientConnInterface
	// PluginDir is the directory of the host's plugin sockets
	// (DefaultPluginDir on a host), scanned every beat; empty scans none.
	// Each socket serves one plugin, the provider its Identity names, whose
	// services say whether it is a network or a volume plugin. The heartbeat
	// lists them on the Host (status.networkPlugins and volumePlugins).
	//
	// Each interface is attached, promoted and detached through its grant's
	// plugin only. Each volume grant is staged, before the machine is
	// created, through the one plugin that lists its connection's driver,
	// and is promoted and unstaged through the plugin that staged it. An
	// instance that needs a plugin the host lacks reports PluginUnavailable.
	PluginDir string
	// Plugins are plugin endpoints beside those of PluginDir, whose
	// connections the caller made: tests.
	Plugins []PluginEndpoint
	// ResyncInterval is how often a bound instance's machine is observed
	// (the ERI has no watch). Default DefaultResyncInterval.
	ResyncInterval time.Duration
	// MigrationPollInterval is how often a source's machine is observed
	// instead, while its live migration runs (see Migrating): the
	// lifecycle controller switches over, and the target's routes are
	// promoted, only once the source reports the migration Succeeded. It
	// never exceeds ResyncInterval. Default DefaultMigrationPollInterval.
	MigrationPollInterval time.Duration
	// LeaseDuration is the Host's Lease duration. Default DefaultLeaseDuration.
	LeaseDuration time.Duration
	// CallTimeout bounds every ERI call the instance reconciler makes, so a
	// wedged endpoint cannot hold a reconcile forever. Default
	// DefaultCallTimeout.
	CallTimeout time.Duration
	// TerminatedGrace is how long a machine must stay TERMINATED while it
	// should run (see Terminated) before the computelet asks central to recover
	// its instance (RecoveryRequested=True/Terminated); one that leaves the
	// state sooner is not reported. Default DefaultTerminatedGrace.
	TerminatedGrace time.Duration
	// LeaseNamespace holds the Host's Lease. Default
	// runtimev1alpha1.DefaultHostLeaseNamespace.
	LeaseNamespace string
	// MetricsBindAddress is where the computelet serves metrics; "0" or empty
	// disables them.
	MetricsBindAddress string
	// StorageAddresses are the host's storage-network (underlay) addresses,
	// each a plain global unicast IP in canonical form, never a CIDR, which
	// the Host reports in status.addresses. A lost host is fenced at them: a
	// backend cuts off every client there. Empty: the computelet reports the
	// host's global unicast addresses, detected every beat, which on a
	// multi-homed host include its other networks'; configure them in
	// production.
	StorageAddresses []string
	// HostLockFile is the host lock's file (see HostLock); Start takes the
	// lock before anything else and holds it until it returns. Empty takes
	// no lock: tests, and providers that run several hosts' computelets in
	// one process, each host's alone.
	HostLockFile string
	// JournalDir is the operation journal's directory (see Journal):
	// persistent across reboots, DefaultJournalDir on a host. Empty keeps the
	// journal in memory: tests only, as a journal that does not survive the
	// process proves nothing of the calls an earlier one made.
	JournalDir string
	// JournalFault, when set, is asked at each of the journal's fault
	// points (JournalFaultAppend, JournalFaultIntentRecorded, …), with the
	// entry of the call it is at (nil at a write's own points): an
	// error it returns fails that write, as a full filesystem does, or
	// stands for a crash there (cell allocation and fencing design §7 #38).
	// Tests only (internal/testenv); nil in production.
	JournalFault func(point string, entry *JournalEntry) error
	// BootID is the ID of the host's present boot: another one is a restart of
	// the host, which gives it another generation. Default the kernel's (see
	// BootID); set where several hosts run on one kernel, in tests.
	BootID string
	// MaxClockSkew is the clock skew assumed between this host and the
	// cell's broker: the cell's execution authority counts as expired this
	// long (plus cellauthority.Margin) before its validUntil. Default
	// cellauthority.DefaultMaxClockSkew.
	MaxClockSkew time.Duration
}

// PluginEndpoint is one plugin endpoint of the host, with its connection.
type PluginEndpoint struct {
	// Endpoint names it in the Host's plugin conditions and in logs.
	Endpoint string
	// Conn reaches it; it serves Identity too.
	Conn grpc.ClientConnInterface
}

// complete validates o and fills in its defaults.
func (o *Options) complete() error {
	var missing []string
	if o.HostName == "" {
		missing = append(missing, "HostName")
	}
	if o.Config == nil {
		missing = append(missing, "Config")
	}
	if o.MachineRuntime == nil {
		missing = append(missing, "MachineRuntime")
	}
	if len(missing) > 0 {
		return fmt.Errorf("computelet options: %s required", strings.Join(missing, ", "))
	}
	for _, key := range []string{runtimev1alpha1.LabelLiveMigration, runtimev1alpha1.LabelMigrationGroup} {
		if _, ok := o.Labels[key]; ok {
			return fmt.Errorf("computelet options: Labels must not set %s, which the computelet sets itself", key)
		}
	}
	seen := map[string]bool{}
	for i, ep := range o.Plugins {
		switch {
		case ep.Endpoint == "" || ep.Conn == nil:
			return fmt.Errorf("computelet options: Plugins[%d] needs an Endpoint and a Conn", i)
		case seen[ep.Endpoint]:
			return fmt.Errorf("computelet options: Plugins names %s twice", ep.Endpoint)
		}
		seen[ep.Endpoint] = true
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := o.Resources[name]; !ok || q.Sign() <= 0 {
			return fmt.Errorf("computelet options: Resources needs a positive %s", name)
		}
	}
	if o.ResyncInterval == 0 {
		o.ResyncInterval = DefaultResyncInterval
	}
	if o.MigrationPollInterval < 0 {
		return errors.New("computelet options: MigrationPollInterval must not be negative")
	}
	if o.MigrationPollInterval == 0 {
		o.MigrationPollInterval = DefaultMigrationPollInterval
	}
	if o.LeaseDuration == 0 {
		o.LeaseDuration = DefaultLeaseDuration
	}
	if o.LeaseDuration < time.Second {
		return errors.New("computelet options: LeaseDuration must be at least a second")
	}
	if o.CallTimeout < 0 {
		return errors.New("computelet options: CallTimeout must not be negative")
	}
	if o.CallTimeout == 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.TerminatedGrace < 0 {
		return errors.New("computelet options: TerminatedGrace must not be negative")
	}
	if o.TerminatedGrace == 0 {
		o.TerminatedGrace = DefaultTerminatedGrace
	}
	if o.BootID == "" {
		id, err := BootID()
		if err != nil {
			return fmt.Errorf("computelet options: %w", err)
		}
		o.BootID = id
	}
	if o.LeaseNamespace == "" {
		o.LeaseNamespace = runtimev1alpha1.DefaultHostLeaseNamespace
	}
	if o.MetricsBindAddress == "" {
		o.MetricsBindAddress = "0"
	}
	// The clients are rate limited explicitly, not at client-go's default of
	// 5 requests per second, unless the caller set a limit of its own.
	o.Config = rest.CopyConfig(o.Config)
	clientrate.Default(o.Config, clientrate.Host)
	if err := validateStorageAddresses(o.StorageAddresses); err != nil {
		return err
	}
	return nil
}

// hostLabels are the Host's labels: its topology labels.
func (o *Options) hostLabels() map[string]string {
	labels := maps.Clone(o.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	return labels
}
