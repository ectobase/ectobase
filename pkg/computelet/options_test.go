// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// nopConn is a non-nil connection; options validation never dials it.
type nopConn struct{ grpc.ClientConnInterface }

func validOptions() Options {
	return Options{
		HostName: "host-1",
		Resources: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("8Gi"),
		},
		Labels:         map[string]string{"zone": "a"},
		Config:         &rest.Config{},
		MachineRuntime: nopConn{},
	}
}

func TestOptionsDefaults(t *testing.T) {
	o := validOptions()
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if o.ResyncInterval != 10*time.Second || o.LeaseDuration != 40*time.Second ||
		o.RestageInterval != time.Minute ||
		o.LeaseNamespace != runtimev1alpha1.DefaultHostLeaseNamespace || o.MetricsBindAddress != "0" ||
		o.CallTimeout != 30*time.Second || o.TerminatedGrace != DefaultTerminatedGrace || DefaultTerminatedGrace != 30*time.Second ||
		o.MigrationPollInterval != DefaultMigrationPollInterval || DefaultMigrationPollInterval != 500*time.Millisecond {
		t.Fatalf("defaults not applied: %+v", o)
	}
	if o.ProbePeriod != 10*time.Second || o.ProbeTimeout != 10*time.Second || o.ProbeFailureThreshold != 3 || o.RuntimeStallThreshold != 3 {
		t.Fatalf("the probe's defaults are not applied: %+v", o)
	}
	labels := o.hostLabels()
	if labels["zone"] != "a" || len(labels) != 1 {
		t.Fatalf("hostLabels = %v, want the topology labels only", labels)
	}
}

func TestOptionsValidation(t *testing.T) {
	tests := map[string]func(*Options){
		"no host name":           func(o *Options) { o.HostName = "" },
		"no config":              func(o *Options) { o.Config = nil },
		"no MachineRuntime":      func(o *Options) { o.MachineRuntime = nil },
		"no cpu":                 func(o *Options) { delete(o.Resources, corev1.ResourceCPU) },
		"zero memory":            func(o *Options) { o.Resources[corev1.ResourceMemory] = resource.MustParse("0") },
		"sub-second lease":       func(o *Options) { o.LeaseDuration = 500 * time.Millisecond },
		"negative probe period":  func(o *Options) { o.ProbePeriod = -time.Second },
		"negative probe timeout": func(o *Options) { o.ProbeTimeout = -time.Second },
		"negative threshold":     func(o *Options) { o.RuntimeStallThreshold = -1 },
		"negative failures":      func(o *Options) { o.ProbeFailureThreshold = -1 },
		"a period as long as the lease": func(o *Options) {
			o.ProbePeriod, o.ProbeTimeout = 40*time.Second, time.Second
		},
		"a timeout too long for the lease":      func(o *Options) { o.ProbeTimeout = 15 * time.Second },
		"a lease too short for the period":      func(o *Options) { o.LeaseDuration, o.ProbePeriod = 30*time.Second, 10*time.Second },
		"negative call timeout":                 func(o *Options) { o.CallTimeout = -time.Second },
		"negative terminated grace":             func(o *Options) { o.TerminatedGrace = -time.Second },
		"negative migration poll interval":      func(o *Options) { o.MigrationPollInterval = -time.Second },
		"negative restage interval":             func(o *Options) { o.RestageInterval = -time.Second },
		"a live-migration label":                func(o *Options) { o.Labels[runtimev1alpha1.LabelLiveMigration] = "true" },
		"a migration-group label":               func(o *Options) { o.Labels[runtimev1alpha1.LabelMigrationGroup] = "g1" },
		"a storage address that is a host name": func(o *Options) { o.StorageAddresses = []string{"storage-1.example"} },
		"a storage address with a port":         func(o *Options) { o.StorageAddresses = []string{"10.0.0.1:6789"} },
		"more storage addresses than a host has": func(o *Options) {
			for i := range 17 {
				o.StorageAddresses = append(o.StorageAddresses, fmt.Sprintf("10.0.0.%d", i+1))
			}
		},
		"a storage address twice":          func(o *Options) { o.StorageAddresses = []string{"10.0.0.1", "10.0.0.1"} },
		"a storage address not canonical":  func(o *Options) { o.StorageAddresses = []string{"fd00:0::1"} },
		"a storage address that is a CIDR": func(o *Options) { o.StorageAddresses = []string{"10.0.0.0/24"} },
		"a storage address that is a /32":  func(o *Options) { o.StorageAddresses = []string{"10.0.0.1/32"} },
		"the unspecified storage address":  func(o *Options) { o.StorageAddresses = []string{"::"} },
		"a loopback storage address":       func(o *Options) { o.StorageAddresses = []string{"127.0.0.1"} },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			o := validOptions()
			mutate(&o)
			if err := o.complete(); err == nil || !strings.Contains(err.Error(), "computelet options") {
				t.Fatalf("complete() = %v, want a computelet options error", err)
			}
		})
	}
}

// TestOptionsProbe: what is not set follows from the Lease, so any Lease alone is fine.
func TestOptionsProbe(t *testing.T) {
	for name, tc := range map[string]struct{ lease, period, timeout, wantPeriod, wantTimeout time.Duration }{
		"a short lease":     {lease: 20 * time.Second, wantPeriod: 5 * time.Second, wantTimeout: 5 * time.Second},
		"the period alone":  {lease: 40 * time.Second, period: 5 * time.Second, wantPeriod: 5 * time.Second, wantTimeout: 5 * time.Second},
		"the timeout alone": {lease: 40 * time.Second, timeout: 14 * time.Second, wantPeriod: 10 * time.Second, wantTimeout: 14 * time.Second},
		"both":              {lease: 40 * time.Second, period: 20 * time.Second, timeout: 5 * time.Second, wantPeriod: 20 * time.Second, wantTimeout: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			o := validOptions()
			o.LeaseDuration, o.ProbePeriod, o.ProbeTimeout = tc.lease, tc.period, tc.timeout
			if err := o.complete(); err != nil {
				t.Fatal(err)
			}
			if o.ProbePeriod != tc.wantPeriod || o.ProbeTimeout != tc.wantTimeout {
				t.Fatalf("period %s, timeout %s; want %s and %s", o.ProbePeriod, o.ProbeTimeout, tc.wantPeriod, tc.wantTimeout)
			}
		})
	}
}

func TestOptionsAcceptStorageAddresses(t *testing.T) {
	o := validOptions()
	o.StorageAddresses = []string{"10.0.0.1", "fd00::1", "192.168.10.7"}
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
}

func TestOptionsPlugins(t *testing.T) {
	o := validOptions()
	o.Plugins = []PluginEndpoint{{Endpoint: "unix:///run/a.sock", Conn: nopConn{}}, {Endpoint: "unix:///run/b.sock", Conn: nopConn{}}}
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	for name, eps := range map[string][]PluginEndpoint{
		"no endpoint name": {{Conn: nopConn{}}},
		"no connection":    {{Endpoint: "unix:///run/a.sock"}},
		"twice":            {{Endpoint: "unix:///run/a.sock", Conn: nopConn{}}, {Endpoint: "unix:///run/a.sock", Conn: nopConn{}}},
	} {
		o := validOptions()
		o.Plugins = eps
		if err := o.complete(); err == nil || !strings.Contains(err.Error(), "Plugins") {
			t.Errorf("%s: %v, want an error naming Plugins", name, err)
		}
	}
}
