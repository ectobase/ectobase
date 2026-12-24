// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/pkg/providercell"
)

func validOptions(t *testing.T) Options {
	return Options{
		Pool:          "vpool-a",
		Provisioner:   "ceph.ectobase.dev",
		Capacity:      resource.MustParse("10Ti"),
		Config:        &rest.Config{},
		VolumeRuntime: fake.Serve(t, fake.NewVolumeRuntime().Register),
	}
}

func TestOptionsDefaults(t *testing.T) {
	o := validOptions(t)
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if o.ResyncInterval != DefaultResyncInterval || o.CallTimeout != DefaultCallTimeout {
		t.Errorf("resync %v, call timeout %v", o.ResyncInterval, o.CallTimeout)
	}
	if o.LeaderElectionNamespace != DefaultLeaderElectionNamespace || o.MetricsBindAddress != "0" {
		t.Errorf("leader election namespace %q, metrics %q", o.LeaderElectionNamespace, o.MetricsBindAddress)
	}
	if o.ReachableFrom == nil || len(o.ReachableFrom.MatchLabels) != 0 || len(o.ReachableFrom.MatchExpressions) != 0 {
		t.Errorf("reachableFrom %v, want the empty selector: every ComputeCell", o.ReachableFrom)
	}

	mo := o.managerOptions(runtime.NewScheme())
	if !mo.LeaderElection || mo.LeaderElectionID != "volumeprovider-vpool-a.storage.ectobase.dev" || mo.LeaderElectionNamespace != DefaultLeaderElectionNamespace {
		t.Errorf("leader election %v %q %q, want on by default", mo.LeaderElection, mo.LeaderElectionID, mo.LeaderElectionNamespace)
	}
	if mo.Controller.SkipNameValidation == nil || !*mo.Controller.SkipNameValidation {
		t.Error("several volumeproviders per process need SkipNameValidation")
	}
	if mo.Cache.NewInformer == nil {
		t.Error("the informers are client-go's, which may wait a minute after an outage")
	}

	o.DisableLeaderElection = true
	if o.managerOptions(runtime.NewScheme()).LeaderElection {
		t.Error("DisableLeaderElection left leader election on")
	}
}

func TestOptionsRejects(t *testing.T) {
	tests := map[string]struct {
		mutate func(*Options)
		want   string
	}{
		"no pool":               {func(o *Options) { o.Pool = "" }, "Pool"},
		"pool not a label":      {func(o *Options) { o.Pool = "Pool.A" }, "Pool"},
		"no provisioner":        {func(o *Options) { o.Provisioner = "" }, "Provisioner"},
		"no config":             {func(o *Options) { o.Config = nil }, "Config"},
		"no volume runtime":     {func(o *Options) { o.VolumeRuntime = nil }, "VolumeRuntime"},
		"no capacity":           {func(o *Options) { o.Capacity = resource.Quantity{} }, "Capacity"},
		"negative call timeout": {func(o *Options) { o.CallTimeout = -time.Second }, "CallTimeout"},
		"a cell without hosts": {func(o *Options) {
			o.Cells = []providercell.Cell{{Name: "a", UID: "u", Config: &rest.Config{}}}
		}, "Cells"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			o := validOptions(t)
			tt.mutate(&o)
			err := o.complete()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("complete() = %v, want an error naming %s", err, tt.want)
			}
		})
	}
}
