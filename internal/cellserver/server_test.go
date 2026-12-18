// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellserver

import (
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	valid := func() Options {
		return Options{ClientCAFile: "/ca.crt", Pool: "pool-a", HostLabelKeys: []string{"zone", "topology.ectobase.dev/rack"},
			HostLeaseNamespace: "ectobase-system", HostLeaseDurationMin: 20 * time.Second, HostLeaseDurationMax: time.Minute}
	}
	for name, tt := range map[string]struct {
		mutate func(*Options)
		ok     bool
	}{
		"valid":              {func(*Options) {}, true},
		"min equals max":     {func(o *Options) { o.HostLeaseDurationMax = o.HostLeaseDurationMin }, true},
		"no client CA":       {func(o *Options) { o.ClientCAFile = "" }, false},
		"no pool":            {func(o *Options) { o.Pool = "" }, false},
		"invalid pool":       {func(o *Options) { o.Pool = "Pool.A" }, false},
		"invalid label key":  {func(o *Options) { o.HostLabelKeys = []string{"bad key"} }, false},
		"election namespace": {func(o *Options) { o.HostLeaseNamespace = "ectobase-election" }, false},
		"no lease namespace": {func(o *Options) { o.HostLeaseNamespace = "" }, false},
		"min above max":      {func(o *Options) { o.HostLeaseDurationMin = 2 * time.Minute }, false},
		"min below a second": {func(o *Options) { o.HostLeaseDurationMin = 500 * time.Millisecond }, false},
	} {
		o := valid()
		tt.mutate(&o)
		if err := o.validate(); (err == nil) != tt.ok {
			t.Errorf("%s: %v, want ok=%v", name, err, tt.ok)
		}
	}
}
