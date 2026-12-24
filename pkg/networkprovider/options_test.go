// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// noHooks are hooks that do nothing.
type noHooks struct{}

func (noHooks) Constrain(context.Context, *runtimev1alpha1.NetworkAttachment) ([]metav1.LabelSelector, bool, error) {
	return nil, false, nil
}
func (noHooks) Prepare(context.Context, *runtimev1alpha1.NetworkAttachment) ([]byte, error) {
	return nil, nil
}
func (noHooks) Release(context.Context, *runtimev1alpha1.NetworkAttachment) error { return nil }

func TestOptionsComplete(t *testing.T) {
	valid := func() Options {
		return Options{Plugin: "evpn", Hooks: noHooks{}, Config: &rest.Config{}, NetworkRuntime: fake.Serve(t, fake.NewNetworkRuntime().Register)}
	}
	o := valid()
	if err := o.complete(); err != nil {
		t.Fatal(err)
	}
	if o.ResyncInterval != DefaultResyncInterval || o.CallTimeout != DefaultCallTimeout ||
		o.LeaderElectionNamespace != DefaultLeaderElectionNamespace || o.MetricsBindAddress != "0" ||
		o.ProviderLeaseNamespace != runtimev1alpha1.DefaultProviderLeaseNamespace {
		t.Errorf("defaults: %+v", o)
	}
	if DefaultResyncInterval != 10*time.Second || DefaultCallTimeout != 30*time.Second {
		t.Errorf("default resync %v, call timeout %v", DefaultResyncInterval, DefaultCallTimeout)
	}
	if o.managerOptions(runtime.NewScheme()).Cache.NewInformer == nil {
		t.Error("the informers are client-go's, which may wait a minute after an outage")
	}

	for name, tc := range map[string]struct {
		mutate func(*Options)
		want   string
	}{
		"no plugin":         {func(o *Options) { o.Plugin = "" }, "Plugin"},
		"no hooks":          {func(o *Options) { o.Hooks = nil }, "Hooks"},
		"no config":         {func(o *Options) { o.Config = nil }, "Config"},
		"no runtime":        {func(o *Options) { o.NetworkRuntime = nil }, "NetworkRuntime"},
		"plugin not a name": {func(o *Options) { o.Plugin = "Evpn_Plugin" }, "Plugin"},
		"negative timeout":  {func(o *Options) { o.CallTimeout = -time.Second }, "CallTimeout"},
		"a cell without hosts": {func(o *Options) {
			o.Cells = []providercell.Cell{{Name: "a", UID: "u", Config: &rest.Config{}}}
		}, "Cells"},
	} {
		o := valid()
		tc.mutate(&o)
		if err := o.complete(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: complete() = %v, want an error naming %s", name, err, tc.want)
		}
	}
}
