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

func validOptions(t *testing.T) Options {
	return Options{Plugin: "evpn", Hooks: noHooks{}, Config: &rest.Config{}, NetworkRuntime: fake.Serve(t, fake.NewNetworkRuntime().Register)}
}

func TestOptionsComplete(t *testing.T) {
	o := validOptions(t)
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
	if o.managerOptions(t.Context(), runtime.NewScheme()).Cache.NewInformer == nil {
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
	} {
		o := validOptions(t)
		tc.mutate(&o)
		if err := o.complete(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: complete() = %v, want an error naming %s", name, err, tc.want)
		}
	}
}

// A networkprovider is made while central is away. It waits for it once it runs, and ends when
// it is told to.
func TestWithoutCentral(t *testing.T) {
	o := validOptions(t)
	o.Config.Host = "https://127.0.0.1:1" // nobody listens there
	p, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- p.Start(ctx) }()
	select {
	case err := <-ended:
		t.Fatalf("it ended by itself: %v", err)
	case <-time.After(time.Second):
	}
	cancel()
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("it was told to end: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Error("it still runs")
	}
}
