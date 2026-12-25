// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
)

func TestLeaseSeconds(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want int32
	}{
		{40 * time.Second, 40},
		{1500 * time.Millisecond, 2},
		{time.Second + time.Nanosecond, 2},
		{time.Second, 1},
		{time.Millisecond, 1},
		{0, 1},
	}
	for _, tt := range tests {
		if got := leaseSeconds(tt.d); got != tt.want {
			t.Errorf("leaseSeconds(%v) = %d, want %d", tt.d, got, tt.want)
		}
	}
}

// wedgedInfo is a client connection whose Identity GetInfo blocks until its
// context is done, as a wedged plugin socket's would.
type wedgedInfo struct{ grpc.ClientConnInterface }

func (c wedgedInfo) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if method == identityv1alpha1.Identity_GetInfo_FullMethodName {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// A wedged plugin socket costs only itself: every socket is probed at once,
// each within the beat's budget, so a healthy plugin is still advertised and
// the beat ends within its budget.
func TestNetworkPluginsProbesEachSocketOnItsOwn(t *testing.T) {
	healthy := fake.NewNetworkPlugin()
	healthy.Provider = "healthy.test"
	wedged1, wedged2 := fake.NewNetworkPlugin(), fake.NewNetworkPlugin()
	wedged1.Provider, wedged2.Provider = "wedged1.test", "wedged2.test"
	// Each socket's budget is lease/4. Two wedged sockets probed one after
	// the other would take twice that, lease/2; probed at once, about one
	// budget. The bound leaves a budget's slack for a loaded -race run.
	const lease = 2 * time.Second
	h := &heartbeat{opts: Options{LeaseDuration: lease, CallTimeout: lease}, journal: OpenJournal(""), eps: &endpoints{}, sockets: newPluginSockets("", []PluginEndpoint{
		{Endpoint: "wedged1", Conn: wedgedInfo{fake.Serve(t, wedged1.Register)}},
		{Endpoint: "healthy", Conn: fake.Serve(t, healthy.Register)},
		{Endpoint: "wedged2", Conn: wedgedInfo{fake.Serve(t, wedged2.Register)}},
	})}
	caps := map[string]string{"eri.ectobase.dev/device-kinds": corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String()}

	start := time.Now()
	found := h.checkPlugins(t.Context(), caps, nil)
	plugins, ready := found.network, found.networkReady
	if took := time.Since(start); took >= lease/2 {
		t.Errorf("the beat's probes took %v, as long as two wedged sockets probed one after the other (%v): they are not probed at once", took, lease/2)
	}
	if len(plugins) != 1 || plugins[0].Name != "healthy.test" {
		t.Errorf("plugins %+v, want healthy.test alone", plugins)
	}
	if ready.Status != metav1.ConditionFalse || ready.Reason != runtimev1alpha1.ReasonPluginUnavailable ||
		!strings.Contains(ready.Message, "socket wedged1") || !strings.Contains(ready.Message, "socket wedged2") {
		t.Errorf("NetworkPluginsReady = %+v, want False/PluginUnavailable naming sockets wedged1 and wedged2", ready)
	}
}

// A beat that fails to read the Host or to apply it takes the host's
// readiness, and keeps what the last beat found: the device kinds and the
// network plugins. A pass that read the host ready before the failed beat
// then still finds its plugins, rather than taking them all for gone.
func TestAFailedBeatKeepsTheHostsPlugins(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("the apiserver is unreachable")
	tests := []struct {
		name  string
		check bool
		funcs interceptor.Funcs
	}{
		{"applying the Host", true, interceptor.Funcs{
			Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
				return failed
			},
		}},
		{"reading the migration labels", false, interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return failed
			},
		}},
		{"reading which CAs the cell counts on", true, interceptor.Funcs{
			Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
				if _, ok := obj.(*runtimev1alpha1.CellIdentity); !ok {
					t.Errorf("read %T, want nothing after the CellIdentity", obj)
				}
				return failed
			},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			machines := fake.NewMachineRuntime()
			runtimeConn := fake.Serve(t, machines.Register)
			if !tt.check {
				runtimeConn = wedgedInfo{runtimeConn}
			}
			plugin := fake.NewNetworkPlugin()
			plugin.Provider = "evpn"
			conn := fake.Serve(t, plugin.Register)
			eps := &endpoints{}
			eps.set(true, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP},
				map[string]pluginConn{"evpn": tapPlugin("evpn", conn)}, nil)
			c := crfake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(tt.funcs).Build()
			h := &heartbeat{
				client: c, reader: c,
				opts: Options{HostName: testHost, LeaseDuration: 400 * time.Millisecond, MachineRuntime: runtimeConn,
					StorageAddresses: []string{"10.0.0.1"}},
				eps:     eps,
				runtime: runtimeSocket(runtimeConn),
				sockets: newPluginSockets("", []PluginEndpoint{{Endpoint: "evpn", Conn: conn}}),
				eri:     NewSession(OpenJournal("")),
				journal: OpenJournal(""),
			}

			if err := h.beat(t.Context()); err != nil {
				t.Fatalf("a failed beat ends the session: %v", err)
			}
			if eps.Ready() {
				t.Error("the host is ready after a failed beat")
			}
			if _, ok := eps.Plugin("evpn"); !ok {
				t.Error("a failed beat dropped the plugin evpn")
			}
			if kinds := eps.DeviceKinds(); !slices.Equal(kinds, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP}) {
				t.Errorf("device kinds %v after a failed beat, want TAP kept", kinds)
			}
		})
	}
}
