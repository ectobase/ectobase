// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	wedged := fake.NewNetworkPlugin()
	wedged.Provider = "wedged.test"
	const lease = 800 * time.Millisecond
	h := &heartbeat{opts: Options{LeaseDuration: lease, NetworkPlugins: []NetworkPluginEndpoint{
		{Endpoint: "wedged", Conn: wedgedInfo{fake.Serve(t, wedged.Register)}},
		{Endpoint: "healthy", Conn: fake.Serve(t, healthy.Register)},
	}}}
	caps := map[string]string{"eri.ectobase.dev/device-kinds": corev1alpha1.DeviceKind_DEVICE_KIND_TAP.String()}

	start := time.Now()
	plugins, ready := h.networkPlugins(t.Context(), caps, nil)
	if took := time.Since(start); took > lease/4+lease/8 {
		t.Errorf("the beat's probes took %v, past their budget of %v", took, lease/4)
	}
	if len(plugins) != 1 || plugins[0].Name != "healthy.test" {
		t.Errorf("plugins %+v, want healthy.test alone", plugins)
	}
	if ready.Status != metav1.ConditionFalse || ready.Reason != runtimev1alpha1.ReasonPluginUnavailable || !strings.Contains(ready.Message, "socket wedged") {
		t.Errorf("NetworkPluginsReady = %+v, want False/PluginUnavailable naming socket wedged", ready)
	}
}
