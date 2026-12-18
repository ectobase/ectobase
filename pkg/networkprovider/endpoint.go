// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	ctrl "sigs.k8s.io/controller-runtime"

	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// endpointsRetry is how soon a grant or Fence is reconciled again while the
// backend's endpoint is not ready.
const endpointsRetry = time.Second

// endpoint checks the backend's NetworkRuntime endpoint (its Identity: the
// contract version and the NetworkRuntime service) when the networkprovider
// starts and every interval after. Grants and Fences are reconciled only
// while the last check passed. It runs only while the networkprovider leads.
type endpoint struct {
	conn              grpc.ClientConnInterface
	interval, timeout time.Duration
	ready             atomic.Bool
}

// Ready reports whether the last check passed; false before the first.
func (e *endpoint) Ready() bool { return e.ready.Load() }

// Start checks the endpoint until ctx is done.
func (e *endpoint) Start(ctx context.Context) error {
	log := ctrl.Log.WithName("networkprovider-endpoint")
	for {
		cctx, cancel := context.WithTimeout(ctx, e.timeout)
		_, err := computelet.CheckEndpoint(cctx, e.conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Info("the NetworkRuntime endpoint failed its check", "error", err.Error())
		}
		e.ready.Store(err == nil)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(e.interval):
		}
	}
}
