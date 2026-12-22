// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// endpointsRetry is how soon a grant or Fence is reconciled again while the
// backend's endpoint is not ready.
const endpointsRetry = time.Second

// endpoint checks the backend's NetworkRuntime endpoint (its Identity: the
// contract version and the NetworkRuntime service) when the networkprovider
// starts and every interval after, and reports the outcome on its
// NetworkPlugin's status (PluginStatus). Grants and Fences are reconciled
// only while the last check passed. It runs only while the networkprovider
// leads.
type endpoint struct {
	client client.Client
	// reader reads the NetworkPlugin past the cache.
	reader            client.Reader
	plugin            string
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
		caps, err := computelet.CheckEndpoint(cctx, e.conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Info("the NetworkRuntime endpoint failed its check", "error", err.Error())
		}
		e.ready.Store(err == nil)
		if ctx.Err() == nil {
			if rerr := e.report(ctx, caps, err); rerr != nil {
				log.Error(rerr, "reporting the status of the NetworkPlugin", "plugin", e.plugin)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(e.interval):
		}
	}
}

// report writes the NetworkPlugin's status after a check, when it changed;
// the next check tries a failed write again. A plugin that is not
// registered has no status.
func (e *endpoint) report(ctx context.Context, caps map[string]string, checkErr error) error {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	p := &networkingv1alpha1.NetworkPlugin{}
	if err := e.reader.Get(ctx, client.ObjectKey{Name: e.plugin}, p); err != nil {
		return client.IgnoreNotFound(err)
	}
	want := PluginStatus(p, caps, checkErr, metav1.Now())
	if equality.Semantic.DeepEqual(p.Status, want) {
		return nil
	}
	p.Status = want
	return client.IgnoreNotFound(e.client.Status().Update(ctx, p, client.FieldOwner(FieldManager)))
}

// PluginStatus is the whole status the networkprovider reports for p after
// an endpoint check that gave the capabilities caps, or failed with
// checkErr. A failed check changes only Ready: the capabilities stay the
// last ones the endpoint advertised.
func PluginStatus(p *networkingv1alpha1.NetworkPlugin, caps map[string]string, checkErr error, now metav1.Time) networkingv1alpha1.NetworkPluginStatus {
	s := *p.Status.DeepCopy()
	ready := metav1.Condition{Type: networkingv1alpha1.ConditionNetworkPluginReady, ObservedGeneration: p.Generation, LastTransitionTime: now}
	if checkErr != nil {
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, networkingv1alpha1.ReasonEndpointsUnavailable, fmt.Sprintf("NetworkRuntime endpoint: %v", checkErr)
	} else {
		ready.Status, ready.Reason, ready.Message = metav1.ConditionTrue, networkingv1alpha1.ReasonReady, "the NetworkRuntime endpoint passed its probe and contract check"
		s.Capabilities = nil
		if caps[capability.AddressFencing] == "true" {
			s.Capabilities = []string{networkingv1alpha1.NetworkPluginCapabilityAddressFencing}
		}
	}
	meta.SetStatusCondition(&s.Conditions, ready)
	return s
}
