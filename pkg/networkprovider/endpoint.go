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
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// endpointsRetry is how soon a grant or Fence is reconciled again while the
// backend's endpoint is not ready.
const endpointsRetry = time.Second

// endpoint checks the backend's NetworkRuntime endpoint (see checkEndpoint) when the
// networkprovider starts and every interval after, and reports the outcome on its
// NetworkPlugin's status (PluginStatus). Grants and Fences are reconciled
// only while the last check passed. It runs only while the networkprovider
// leads.
//
// The cells' side has one of its own, which runs as long as the process and
// reports nothing: central's runs while central is there.
type endpoint struct {
	// client writes the NetworkPlugin's status; nil on the cells' side.
	client client.Client
	// reader reads the NetworkPlugin past the cache.
	reader            client.Reader
	plugin            string
	conn              grpc.ClientConnInterface
	interval, timeout time.Duration
	// ready: the last check passed.
	ready atomic.Bool
	// caps are what the endpoint advertised at the last check that passed; nil
	// before the first.
	caps atomic.Pointer[map[string]string]
}

// Ready reports whether the last check passed; false before the first.
func (e *endpoint) Ready() bool { return e.ready.Load() }

// fencesSubjects reports whether the backend advertised subject-fencing at the last
// check that passed. A failed check says nothing of what the backend supports. known is
// false before the first one that passed.
func (e *endpoint) fencesSubjects() (subjects, known bool) {
	caps := e.caps.Load()
	if caps == nil {
		return false, false
	}
	return (*caps)[capability.SubjectFencing] == "true", true
}

// Start checks the endpoint until ctx is done.
func (e *endpoint) Start(ctx context.Context) error {
	log := ctrl.Log.WithName("networkprovider-endpoint")
	for {
		cctx, cancel := context.WithTimeout(ctx, e.timeout)
		caps, err := checkEndpoint(cctx, e.conn)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Info("the NetworkRuntime endpoint failed its check", "error", err.Error())
		}
		if err == nil {
			e.caps.Store(&caps)
		}
		e.ready.Store(err == nil)
		if ctx.Err() == nil && e.client != nil {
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

// checkEndpoint checks the Identity of the endpoint at conn: the contract version, the
// NetworkRuntime service, and delegation (cellconn.CheckDelegation). It returns its
// capabilities.
func checkEndpoint(ctx context.Context, conn grpc.ClientConnInterface) (map[string]string, error) {
	caps, err := computelet.CheckEndpoint(ctx, conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return nil, err
	}
	return caps, cellconn.CheckDelegation(caps)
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
		if caps[capability.SubjectFencing] == "true" {
			s.Capabilities = append(s.Capabilities, networkingv1alpha1.NetworkPluginCapabilitySubjectFencing)
		}
	}
	meta.SetStatusCondition(&s.Conditions, ready)
	return s
}
