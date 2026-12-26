// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// TestACheckAndWhatIsKnownAfterIt: a failed check takes the readiness and nothing else.
// What the backend supports is the word of the last one that passed. One that does not
// advertise delegation fails, and says so on the NetworkPlugin (PluginStatus).
func TestACheckAndWhatIsKnownAfterIt(t *testing.T) {
	backend := fake.NewNetworkRuntime()
	backend.SetUnready(true)
	e := &endpoint{conn: fake.Serve(t, backend.Register), interval: 10 * time.Millisecond, timeout: 10 * time.Second}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	// checked waits until the endpoint is ready or not, and wants the rest then and
	// some checks later.
	checked := func(when string, ready, subjects, known bool) {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); e.Ready() != ready; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%s: ready is still %t", when, !ready)
			}
		}
		for range 2 {
			if s, k := e.fencesSubjects(); e.Ready() != ready || s != subjects || k != known {
				t.Fatalf("%s: ready %t, fences subjects %t, known %t; want %t, %t, %t", when, e.Ready(), s, k, ready, subjects, known)
			}
			time.Sleep(10 * e.interval)
		}
	}
	checked("before a check passed", false, false, false)
	backend.SetUnready(false)
	checked("after a check that passed", true, true, true)
	backend.SetUnready(true)
	checked("after a failed check", false, true, true)
	backend.SetCapability(capability.SubjectFencing, "")
	backend.SetCapability(capability.Delegation, "")
	backend.SetUnready(false)
	checked("while it does not advertise delegation", false, true, true)
	if _, err := checkEndpoint(t.Context(), e.conn); err == nil || !strings.Contains(err.Error(), capability.Delegation) {
		t.Errorf("a check without delegation: %v", err)
	}
	backend.SetCapability(capability.Delegation, "true")
	checked("after one that passed again", true, false, true)
}

// TestShowEndpointRegistration: once the endpoint is back, a grant that showed the
// outage waits again, but one of an earlier registration is left to refuse: central
// admits no other write of it.
func TestShowEndpointRegistration(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{networkingv1alpha1.AddToScheme, runtimev1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	for registration, want := range map[types.UID]string{"now": runtimev1alpha1.ReasonPending, "before": runtimev1alpha1.ReasonProviderUnavailable} {
		na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.eth0", UID: "g"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: registration},
				Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 1005}}}
		for typ, reason := range map[string]string{runtimev1alpha1.ConditionReady: runtimev1alpha1.ReasonProviderUnavailable,
			runtimev1alpha1.ConditionDelegated: runtimev1alpha1.ReasonProviderNotReady} {
			meta.SetStatusCondition(&na.Status.Conditions, metav1.Condition{Type: typ, Status: metav1.ConditionFalse, Reason: reason})
		}
		c := crfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(na).
			WithObjects(na, &networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: "evpn", UID: "now"}}).Build()
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(na), na); err != nil {
			t.Fatal(err)
		}
		r := &grantReconciler{Client: c, reader: c, plugin: "evpn"}
		if err := r.showEndpoint(t.Context(), na, true); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(na), na); err != nil {
			t.Fatal(err)
		}
		if got := meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionReady); got == nil || got.Reason != want {
			t.Errorf("a grant of the registration %q: %+v, want %s", registration, got, want)
		}
		if meta.FindStatusCondition(na.Status.Conditions, runtimev1alpha1.ConditionDelegated) == nil && registration == "before" {
			t.Error("the condition of an earlier registration's grant is taken away")
		}
	}
}

// TestABackendThatIsAwaySaysItselfWhy: whether it fences by subject is known from the last
// check that passed, so the report on a host carries the backend's own answer while its
// endpoint is not ready, and not that nobody could ask it.
func TestABackendThatIsAwaySaysItselfWhy(t *testing.T) {
	backend := fake.NewNetworkRuntime()
	opts := Options{NetworkRuntime: fake.Serve(t, backend.Register), CallTimeout: 10 * time.Second}
	eps := &endpoint{conn: opts.NetworkRuntime}
	ask := assess(opts, eps, networkruntimev1alpha1.NewNetworkRuntimeClient(opts.NetworkRuntime))
	hosts := func() []*corev1alpha1.HostTarget {
		return []*corev1alpha1.HostTarget{{Host: &corev1alpha1.HostIncarnation{Name: "h", Uid: "u"}, Addresses: []string{"10.0.0.1"}}}
	}
	answer := func(when string, ready bool, reason string) {
		t.Helper()
		got, err := ask(t.Context(), hosts())
		if err != nil || len(got) != 1 || got[0].GetReady() != ready || got[0].GetReadyReason() != reason {
			t.Fatalf("%s: %v, %v; want ready %t %q", when, got, err, ready, reason)
		}
		if a := backend.Hosts.Assessed("")[0].GetAddresses(); len(a) != 1 {
			t.Errorf("%s: a backend that fences by subject was not told the host's addresses", when)
		}
	}
	answer("before the first check, which it asks for itself", true, "")

	caps, err := computelet.CheckEndpoint(t.Context(), eps.conn, networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName)
	if err != nil {
		t.Fatal(err)
	}
	eps.caps.Store(&caps)
	backend.SetAway(true)
	answer("away", false, runtimev1alpha1.ReasonProviderUnavailable)
	backend.SetAway(false)
	answer("back", true, "")

	eps.caps.Store(nil)
	backend.SetAway(true)
	if got, err := ask(t.Context(), hosts()); err == nil {
		t.Errorf("before a check passed nobody knows what it can do: %v", got)
	}
}
