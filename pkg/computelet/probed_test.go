// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// failingConn answers every call with err, while it is set.
type failingConn struct {
	grpc.ClientConnInterface
	err error
}

func (c *failingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if c.err != nil {
		return c.err
	}
	return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// TestTheHostIsReadyUntilTheThresholdOfProbes: the Host, and what the computelet reports of
// the runtime, stay Ready until the threshold of probes in a row failed, and what does not
// pass by itself counts at once. The Lease and the instance reconciler go by each probe.
func TestTheHostIsReadyUntilTheThresholdOfProbes(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := errors.Join(runtimev1alpha1.AddToScheme(scheme), coordinationv1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	const service = "ectobase.eri.machine.v1alpha1.MachineRuntime"
	away := status.Error(codes.Unavailable, "connection refused")
	type step struct {
		name  string
		err   error
		down  bool   // it says that it is not ready
		is    string // its provider, a.test if empty
		other bool   // it serves something else
		stall bool   // it does not list its machines
		ready bool   // the Host is Ready
	}
	passes := step{name: "it passes", ready: true}
	for name, steps := range map[string][]step{
		"after a start": {{name: "it fails", err: away}, {name: "it fails", err: away}, passes, {name: "it fails", err: away, ready: true}},
		"it does not answer": {passes, {name: "one", err: away, ready: true}, {name: "two", err: away, ready: true},
			{name: "three", err: away}, {name: "four", err: away}, passes, {name: "one again", err: away, ready: true}},
		"it is not ready": {passes, {name: "one", down: true, ready: true}, {name: "two", down: true, ready: true}, {name: "three", down: true}, passes},
		"never enough in a row": {passes, {name: "one", err: away, ready: true}, {name: "two", down: true, ready: true}, passes,
			{name: "one", err: away, ready: true}, {name: "two", err: away, ready: true}, passes},
		"another service":           {passes, {name: "another", other: true}, {name: "away", err: away}, passes},
		"another, not ready":        {passes, {name: "another", other: true, down: true}},
		"no Identity":               {passes, {name: "another", err: status.Error(codes.Unimplemented, "unknown service")}},
		"another runtime, starting": {passes, {name: "another", is: "b.test", down: true}, {name: "it is ready", is: "b.test", ready: true}},
		"a stall beside a failure":  {passes, {name: "stalled", stall: true}, {name: "stalled, and away", err: away, stall: true}},
	} {
		t.Run(name, func(t *testing.T) {
			machines := fake.NewMachineRuntime()
			conn := &failingConn{ClientConnInterface: fake.Serve(t, machines.Register)}
			var host, report metav1.ConditionStatus
			leases := 0
			readyOf := func(cs []metav1ac.ConditionApplyConfiguration, kind string, to *metav1.ConditionStatus) {
				if i := slices.IndexFunc(cs, func(c metav1ac.ConditionApplyConfiguration) bool { return *c.Type == kind }); i >= 0 {
					*to = *cs[i].Status
				}
			}
			c := crfake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
				Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
					switch o := obj.(type) {
					case *runtimeac.HostApplyConfiguration:
						o.WithUID("uid-h").WithResourceVersion("1").WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName("g1").WithBootID("boot-1")))
					case *coordinationv1ac.LeaseApplyConfiguration:
						leases++
					}
					return nil
				},
				SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
					switch o := obj.(type) {
					case *runtimeac.HostApplyConfiguration:
						readyOf(o.Status.Conditions, runtimev1alpha1.ConditionReady, &host)
					case *runtimeac.HostProviderStatusApplyConfiguration:
						readyOf(o.Status.Conditions, runtimev1alpha1.ConditionProviderReady, &report)
					}
					return nil
				},
			}).Build()
			journal := OpenJournal("")
			h := &heartbeat{client: c, reader: c, eps: &endpoints{}, runtime: runtimeSocket(conn), sockets: newPluginSockets("", nil), session: "s1", hostUID: "uid-h", cellUID: "uid-c",
				opts: Options{HostName: testHost, BootID: "boot-1", LeaseDuration: time.Minute, ProbeTimeout: time.Minute, CallTimeout: time.Minute, ProbeFailureThreshold: 3, RuntimeStallThreshold: 1,
					MachineRuntime: conn, StorageAddresses: []string{"10.0.0.1"}},
				eri: NewSession(journal), journal: journal, machines: machinev1alpha1.NewMachineRuntimeClient(conn)}
			for i, s := range steps {
				provider, services := "a.test", []string{service}
				if s.is != "" {
					provider = s.is
				}
				if s.other {
					services = nil
				}
				machines.SetIdentity(provider, services)
				machines.SetUnready(s.down)
				conn.err = s.err
				if h.eps.answered(); s.stall {
					h.eps.listTimedOut()
				}
				leases = 0
				if err := h.beat(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := metav1.ConditionFalse
				if s.ready {
					want = metav1.ConditionTrue
				}
				if host != want || report != want {
					t.Errorf("probe %d, %s: the Host's Ready is %s, and the report's %s; want %s", i, s.name, host, report, want)
				}
				passed := s.err == nil && !s.down && !s.other
				if (leases > 0) != (passed && !s.stall) {
					t.Errorf("probe %d, %s: the Lease was renewed %d times", i, s.name, leases)
				}
				if h.eps.Ready() != passed {
					t.Errorf("probe %d, %s: the instance reconciler goes on: %t", i, s.name, h.eps.Ready())
				}
			}
		})
	}
}

// patient is discover with a failure threshold of three.
func patient(t *testing.T, dir string, journal *Journal, objs ...client.Object) *discovering {
	t.Helper()
	d := discover(t, dir, journal, objs...)
	d.hb.opts.ProbeFailureThreshold = 3
	return d
}

// callable says whether the reconciler calls the volume plugin name.
func (d *discovering) callable(name string) bool {
	_, err := d.r.eps.VolumePlugin(name)
	return err == nil
}

// TestAPluginThatRestartsStaysOnItsHost: its socket goes, and the Host lists it as before. Nothing
// is called through it until it is back, and then its disks are due for another Stage.
// Other plugins are not affected.
func TestAPluginThatRestartsStaysOnItsHost(t *testing.T) {
	dir, backend := pluginDir(t), newVolumePlugin()
	d := patient(t, dir, OpenJournal(""))
	first := startVolumes(t, dir, "one.sock", "ceph.test", backend)
	start(t, dir, "two.sock", "routed.test", networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName,
		map[string]string{capability.DeviceKinds: tap.String()}, fakeNetwork)
	before := d.beatUntil(t, "both plugins", serving("ceph.test"))
	revision := d.r.eps.volumeRevision

	first.server.Stop()
	for i := range 2 {
		found := d.beat(t)
		if !serving("ceph.test")(found) || !slices.Equal(found.volume[0].Drivers, []string{"fake"}) || found.volume[0].InstanceID != before.volume[0].InstanceID ||
			found.volumesReady.Status != metav1.ConditionTrue {
			t.Fatalf("beat %d without its socket: %+v, %+v; want it as before", i, found.volume, found.volumesReady)
		}
		if d.callable("ceph.test") {
			t.Fatalf("beat %d without its socket: it is called", i)
		}
		if len(found.network) != 1 || !found.network[0].Ready {
			t.Fatalf("beat %d: the other plugin: %+v", i, found.network)
		}
	}
	startVolumes(t, dir, "one.sock", "ceph.test", backend)
	found := d.beat(t) // the third in a row, had it failed
	if !serving("ceph.test")(found) || found.volume[0].InstanceID == before.volume[0].InstanceID || !d.callable("ceph.test") {
		t.Fatalf("it is back: %+v, called: %t; want it ready at once", found.volume, d.callable("ceph.test"))
	}
	if d.r.eps.volumeRevision == revision {
		t.Fatal("nobody notices that the plugin was away")
	}
}

// TestAPluginGoesAfterTheThreshold: one that is gone for good, or says that it is not ready,
// is so on its Host after three probes. The first that passes ends it.
func TestAPluginGoesAfterTheThreshold(t *testing.T) {
	dir := pluginDir(t)
	d := patient(t, dir, OpenJournal(""))
	p := startVolumes(t, dir, "one.sock", "ceph.test", newVolumePlugin())
	p.down.Store(true)
	if found := d.beat(t); len(found.volume) != 1 || found.volume[0].Ready {
		t.Fatalf("it never passed: %+v, want it not ready", found.volume)
	}
	p.down.Store(false)
	d.beatUntil(t, "it is up", serving("ceph.test"))

	p.down.Store(true)
	for i, ready := range []bool{true, true, false, false} {
		found := d.beat(t)
		if len(found.volume) != 1 || found.volume[0].Ready != ready || (found.volumesReady.Status == metav1.ConditionTrue) != ready {
			t.Fatalf("beat %d of one that is not ready: %+v, %+v; want ready: %t", i, found.volume, found.volumesReady, ready)
		}
		if d.callable("ceph.test") {
			t.Fatalf("beat %d of one that is not ready: it is called", i)
		}
	}
	p.down.Store(false)
	if found := d.beat(t); !serving("ceph.test")(found) || !d.callable("ceph.test") {
		t.Fatalf("it passes: %+v, want it ready", found.volume)
	}

	p.server.Stop()
	for i, listed := range []bool{true, true, false} {
		if found := d.beat(t); len(found.volume) == 1 != listed || found.volumesReady.Status != metav1.ConditionTrue {
			t.Fatalf("beat %d without its socket: %+v, %+v; want it listed: %t", i, found.volume, found.volumesReady, listed)
		}
	}
	if len(d.hb.probedPlugins) != 0 {
		t.Fatalf("something is left of it: %v", d.hb.probedPlugins)
	}
}

// TestAnotherPluginCountsAtOnce: what the Host said of a plugin goes at the first probe if
// another program is behind its socket, and if the plugin is at another socket.
func TestAnotherPluginCountsAtOnce(t *testing.T) {
	for name, tc := range map[string]struct {
		socket, provider string
		down             bool
		mutate           func(*identityv1alpha1.GetInfoResponse)
		ready            []string
	}{
		"another plugin":             {socket: "one.sock", provider: "b.test", ready: []string{"b.test"}},
		"another one, not ready yet": {socket: "one.sock", provider: "b.test", down: true},
		"a wrong contract": {socket: "one.sock", provider: "a.test",
			mutate: func(i *identityv1alpha1.GetInfoResponse) { i.ContractVersion = "v0" }},
		"a wrong contract, not ready yet": {socket: "one.sock", provider: "a.test", down: true,
			mutate: func(i *identityv1alpha1.GetInfoResponse) { i.ContractVersion = "v0" }},
		"at another socket": {socket: "two.sock", provider: "a.test", ready: []string{"a.test"}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := pluginDir(t)
			d := patient(t, dir, OpenJournal(""))
			first := startVolumes(t, dir, "one.sock", "a.test", newVolumePlugin())
			d.beatUntil(t, "a.test", serving("a.test"))
			first.server.Stop()
			d.beat(t) // the connection of the first one is over
			var mutate []func(*identityv1alpha1.GetInfoResponse)
			if tc.mutate != nil {
				mutate = append(mutate, tc.mutate)
			}
			second := startVolumes(t, dir, tc.socket, tc.provider, newVolumePlugin(), mutate...)
			second.down.Store(tc.down)
			found := d.beat(t)
			var ready []string
			for _, v := range found.volume {
				if v.Ready {
					ready = append(ready, v.Name)
				}
			}
			if !slices.Equal(ready, tc.ready) {
				t.Fatalf("%+v, %+v; want ready: %v", found.volume, found.volumesReady, tc.ready)
			}
		})
	}
}

// TestAVMWaitsForAPluginThatFailedItsProbe: it was placed on the host while the plugin did not
// pass. Nothing is called, so no call is left of which nobody knows what it did, and the VM
// starts once the plugin passes.
func TestAVMWaitsForAPluginThatFailedItsProbe(t *testing.T) {
	dir, journal := pluginDir(t), OpenJournal("")
	d := patient(t, dir, journal, boundInstance(withVolumes("root")), boundGrant(withFinalizer), volumeGrant("root", connected))
	p := startVolumes(t, dir, "a.sock", "a.test", newVolumePlugin())
	d.beatUntil(t, "a.test", serving("a.test"))
	p.down.Store(true)
	if found := d.beat(t); !serving("a.test")(found) {
		t.Fatalf("%+v, want it ready on the Host still", found.volume)
	}
	d.reconcileOK(t)
	if got := d.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable {
		t.Fatalf("Ready reason %q, want %s", got, runtimev1alpha1.ReasonPluginUnavailable)
	}
	p.idle(t, "it failed its last probe")
	if left := journal.Unresolved(); len(left) != 0 {
		t.Fatalf("unresolved calls: %+v", left)
	}
	p.down.Store(false)
	d.beat(t)
	d.reconcileOK(t)
	if n := d.calls.count(createMachine); n != 1 {
		t.Fatalf("%d CreateMachine calls once the plugin passes, want 1", n)
	}
}
