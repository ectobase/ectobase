// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
)

// These tests drive the dispatch of interfaces to their grants' plugins
// through the reconciler.

var promoteInterface = networkpluginv1alpha1.NetworkPlugin_Promote_FullMethodName

// onPlugin pins web.eth0 to plugin.
func onPlugin(plugin string) func(*runtimev1alpha1.NetworkAttachment) {
	return func(na *runtimev1alpha1.NetworkAttachment) {
		na.Spec.PluginRef = &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}
	}
}

// lastReady is the last Ready the reconciler applied, or nil.
func (h *harness) lastReady() *metav1ac.ConditionApplyConfiguration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ready *metav1ac.ConditionApplyConfiguration
	for _, obj := range h.applied {
		if inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && inst.Status != nil {
			for i, c := range inst.Status.Conditions {
				if *c.Type == runtimev1alpha1.ConditionReady {
					ready = &inst.Status.Conditions[i]
				}
			}
		}
	}
	return ready
}

// A grant that pins no plugin names no socket: the instance is Invalid, and
// nothing is attached.
func TestGrantPinningNoPluginIsInvalid(t *testing.T) {
	h := newHarness(t, boundInstance(), boundGrant(func(na *runtimev1alpha1.NetworkAttachment) { na.Spec.PluginRef = nil }))
	h.reconcileOK(t)
	ready := h.lastReady()
	if ready == nil || *ready.Reason != runtimev1alpha1.ReasonInvalid || !strings.Contains(*ready.Message, "grant pins no network plugin") {
		t.Fatalf("Ready = %+v, want Invalid: the grant pins no network plugin", ready)
	}
	if n := h.calls.count(attachMethod); n != 0 {
		t.Errorf("%d Attach calls, want none", n)
	}
}

// targetVia makes the fake host hold what the target's reconcile acquired
// for a promotable boundInstance, whose web.eth0 is attached through
// network, in MIGRATION_TARGET mode.
func (h *harness) targetVia(t *testing.T, network networkpluginv1alpha1.NetworkPluginClient) {
	t.Helper()
	inst := boundInstance(promotable)
	inst.Spec.Role = runtimev1alpha1.RoleMigrationTarget
	attach, err := AttachRequest(inst, "eth0", boundGrant(atEpoch2), []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP})
	if err != nil {
		t.Fatal(err)
	}
	attached, err := network.Attach(context.Background(), attach)
	if err != nil {
		t.Fatal(err)
	}
	create, err := CreateMachineRequest(inst, []*machinev1alpha1.Interface{Interface("eth0", attached)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.machineC.CreateMachine(context.Background(), create); err != nil {
		t.Fatal(err)
	}
}

// A promotion promotes each interface through its grant's plugin only.
func TestPromoteGoesThroughTheGrantsPlugin(t *testing.T) {
	h := newHarness(t, boundInstance(promotable), boundGrant(atEpoch2, withFinalizer, onPlugin("routed.test")))
	routed := fake.NewNetworkPlugin()
	routedConn := fake.Serve(t, routed.Register)
	routedCalls := &methodLog{}
	h.r.servePlugins(map[string]pluginConn{
		"evpn":        tapPlugin("evpn", &countingConn{ClientConnInterface: fake.Serve(t, h.network.Register), log: h.calls}),
		"routed.test": tapPlugin("routed.test", &countingConn{ClientConnInterface: routedConn, log: routedCalls}),
	})
	h.targetVia(t, networkpluginv1alpha1.NewNetworkPluginClient(routedConn))

	h.reconcileOK(t)
	if n := routedCalls.count(promoteInterface); n != 1 {
		t.Errorf("%d Promote calls through routed.test, want 1", n)
	}
	if n := h.calls.count(promoteInterface); n != 0 {
		t.Errorf("%d Promote calls through evpn, want none", n)
	}
	if n := h.calls.count(promoteMachine); n != 1 {
		t.Errorf("%d machine Promote calls, want 1", n)
	}
}

// A target whose role turned Active, on a host that does not serve its
// interface's plugin, is PluginUnavailable: nothing is promoted, and nothing
// goes through another plugin's socket.
func TestPromoteWithoutThePluginIsPluginUnavailable(t *testing.T) {
	h := newHarness(t, boundInstance(promotable), boundGrant(atEpoch2, withFinalizer, onPlugin("routed.test")))
	h.target(t)

	res, err := h.reconcile(t)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.RequeueAfter != h.r.resync {
		t.Errorf("RequeueAfter = %v, want the resync interval", res.RequeueAfter)
	}
	ready := h.lastReady()
	if ready == nil || *ready.Reason != runtimev1alpha1.ReasonPluginUnavailable || !strings.Contains(*ready.Message, "routed.test") || !strings.Contains(*ready.Message, testHost) {
		t.Fatalf("Ready = %+v, want PluginUnavailable naming routed.test and the host", ready)
	}
	for _, m := range []string{promoteInterface, promoteMachine} {
		if n := h.calls.count(m); n != 0 {
			t.Errorf("%d %s calls, want none", n, m)
		}
	}
}

// pluginsApplied is the NetworkPluginsReady condition of the last apply of
// it (nil: one that removed it), and whether one was applied.
func (h *harness) pluginsApplied() (*metav1ac.ConditionApplyConfiguration, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var c *metav1ac.ConditionApplyConfiguration
	applied := false
	for _, obj := range h.applied {
		inst, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration)
		if !ok || inst.Status == nil || inst.Status.Migration != nil {
			continue
		}
		switch {
		case len(inst.Status.Conditions) == 1 && *inst.Status.Conditions[0].Type == runtimev1alpha1.ConditionNetworkPluginsReady:
			c, applied = &inst.Status.Conditions[0], true
		case len(inst.Status.Conditions) == 0 && inst.Status.State == nil:
			c, applied = nil, true
		}
	}
	return c, applied
}

// withEth1 adds interface eth1, whose grant copy is web.eth1, to
// boundInstance.
func withEth1(inst *runtimev1alpha1.MachineInstance) {
	inst.Spec.Interfaces = append(inst.Spec.Interfaces, runtimev1alpha1.InstanceInterface{Name: "eth1", AttachmentName: "web.eth1"})
}

// eth1On is web.eth1 on plugin, Ready at epoch 1 and held by the computelet.
func eth1On(plugin string) *runtimev1alpha1.NetworkAttachment {
	return boundGrant(withFinalizer, onPlugin(plugin), func(na *runtimev1alpha1.NetworkAttachment) {
		na.Name, na.UID, na.Spec.Interface = "web.eth1", "pool-web-eth1", "eth1"
		na.Labels = map[string]string{runtimev1alpha1.LabelCentralUID: "cn-web-eth1"}
	})
}

// An interface the running machine does not have yet (here one added
// after it was created) is not kept without its plugin: the pass fails
// PluginUnavailable, as for a new instance.
func TestANewInterfaceWithoutItsPluginIsPluginUnavailable(t *testing.T) {
	h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1On("routed.test"))
	h.acquire(t)

	h.reconcileOK(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable {
		t.Errorf("Ready reason %q, want PluginUnavailable", got)
	}
	if c, applied := h.pluginsApplied(); applied {
		t.Errorf("NetworkPluginsReady applied (%+v), want nothing kept", c)
	}
}

// A removed interface whose plugin is gone stays held, and does not stop the
// pass: the machine is still observed and Ready, and the instance names the
// interface in NetworkPluginsReady.
func TestARemovedInterfaceWithoutItsPluginStaysHeldAndBlocksNothing(t *testing.T) {
	removedEth1 := eth1On("routed.test")
	removedEth1.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	h := newHarness(t, boundInstance(), boundGrant(withFinalizer), removedEth1)
	h.acquire(t)

	h.reconcileOK(t)
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
		t.Errorf("Ready reason %q, want Ready", got)
	}
	if applied, _ := h.finalizerApplied("web.eth1"); applied {
		t.Error("the finalizer of web.eth1 was dropped, though its plugin never detached it")
	}
	c, applied := h.pluginsApplied()
	if !applied || c == nil || *c.Status != metav1.ConditionFalse || *c.Reason != runtimev1alpha1.ReasonPluginUnavailable ||
		!strings.Contains(*c.Message, "eth1") || !strings.Contains(*c.Message, "routed.test") || !strings.Contains(*c.Message, testHost) {
		t.Errorf("NetworkPluginsReady = %+v (applied %v), want False/PluginUnavailable naming eth1, routed.test and the host", c, applied)
	}
	if n := h.calls.count(networkpluginv1alpha1.NetworkPlugin_Detach_FullMethodName); n != 0 {
		t.Errorf("%d Detach calls, want none through another plugin's socket", n)
	}
}

// removedOn is the grant copy web.<iface> of an interface removed from
// boundInstance, attached through plugin and held by the computelet, its
// deletion begun.
func removedOn(iface, plugin string) *runtimev1alpha1.NetworkAttachment {
	return boundGrant(withFinalizer, onPlugin(plugin), func(na *runtimev1alpha1.NetworkAttachment) {
		na.Name, na.UID, na.Spec.Interface = "web."+iface, types.UID("pool-web-"+iface), iface
		na.Labels = map[string]string{runtimev1alpha1.LabelCentralUID: "cn-web-" + iface}
		na.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	})
}

// reversedLists is a client whose grant copy lists come in reverse order,
// as a cache's lists may come in any order.
type reversedLists struct{ client.Client }

func (c reversedLists) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	if l, ok := list.(*runtimev1alpha1.NetworkAttachmentList); ok {
		slices.Reverse(l.Items)
	}
	return nil
}

// Two held copies whose plugin is gone give the same condition whatever
// order the cache lists them in: a pass that finds them in another order
// applies nothing, so the instance's own watch does not enqueue it again
// at once.
func TestGoneCopiesGiveOneConditionInAnyOrder(t *testing.T) {
	h := newHarness(t, boundInstance(), boundGrant(withFinalizer), removedOn("eth1", "routed.test"), removedOn("eth2", "routed.test"))
	h.acquire(t)

	h.reconcileOK(t)
	c, applied := h.pluginsApplied()
	if !applied || c == nil || !strings.Contains(*c.Message, "eth1") || !strings.Contains(*c.Message, "eth2") {
		t.Fatalf("NetworkPluginsReady = %+v (applied %v), want it naming eth1 and eth2", c, applied)
	}
	inst := &runtimev1alpha1.MachineInstance{}
	if err := h.r.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "web"}, inst); err != nil {
		t.Fatal(err)
	}
	inst.Status.Conditions = []metav1.Condition{{Type: *c.Type, Status: *c.Status, Reason: *c.Reason, Message: *c.Message,
		ObservedGeneration: *c.ObservedGeneration, LastTransitionTime: *c.LastTransitionTime}}
	if err := h.r.Status().Update(context.Background(), inst); err != nil {
		t.Fatal(err)
	}

	h.mu.Lock()
	h.applied = nil
	h.mu.Unlock()
	h.r.Client = reversedLists{h.r.Client}
	h.reconcileOK(t)
	if c, applied := h.pluginsApplied(); applied {
		t.Errorf("a pass that listed the copies in another order applied NetworkPluginsReady (%+v), want nothing", c)
	}
}

// machineWithEth1 makes the fake host run a machine for boundInstance,
// under ref (nil: the instance's), with web.eth0 attached through evpn and
// an interface eth1 of mac, as a host that keeps an interface name for
// another attachment would show it.
func (h *harness) machineWithEth1(t *testing.T, ref *machinev1alpha1.MachineRef, mac string) {
	t.Helper()
	inst := boundInstance(withEth1)
	attach, err := AttachRequest(inst, "eth0", boundGrant(), []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP})
	if err != nil {
		t.Fatal(err)
	}
	attached, err := h.networkC.Attach(context.Background(), attach)
	if err != nil {
		t.Fatal(err)
	}
	eth1 := Interface("eth1", &networkpluginv1alpha1.AttachResponse{Mac: mac, Mtu: 1500,
		Device: &corev1alpha1.NetworkDevice{Kind: &corev1alpha1.NetworkDevice_Tap{Tap: &corev1alpha1.TapDevice{Name: "tap-eth1"}}}})
	create, err := CreateMachineRequest(inst, []*machinev1alpha1.Interface{Interface("eth0", attached), eth1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ref != nil {
		create.Ref = ref
	}
	if _, err := h.machineC.CreateMachine(context.Background(), create); err != nil {
		t.Fatal(err)
	}
}

// boundAt reports on web.eth1 the binding mac at epoch 1.
func boundAt(mac string) func(*runtimev1alpha1.NetworkAttachment) {
	return func(na *runtimev1alpha1.NetworkAttachment) {
		na.Status.Binding = &runtimev1alpha1.NetworkBinding{Node: "fake-node", Mac: mac, Epoch: 1}
	}
}

// expectKept checks the outcome of a pass for web.eth1, whose plugin
// routed.test the host does not serve: kept (the machine is observed, Ready,
// and the instance names eth1 in NetworkPluginsReady), or not
// (PluginUnavailable, and nothing kept).
func (h *harness) expectKept(t *testing.T, kept bool) {
	t.Helper()
	c, applied := h.pluginsApplied()
	if !kept {
		if got := h.readyReason(); got != runtimev1alpha1.ReasonPluginUnavailable {
			t.Errorf("Ready reason %q, want PluginUnavailable", got)
		}
		if applied {
			t.Errorf("NetworkPluginsReady applied (%+v), want nothing kept", c)
		}
		return
	}
	if got := h.readyReason(); got != runtimev1alpha1.ReasonReady {
		t.Errorf("Ready reason %q, want Ready", got)
	}
	if !applied || c == nil || !strings.Contains(*c.Message, "eth1") || !strings.Contains(*c.Message, "routed.test") {
		t.Errorf("NetworkPluginsReady = %+v (applied %v), want it naming eth1 and routed.test", c, applied)
	}
}

// The machine's interface vouches for a kept interface only by the mac its
// binding reported at the instance's epoch, when one was: an interface of
// that name with another mac is another attachment's (here one whose
// Attach failed after the name was reused), and is not kept. Without a
// binding, the name is all there is.
func TestAKeptInterfaceNeedsTheMacItsBindingReported(t *testing.T) {
	const mac = "02:00:00:00:00:e1"
	tests := []struct {
		name    string
		binding func(*runtimev1alpha1.NetworkAttachment)
		kept    bool
	}{
		{"the binding's mac", boundAt(mac), true},
		{"the binding's mac in another case", boundAt(strings.ToUpper(mac)), true},
		{"another mac", boundAt("02:00:00:00:00:99"), false},
		{"no binding", func(*runtimev1alpha1.NetworkAttachment) {}, true},
		{"a binding at another epoch", func(na *runtimev1alpha1.NetworkAttachment) {
			na.Status.Binding = &runtimev1alpha1.NetworkBinding{Node: "fake-node", Mac: "02:00:00:00:00:99", Epoch: 7}
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eth1 := eth1On("routed.test")
			tt.binding(eth1)
			h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1)
			h.machineWithEth1(t, nil, mac)

			h.reconcileOK(t)
			h.expectKept(t, tt.kept)
		})
	}
}

// A kept interface needs the host's machine to be the instance's: the same
// machine and epoch, as CreateMachine would have checked.
func TestAKeptInterfaceNeedsTheInstancesMachine(t *testing.T) {
	tests := []struct {
		name string
		ref  *machinev1alpha1.MachineRef
	}{
		{"another machine", &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-other", Epoch: 1}},
		{"another epoch", &machinev1alpha1.MachineRef{Id: "ci-web", MachineId: "m-web", Epoch: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1On("routed.test"))
			h.machineWithEth1(t, tt.ref, "02:00:00:00:00:e1")

			h.reconcileOK(t)
			h.expectKept(t, false)
			if n := h.calls.count(machinev1alpha1.MachineRuntime_UpdatePower_FullMethodName); n != 0 {
				t.Errorf("%d UpdatePower calls, want none on another machine", n)
			}
		})
	}
}

// A held copy whose host has no machine (a realize that stopped after the
// finalizer went on, before CreateMachine) is not kept: the pass fails
// PluginUnavailable, and creates nothing.
func TestAHeldInterfaceWithoutTheMachineIsNotKept(t *testing.T) {
	h := newHarness(t, boundInstance(withEth1), boundGrant(withFinalizer), eth1On("routed.test"))

	h.reconcileOK(t)
	h.expectKept(t, false)
	if n := h.calls.count(machinev1alpha1.MachineRuntime_CreateMachine_FullMethodName); n != 0 {
		t.Errorf("%d CreateMachine calls, want none", n)
	}
	if n := h.calls.count(machinev1alpha1.MachineRuntime_GetMachine_FullMethodName); n != 1 {
		t.Errorf("%d GetMachine calls, want the one that found no machine", n)
	}
}

// A pass that stops before realize (a held boot volume, grants not Ready)
// still reports a removed interface held for want of its plugin.
func TestAPassStoppedEarlyStillNamesAGoneCopy(t *testing.T) {
	tests := []struct {
		name  string
		objs  []client.Object
		disks []string
	}{
		{"a held boot volume", []client.Object{boundInstance(withVolumes("data")), boundGrant(withFinalizer), volumeGrant("root"), volumeGrant("data")}, []string{"root", "data"}},
		{"grants not Ready", []client.Object{boundInstance(), boundGrant(withFinalizer, func(na *runtimev1alpha1.NetworkAttachment) {
			na.Status.Phase = runtimev1alpha1.GrantPhasePending
		})}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, append(tt.objs, removedOn("eth1", "routed.test"))...)
			h.running(t, tt.disks...)

			if _, err := h.reconcile(t); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := h.readyReason(); got == runtimev1alpha1.ReasonReady || got == "" {
				t.Fatalf("Ready reason %q, want the pass to have stopped early", got)
			}
			c, applied := h.pluginsApplied()
			if !applied || c == nil || !strings.Contains(*c.Message, "eth1") || !strings.Contains(*c.Message, "routed.test") {
				t.Errorf("NetworkPluginsReady = %+v (applied %v), want it naming eth1 and routed.test", c, applied)
			}
		})
	}
}
