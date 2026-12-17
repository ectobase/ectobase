// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"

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
	return func(na *runtimev1alpha1.NetworkAttachment) { na.Spec.Plugin = plugin }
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
	h := newHarness(t, boundInstance(), boundGrant(onPlugin("")))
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

// eth1On is web.eth1 on plugin, Ready at epoch 1 and held by the poollet.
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
