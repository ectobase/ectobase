// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// TestProviderGrants: a provider writes the status and ends its own
// finalizer on the grants of the cell's executions that it serves, and
// nothing that central or the cell controller manager owns.
func TestProviderGrants(t *testing.T) {
	va, na := volExecution(), netExecution()
	ready := func(g *runtimeapi.VolumeAttachment) {
		g.Status = runtimeapi.VolumeAttachmentStatus{Phase: runtimeapi.GrantPhaseReady, Context: []byte("other"),
			Conditions: []metav1.Condition{cond(runtimev1alpha1.ConditionReady, metav1.ConditionTrue, "Ready")}}
	}
	volFinalizer, netFinalizer := storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.FinalizerNetworkProvider
	vaGone, naGone := with(va, deleting), with(na, deleting)
	hostBinding := &runtimeapi.HostBinding{Revision: 1, HostRef: runtimeapi.HostReference{Name: "a", UID: "h-a", Generation: "x"}, InstanceUID: "x2", MachineEpoch: 2}
	check(t, testPlugin(nil), []row{
		{"the pool's provider reports a grant", update(poolProvider, "status", with(va, ready), va), true},
		{"it owns the status it reports", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) {
			ready(g)
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:phase":{},"f:authorization":{}}}`)}
		}), va), true},
		{"it says how the source of a live migration ended", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) {
			ready(g)
			g.Status.Handover, g.Status.PromotedEpoch = &runtimeapi.VolumeHandover{Source: runtimeapi.HandoverReleased}, 2
		}), va), true},
		{"it owns the hostBinding", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:hostBinding":{}}}`)}
		}), va), false},
		{"it binds the grant", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) { g.Status.HostBinding = hostBinding }), va), false},
		{"another pool's provider reports", update(provider("volumepool/hdd"), "status", with(va, ready), va), false},
		{"a plugin named as the pool reports", update(provider("ssd"), "status", with(va, ready), va), false},
		{"it reports a base grant's copy", update(poolProvider, "status", with(volBase(), ready), volBase()), false},
		{"it reports an undelegated grant", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) {
			g.Spec.AssignmentRef = nil
			ready(g)
		}), with(va, func(g *runtimeapi.VolumeAttachment) { g.Spec.AssignmentRef = nil })), false},
		{"it changes the spec beside the status", update(poolProvider, "status", with(va, func(g *runtimeapi.VolumeAttachment) { ready(g); g.Spec.Epoch++ }), va), false},
		{"it creates a grant", create(poolProvider, va), false},
		{"it deletes a grant", del(poolProvider, va), false},

		{"it lets a released grant go", update(poolProvider, "", with(vaGone, without[*runtimeapi.VolumeAttachment](volFinalizer)), vaGone), true},
		{"it lets a live grant go", update(poolProvider, "", with(va, without[*runtimeapi.VolumeAttachment](volFinalizer)), va), false},
		{"it drops the record's finalizer", update(poolProvider, "", with(vaGone, without[*runtimeapi.VolumeAttachment](runtimeapi.FinalizerDelegation)), vaGone), false},
		{"it sets its finalizer again", update(poolProvider, "", va, with(va, without[*runtimeapi.VolumeAttachment](volFinalizer))), false},
		{"it labels a grant for a host", update(poolProvider, "", with(vaGone, func(g *runtimeapi.VolumeAttachment) {
			without[*runtimeapi.VolumeAttachment](volFinalizer)(g)
			g.Labels[runtimev1alpha1.LabelHost] = "a"
		}), vaGone), false},
		{"another pool's provider lets it go", update(provider("volumepool/hdd"), "", with(vaGone, without[*runtimeapi.VolumeAttachment](volFinalizer)), vaGone), false},

		{"the plugin's provider reports a grant", update(pluginProvider, "status", with(na, func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedEpoch = 2 }), na), true},
		{"it owns that report", update(pluginProvider, "status", with(na, func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:committedEpoch":{},"f:committedBinding":{},"f:promotedEpoch":{}}}`)}
		}), na), true},
		{"it owns the host's binding", update(pluginProvider, "status", with(na, func(g *runtimeapi.NetworkAttachment) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:binding":{}}}`)}
		}), na), false},
		{"it writes the host's binding", update(pluginProvider, "status", with(na, func(g *runtimeapi.NetworkAttachment) {
			g.Status.Binding = &runtimeapi.NetworkBinding{Epoch: 2}
		}), na), false},
		{"it binds the network grant", update(pluginProvider, "status", with(na, func(g *runtimeapi.NetworkAttachment) { g.Status.HostBinding = hostBinding }), na), false},
		{"another plugin's provider reports", update(provider("other"), "status", with(na, func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedEpoch = 2 }), na), false},
		{"a pool named as the plugin reports", update(provider("volumepool/evpn"), "status", with(na, func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedEpoch = 2 }), na), false},
		{"it lets a network grant go", update(pluginProvider, "", with(naGone, without[*runtimeapi.NetworkAttachment](netFinalizer)), naGone), true},
		{"it reports a base network grant", update(pluginProvider, "status", with(netBase(), func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedEpoch = 2 }), netBase()), false},

		{"it writes an instance", update(poolProvider, "status", execution(), execution()), false},
		{"it writes a Host", update(poolProvider, "status", storedHost("a"), storedHost("a")), false},
	})
}

// TestProviderFences: a provider writes its own entry of a Fence that names
// it, and what it enforced stays enforced.
func TestProviderFences(t *testing.T) {
	entry := func(name string, phase runtimeapi.FenceEnforcerPhase) runtimeapi.FenceEnforcerStatus {
		return runtimeapi.FenceEnforcerStatus{Name: name, Phase: phase}
	}
	at := func(generation int64, e runtimeapi.FenceEnforcerStatus) runtimeapi.FenceEnforcerStatus {
		e.ObservedGeneration = generation
		return e
	}
	reported := func(es ...runtimeapi.FenceEnforcerStatus) *runtimeapi.Fence {
		return with(cellFence(), func(f *runtimeapi.Fence) { f.Status.Enforcers = es })
	}
	const pool, plugin = "volumepool/ssd", "evpn"
	enforced, failed := runtimeapi.FenceEnforcerEnforced, runtimeapi.FenceEnforcerFailed
	check(t, testPlugin(nil), []row{
		{"it reports", update(poolProvider, "status", reported(entry(pool, enforced)), cellFence()), true},
		{"it reports beside another", update(poolProvider, "status", reported(entry(pool, failed), entry(plugin, enforced)), reported(entry(plugin, enforced))), true},
		{"it enforces after a failure", update(pluginProvider, "status", reported(entry(plugin, enforced)), reported(entry(plugin, failed))), true},
		{"it fails after it enforced", update(poolProvider, "status", reported(entry(pool, failed)), reported(entry(pool, enforced))), false},
		{"it fails for a later spec after it enforced", update(poolProvider, "status", reported(at(2, entry(pool, failed))), reported(at(1, entry(pool, enforced)))), true},
		{"it withdraws what it enforced", update(poolProvider, "status", reported(), reported(entry(pool, enforced))), false},
		{"it reports for another", update(poolProvider, "status", reported(entry(plugin, enforced)), cellFence()), false},
		{"it changes another's entry beside its own", update(poolProvider, "status", reported(entry(pool, enforced), entry(plugin, enforced)), reported(entry(plugin, failed))), false},
		{"it drops another's entry", update(poolProvider, "status", reported(entry(pool, enforced)), reported(entry(plugin, enforced))), false},
		{"it takes another's entry over", update(poolProvider, "status", with(reported(entry(plugin, enforced)), func(f *runtimeapi.Fence) {
			f.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:enforcers":{"k:{\"name\":\"evpn\"}":{".":{},"f:phase":{}}}}}`)}
		}), reported(entry(plugin, enforced))), false},
		{"it applies its own", update(poolProvider, "status", with(reported(entry(pool, enforced)), func(f *runtimeapi.Fence) {
			f.ManagedFields = []metav1.ManagedFieldsEntry{managed("p", "status", `{"f:status":{"f:enforcers":{"k:{\"name\":\"volumepool/ssd\"}":{".":{},"f:name":{},"f:phase":{}}}}}`)}
		}), cellFence()), true},
		{"a provider the Fence does not name", update(provider("volumepool/hdd"), "status", reported(entry("volumepool/hdd", enforced)), cellFence()), false},
		{"it completes the Fence", update(poolProvider, "status", with(cellFence(), func(f *runtimeapi.Fence) {
			f.Status.Conditions = []metav1.Condition{cond(runtimev1alpha1.ConditionComplete, metav1.ConditionTrue, runtimev1alpha1.ReasonEnforced)}
		}), cellFence()), false},
		{"it sets a finalizer", update(poolProvider, "", with(cellFence(), func(f *runtimeapi.Fence) { f.Finalizers = []string{"x/y"} }), cellFence()), false},
		{"it creates one", create(poolProvider, cellFence()), false},
		{"it deletes one", del(poolProvider, cellFence()), false},
	})
}

// TestProviderReportsAndLeases: the status of its own reports on hosts, and
// its own two Leases.
func TestProviderReportsAndLeases(t *testing.T) {
	assessed := func(kind runtimeapi.ProviderKind, name string) (cur, old *runtimeapi.HostProviderStatus) {
		old = report(kind, name)
		return with(old, func(r *runtimeapi.HostProviderStatus) { r.Status.ObservedGeneration = 2 }), old
	}
	mine, mineOld := assessed(runtimeapi.ProviderVolumePool, "ssd")
	other, otherOld := assessed(runtimeapi.ProviderVolumePool, "hdd")
	plugin, pluginOld := assessed(runtimeapi.ProviderNetworkPlugin, "ssd")
	machine, machineOld := assessed(runtimeapi.ProviderMachineRuntime, "ssd")
	inHosts := with(electionLease("volume-pool.ssd"), func(l *coordinationv1.Lease) { l.Namespace = runtimev1alpha1.DefaultHostLeaseNamespace })
	check(t, testPlugin(nil), []row{
		{"its report", update(poolProvider, "status", mine, mineOld), true},
		{"its report's spec", update(poolProvider, "", with(mineOld, func(r *runtimeapi.HostProviderStatus) { r.Spec.LivenessEpoch = 1 }), mineOld), false},
		{"another pool's report", update(poolProvider, "status", other, otherOld), false},
		{"a plugin's report of the pool's name", update(poolProvider, "status", plugin, pluginOld), false},
		{"a machine runtime's report", update(poolProvider, "status", machine, machineOld), false},
		{"it creates a report", create(poolProvider, mine), false},
		{"it deletes a report", del(poolProvider, mine), false},

		{"its Lease", create(poolProvider, electionLease("volume-pool.ssd")), true},
		{"its election Lease", update(poolProvider, "", electionLease("volumeprovider-ssd.storage.ectobase.dev"), electionLease("volumeprovider-ssd.storage.ectobase.dev")), true},
		{"a plugin's Lease", create(pluginProvider, electionLease("network-plugin.evpn")), true},
		{"another pool's Lease", create(poolProvider, electionLease("volume-pool.hdd")), false},
		{"a controller's election Lease", create(poolProvider, electionLease("ectobase-cell-scheduler.ectobase.dev")), false},
		{"its Lease's name among the hosts'", create(poolProvider, inHosts), false},
		{"it deletes its Lease", del(poolProvider, electionLease("volume-pool.ssd")), false},
	})
}
