// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellcontrollers

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

func report(kind runtimeapi.ProviderKind, name string) *runtimeapi.HostProviderStatus {
	providerUID := "provider-uid"
	if kind == runtimeapi.ProviderMachineRuntime {
		providerUID = "hu-a"
	}
	return &runtimeapi.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimeapi.HostProviderStatusName("cell-uid", "hu-a", kind, types.UID(providerUID))},
		Spec: runtimeapi.HostProviderStatusSpec{
			HostRef:     runtimeapi.HostReference{Name: "a", UID: "hu-a", Generation: "x"},
			ProviderRef: runtimeapi.ProviderReference{Kind: kind, Name: name, UID: types.UID(providerUID)},
		},
		Status: runtimeapi.HostProviderStatusStatus{ObservedHostUID: "hu-a", Conditions: []metav1.Condition{
			cond(runtimeapi.ConditionProviderReady, metav1.ConditionTrue, "Ready")}},
	}
}

// TestBrokerProviderReports (plan B PR.2; design §4.26): in the cell the
// broker reflects the central reports, of VolumePools and network plugins,
// spec and status, and deletes reports of a replaced incarnation; a
// MachineRuntime report is its host's, which the broker never writes. The
// scheduler and the controller manager write none.
func TestBrokerProviderReports(t *testing.T) {
	p := testPlugin(nil)
	pool, plugin, runtime := report(runtimeapi.ProviderVolumePool, "ceph-a"), report(runtimeapi.ProviderNetworkPlugin, "evpn"),
		report(runtimeapi.ProviderMachineRuntime, "ch")
	check(t, p, []row{
		{"reflect a pool's report", create(broker, pool), true},
		{"reflect a plugin's report", create(broker, plugin), true},
		{"reflect a pool's status", update(broker, "status", pool, pool), true},
		{"refresh a plugin's report", update(broker, "", plugin, plugin), true},
		{"delete a replaced incarnation's report", del(broker, runtime), true},
		{"create a machine runtime's report", create(broker, runtime), false},
		{"write a machine runtime's status", update(broker, "status", runtime, runtime), false},
		{"the scheduler writes a report", update(scheduler, "status", pool, pool), false},
		{"the controller manager writes a report", update(controllerManager, "status", pool, pool), false},
	})
}
