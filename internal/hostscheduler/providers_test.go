// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// TestProviderFit (design §4.26): a host is kept only with a current,
// Ready, healthy report of its machine runtime and of every provider the
// grants name; a provider without a report blocks as an unhealthy one does.
func TestProviderFit(t *testing.T) {
	hosts := []HostInfo{{Name: "h1", UID: "u1"}, {Name: "h2", UID: "u2"}, {Name: "h3", UID: "u3"}}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{"root": {Spec: runtimev1alpha1.VolumeAttachmentSpec{
		StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ceph-a", UID: "pool-a"}}}}
	nets := map[string]*runtimev1alpha1.NetworkAttachment{"eth0": {Spec: runtimev1alpha1.NetworkAttachmentSpec{
		PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn", UID: "plugin-1"}}}}
	report := func(host types.UID, kind runtimev1alpha1.ProviderKind, name string, uid types.UID, conds ...metav1.Condition) runtimev1alpha1.HostProviderStatus {
		return runtimev1alpha1.HostProviderStatus{
			ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", host, kind, uid), Generation: 1},
			Spec: runtimev1alpha1.HostProviderStatusSpec{
				HostRef:     runtimev1alpha1.HostReference{Name: "h", UID: host, Generation: "x"},
				ProviderRef: runtimev1alpha1.ProviderReference{Kind: kind, Name: name, UID: uid}},
			Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: host, ObservedGeneration: 1,
				ExclusionGuarantee: runtimev1alpha1.ExclusionProvided, Conditions: conds},
		}
	}
	ready := metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue}
	healthy := metav1.Condition{Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue}
	unreachable := metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionUnknown, Reason: runtimev1alpha1.ReasonProviderUnavailable}
	machineRuntime := func(host types.UID, conds ...metav1.Condition) runtimev1alpha1.HostProviderStatus {
		return report(host, runtimev1alpha1.ProviderMachineRuntime, runtimev1alpha1.MachineRuntimeProvider, host, conds...)
	}
	ceph := func(host types.UID, conds ...metav1.Condition) runtimev1alpha1.HostProviderStatus {
		return report(host, runtimev1alpha1.ProviderVolumePool, "ceph-a", "pool-a", conds...)
	}
	evpn := func(host types.UID, conds ...metav1.Condition) runtimev1alpha1.HostProviderStatus {
		return report(host, runtimev1alpha1.ProviderNetworkPlugin, "evpn", "plugin-1", conds...)
	}
	runtimes := []runtimev1alpha1.HostProviderStatus{machineRuntime("u1", ready, healthy), machineRuntime("u2", ready, healthy), machineRuntime("u3", ready, healthy)}
	with := func(more ...runtimev1alpha1.HostProviderStatus) []runtimev1alpha1.HostProviderStatus {
		return append(slices.Clone(runtimes), more...)
	}

	for _, tc := range []struct {
		name    string
		nets    map[string]*runtimev1alpha1.NetworkAttachment
		vols    map[string]*runtimev1alpha1.VolumeAttachment
		reports []runtimev1alpha1.HostProviderStatus
		fit     []string
		names   string // what every misfit names
	}{
		{name: "no grants: the runtimes alone", reports: runtimes, fit: []string{"h1", "h2", "h3"}},
		{name: "no grants, one runtime not ready", reports: []runtimev1alpha1.HostProviderStatus{machineRuntime("u1", ready, healthy), machineRuntime("u2", unreachable)},
			fit: []string{"h1"}, names: "MachineRuntime machineruntime"},
		{name: "no report at all", names: "MachineRuntime machineruntime"},
		{name: "a pool ready on h1, unreachable from h2, without a report of h3", vols: vols, reports: with(ceph("u1", ready, healthy), ceph("u2", unreachable)),
			fit: []string{"h1"}, names: "VolumePool ceph-a"},
		{name: "a pool nobody reported on", vols: vols, reports: runtimes, names: "VolumePool ceph-a"},
		{name: "another provider's outage", nets: nets, reports: with(evpn("u1", ready, healthy), ceph("u1", unreachable)), fit: []string{"h1"}, names: "NetworkPlugin evpn"},
		{name: "both, the pool not ready", nets: nets, vols: vols, reports: with(evpn("u1", ready, healthy), ceph("u1", unreachable), evpn("u2", ready, healthy), evpn("u3", ready, healthy)),
			names: "VolumePool ceph-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fit, misfits := ProviderFit("cell-uid", hosts, tc.nets, tc.vols, tc.reports)
			var got []string
			for _, h := range fit {
				got = append(got, h.Name)
			}
			if !slices.Equal(got, tc.fit) {
				t.Errorf("fit %v, want %v", got, tc.fit)
			}
			if len(misfits) != len(hosts)-len(tc.fit) {
				t.Errorf("misfits %v, want one per host left out", misfits)
			}
			for _, m := range misfits {
				if !strings.Contains(m.Reason, tc.names) {
					t.Errorf("misfit of %s: %q, want it to name %s", m.Host, m.Reason, tc.names)
				}
			}
		})
	}
}

// A Host that is not Ready is a misfit naming its machine runtime, even while
// its report still says Ready.
func TestProviderFitHostNotReady(t *testing.T) {
	report := runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", "u1", runtimev1alpha1.ProviderMachineRuntime, "u1"), Generation: 1},
		Spec: runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"},
			ProviderRef: runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderMachineRuntime, Name: runtimev1alpha1.MachineRuntimeProvider, UID: "u1"}},
		Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: "u1", ObservedGeneration: 1, ExclusionGuarantee: runtimev1alpha1.ExclusionProvided,
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue}, {Type: runtimev1alpha1.ConditionFenceIntegrityHealthy, Status: metav1.ConditionTrue}}},
	}
	for _, notReady := range []bool{false, true} {
		fit, misfits := ProviderFit("cell-uid", []HostInfo{{Name: "h1", UID: "u1", NotReady: notReady}}, nil, nil, []runtimev1alpha1.HostProviderStatus{report})
		if !notReady {
			if len(fit) != 1 || len(misfits) != 0 {
				t.Errorf("a Ready host: fit %v, misfits %v", fit, misfits)
			}
			continue
		}
		if len(fit) != 0 || len(misfits) != 1 || !strings.Contains(misfits[0].Reason, "MachineRuntime "+runtimev1alpha1.MachineRuntimeProvider) {
			t.Errorf("a host that is not Ready: fit %v, misfits %v", fit, misfits)
		}
	}
}

// A volume grant without a storage provider fits no host, whatever reports
// there are, and the misfit names its pool, or else its volume.
func TestProviderFitUnregisteredPool(t *testing.T) {
	report := runtimev1alpha1.HostProviderStatus{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.HostProviderStatusName("cell-uid", "u1", runtimev1alpha1.ProviderMachineRuntime, "u1"), Generation: 1},
		Spec:       runtimev1alpha1.HostProviderStatusSpec{HostRef: runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"}},
		Status: runtimev1alpha1.HostProviderStatusStatus{ObservedHostUID: "u1", ObservedGeneration: 1, ExclusionGuarantee: runtimev1alpha1.ExclusionNotProvided,
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue}}},
	}
	for want, labels := range map[string]map[string]string{
		"provider VolumePool ceph-late: ProviderNotRegistered":      {storagev1alpha1.LabelVolumePool: "ceph-late"},
		"provider VolumePool of volume data: ProviderNotRegistered": nil,
	} {
		vols := map[string]*runtimev1alpha1.VolumeAttachment{"web.data": {ObjectMeta: metav1.ObjectMeta{Labels: labels},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "data"}}}}
		fit, misfits := ProviderFit("cell-uid", []HostInfo{{Name: "h1", UID: "u1"}}, nil, vols, []runtimev1alpha1.HostProviderStatus{report})
		if len(fit) != 0 || len(misfits) != 1 || !strings.HasPrefix(misfits[0].Reason, want) {
			t.Errorf("want %q: fit %v, misfits %v", want, fit, misfits)
		}
	}
}

// TestProviderNeedsAreOrdered: the first need that blocks is the one
// HostScheduled names, so the order may not change from pass to pass.
func TestProviderNeedsAreOrdered(t *testing.T) {
	vols, nets := map[string]*runtimev1alpha1.VolumeAttachment{}, map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, n := range []string{"c", "a", "b", "e", "d"} {
		vols[n] = &runtimev1alpha1.VolumeAttachment{Spec: runtimev1alpha1.VolumeAttachmentSpec{StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: n, UID: types.UID(n)}}}
		vols[n+"-2"] = vols[n]
		nets[n] = &runtimev1alpha1.NetworkAttachment{Spec: runtimev1alpha1.NetworkAttachmentSpec{PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: n, UID: types.UID(n)}}}
	}
	for range 20 {
		var got []string
		for _, n := range ProviderNeeds("u1", nets, vols) {
			got = append(got, string(n.Kind)[:1]+n.Name)
		}
		if s := strings.Join(got, " "); s != "Mmachineruntime Na Nb Nc Nd Ne Va Vb Vc Vd Ve" {
			t.Fatalf("needs %s", s)
		}
	}
}
