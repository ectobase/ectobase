// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellproviders

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func volumePool(name, zone string) storagev1alpha1.VolumePool {
	return storagev1alpha1.VolumePool{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-pool-" + name)},
		Status: storagev1alpha1.VolumePoolStatus{ReachableFrom: &metav1.LabelSelector{MatchLabels: map[string]string{"zone": zone}}}}
}

func plugin(name string) networkingv1alpha1.NetworkPlugin {
	return networkingv1alpha1.NetworkPlugin{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-plugin-" + name)}}
}

// TestProviders (user decision 2026-12-20; design §4.26): a cell's
// providers are the pools reachable from its labels, its profiles'
// plugins, the providers of the grants assigned to it and every enforcer
// of a Fence of its instances, each by its object's UID; a provider of
// another cell is not among them.
func TestProviders(t *testing.T) {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", Labels: map[string]string{"zone": "a"}},
		Status: computev1alpha1.ComputeCellStatus{NetworkProfiles: []computev1alpha1.CellNetworkProfile{
			{Plugins: []computev1alpha1.CellNetworkPlugin{{Name: "evpn"}}}}}}
	in := Inputs{
		Cell:    cc,
		Pools:   []storagev1alpha1.VolumePool{volumePool("ceph-a", "a"), volumePool("ceph-b", "b"), volumePool("ceph-old", "b"), volumePool("ceph-moved", "b")},
		Plugins: []networkingv1alpha1.NetworkPlugin{plugin("evpn"), plugin("routed"), plugin("private-b")},
	}
	want := []computev1alpha1.CellProvider{
		{Kind: KindNetworkPlugin, Name: "evpn", UID: "uid-plugin-evpn"},
		{Kind: KindVolumePool, Name: "ceph-a", UID: "uid-pool-ceph-a"},
	}
	if got := Providers(in); !reflect.DeepEqual(got, want) {
		t.Fatalf("reachable: %+v, want %+v", got, want)
	}

	// A grant on the cell whose provider is no longer reachable from it, a
	// network grant of another plugin, and a Fence whose obligation names
	// a pool and a plugin the cell no longer reaches.
	in.Volumes = []runtimev1alpha1.VolumeAttachment{{Spec: runtimev1alpha1.VolumeAttachmentSpec{
		StorageProviderRef: &runtimev1alpha1.StorageProviderReference{Name: "ceph-moved", UID: "uid-pool-ceph-moved"}}}}
	in.Nets = []runtimev1alpha1.NetworkAttachment{{Spec: runtimev1alpha1.NetworkAttachmentSpec{PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "routed", UID: "plugin-uid"}}}}
	in.Fences = []runtimev1alpha1.Fence{{Spec: runtimev1alpha1.FenceSpec{Enforcers: []string{"volumepool/ceph-old", "evpn", "gone"}}}}
	want = []computev1alpha1.CellProvider{
		{Kind: KindNetworkPlugin, Name: "evpn", UID: "uid-plugin-evpn"},
		{Kind: KindNetworkPlugin, Name: "routed", UID: "uid-plugin-routed"},
		{Kind: KindVolumePool, Name: "ceph-a", UID: "uid-pool-ceph-a"},
		{Kind: KindVolumePool, Name: "ceph-moved", UID: "uid-pool-ceph-moved"},
		{Kind: KindVolumePool, Name: "ceph-old", UID: "uid-pool-ceph-old"},
	}
	if got := Providers(in); !reflect.DeepEqual(got, want) {
		t.Fatalf("with grants and obligations: %+v, want %+v", got, want)
	}

	// The grant's provider is named by its reference, even when its pool
	// was recreated under the name: the cell finds no report of it and
	// fails closed.
	in.Volumes[0].Spec.StorageProviderRef.UID = "uid-of-an-earlier-ceph-moved"
	if got := Providers(in); got[3].UID != "uid-of-an-earlier-ceph-moved" {
		t.Fatalf("a grant's provider by its reference: %+v", got[3])
	}
}

// TestProvidersCarryTheRequirement: a provider registered with
// HostReadiness Required is projected so, and only it; a volume grant
// without a storage provider names none (no label fallback).
func TestProvidersCarryTheRequirement(t *testing.T) {
	a, b := volumePool("ceph-a", "a"), volumePool("ceph-b", "a")
	a.Spec.HostReadiness = storagev1alpha1.HostReadinessRequired
	in := Inputs{
		Cell:    &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", Labels: map[string]string{"zone": "a"}}},
		Pools:   []storagev1alpha1.VolumePool{a, b, volumePool("ceph-c", "z")},
		Volumes: []runtimev1alpha1.VolumeAttachment{{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{storagev1alpha1.LabelVolumePool: "ceph-c"}}}},
	}
	want := []computev1alpha1.CellProvider{
		{Kind: KindVolumePool, Name: "ceph-a", UID: "uid-pool-ceph-a", ReadinessRequired: true},
		{Kind: KindVolumePool, Name: "ceph-b", UID: "uid-pool-ceph-b"},
	}
	if got := Providers(in); !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v, want %+v", got, want)
	}
}
