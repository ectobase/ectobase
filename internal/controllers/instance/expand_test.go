// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"encoding/json"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func testMachine() *computev1alpha1.Machine {
	size := resource.MustParse("10Gi")
	return &computev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "web-0", Namespace: "tenant-a", UID: "m-uid"},
		Spec: computev1alpha1.MachineSpec{
			MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
			CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"zone": "a"}},
			Interfaces: []computev1alpha1.MachineInterface{
				{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{
					ClassName: "evpn",
					Ref:       &computev1alpha1.TypedObjectReference{APIGroup: "evpn.ectobase.dev", Kind: "FabricNIC", Name: "web-0-eth0"},
				}},
				{Name: "eth1", Attachment: computev1alpha1.NetworkAttachmentSource{
					ClassName:  "evpn",
					Parameters: &runtime.RawExtension{Raw: []byte(`{"vni":42}`)},
				}},
			},
			Volumes: []computev1alpha1.MachineVolume{
				{Name: "root", VolumeRef: &computev1alpha1.LocalObjectReference{Name: "web-0-root"}},
				{Name: "scratch", EmptyDisk: &computev1alpha1.EmptyDiskSource{Size: &size}},
			},
		},
	}
}

func testClass() runtimev1alpha1.InstanceClass {
	return runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("2"),
		corev1.ResourceMemory: resource.MustParse("4Gi"),
	}}
}

// assertJSON compares the JSON encoding of got with the want document.
func assertJSON(t *testing.T, got any, want string) {
	t.Helper()
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var g, w any
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("bad want JSON: %v", err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("mismatch\n got: %s\nwant: %s", raw, want)
	}
}

func TestNames(t *testing.T) {
	m := testMachine()
	if got := InstanceName(m, 1); got != "web-0.e1" {
		t.Fatalf("InstanceName = %q", got)
	}
	if got := GrantName(m, 3, "eth0"); got != "web-0.e3.eth0" {
		t.Fatalf("GrantName = %q", got)
	}
}

func TestGrantNamesAreUnambiguous(t *testing.T) {
	a := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
	ae1 := &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "a-e1"}}
	if GrantName(a, 1, "e1-x") == GrantName(ae1, 1, "x") {
		t.Fatalf("grant names collide: %q", GrantName(a, 1, "e1-x"))
	}
}

func TestExpandInstance(t *testing.T) {
	assertJSON(t, ExpandInstance(testMachine(), 2, testClass(), nil), `{
		"kind": "MachineInstance",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {
			"name": "web-0.e2",
			"namespace": "tenant-a",
			"labels": {
				"runtime.ectobase.dev/machine-uid": "m-uid",
				"runtime.ectobase.dev/machine": "web-0",
				"runtime.ectobase.dev/epoch": "2"
			},
			"ownerReferences": [{
				"apiVersion": "compute.ectobase.dev/v1alpha1",
				"kind": "Machine",
				"name": "web-0",
				"uid": "m-uid",
				"controller": true,
				"blockOwnerDeletion": true
			}]
		},
		"spec": {
			"machineRef": {"name": "web-0", "uid": "m-uid"},
			"epoch": 2,
			"role": "Active",
			"power": "On",
			"class": {"name": "small", "resources": {"cpu": "2", "memory": "4Gi"}},
			"cellSelector": {"matchLabels": {"zone": "a"}},
			"interfaces": [
				{"name": "eth0", "attachmentName": "web-0.e2.eth0"},
				{"name": "eth1", "attachmentName": "web-0.e2.eth1"}
			],
			"volumes": [
				{"name": "root", "attachmentName": "web-0.e2.root"},
				{"name": "scratch", "emptyDisk": {"size": "10Gi"}}
			]
		}
	}`)
}

// testVolumes is the grant the root volume of testMachine gets: an epoch
// from its Volume's counter, the Volume's UID, and its pool.
func testVolumes() map[string]VolumeGrant {
	return map[string]VolumeGrant{"root": {Epoch: 7, VolumeUID: "v-uid", Pool: "vpool-a"}}
}

// testNetworks is what testMachine's interfaces pin: plugin
// evpn.ectobase.dev, its fabric selector, live migration, no host fencing.
func testNetworks() map[string]NetworkResolution {
	res := NetworkResolution{PluginRef: runtimev1alpha1.NetworkPluginReference{Name: "evpn.ectobase.dev", UID: "plugin-uid"}, LiveMigration: true, HostFencing: runtimev1alpha1.HostFencingNotRequired,
		Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: `plugin.attributes["evpn.ectobase.dev/fabric"].string == "default"`}}}}
	return map[string]NetworkResolution{"eth0": res, "eth1": res}
}

func TestExpandGrants(t *testing.T) {
	nets, vols := ExpandGrants(testMachine(), 2, "i-uid", testVolumes(), testNetworks())
	if len(nets) != 2 || len(vols) != 1 {
		t.Fatalf("got %d network and %d volume grants, want 2 and 1 (emptyDisk has no grant)", len(nets), len(vols))
	}

	owner := `[{
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"kind": "MachineInstance",
		"name": "web-0.e2",
		"uid": "i-uid",
		"controller": true,
		"blockOwnerDeletion": true
	}]`

	assertJSON(t, nets[0], `{
		"kind": "NetworkAttachment",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {
			"name": "web-0.e2.eth0",
			"namespace": "tenant-a",
			"labels": {
				"runtime.ectobase.dev/machine-uid": "m-uid",
				"runtime.ectobase.dev/machine": "web-0",
				"runtime.ectobase.dev/epoch": "2",
				"runtime.ectobase.dev/provider": "evpn.ectobase.dev"
			},
			"ownerReferences": `+owner+`
		},
		"spec": {
			"className": "evpn",
			"instanceName": "web-0.e2",
			"instanceUID": "i-uid",
			"interface": "eth0",
			"backendRef": {"apiGroup": "evpn.ectobase.dev", "kind": "FabricNIC", "name": "web-0-eth0"},
			"epoch": 2,
			"mode": "Active",
			"pluginRef": {"name": "evpn.ectobase.dev", "uid": "plugin-uid"},
			"selectors": [{"cel": {"expression": "plugin.attributes[\"evpn.ectobase.dev/fabric\"].string == \"default\""}}],
			"liveMigration": true,
			"hostFencing": "NotRequired"
		}
	}`)

	assertJSON(t, nets[1].Spec, `{
		"className": "evpn",
		"instanceName": "web-0.e2",
		"instanceUID": "i-uid",
		"interface": "eth1",
		"parameters": {"vni": 42},
		"epoch": 2,
		"mode": "Active",
		"pluginRef": {"name": "evpn.ectobase.dev", "uid": "plugin-uid"},
		"selectors": [{"cel": {"expression": "plugin.attributes[\"evpn.ectobase.dev/fabric\"].string == \"default\""}}],
		"liveMigration": true,
			"hostFencing": "NotRequired"
	}`)

	assertJSON(t, vols[0], `{
		"kind": "VolumeAttachment",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {
			"name": "web-0.e2.root",
			"namespace": "tenant-a",
			"labels": {
				"runtime.ectobase.dev/machine-uid": "m-uid",
				"runtime.ectobase.dev/machine": "web-0",
				"runtime.ectobase.dev/epoch": "2",
				"storage.ectobase.dev/volume-uid": "v-uid",
				"storage.ectobase.dev/volume-pool": "vpool-a"
			},
			"ownerReferences": `+owner+`
		},
		"spec": {
			"volumeRef": {"name": "web-0-root"},
			"instanceName": "web-0.e2",
			"instanceUID": "i-uid",
			"volume": "root",
			"epoch": 7,
			"mode": "Active"
		}
	}`)
}

func TestExpandGrantsVolumes(t *testing.T) {
	if _, vols := ExpandGrants(testMachine(), 2, "i-uid", nil, testNetworks()); len(vols) != 0 {
		t.Fatalf("a volume without a grant got an attachment: %+v", vols)
	}
	_, vols := ExpandGrants(testMachine(), 2, "i-uid", map[string]VolumeGrant{"root": {Epoch: 1, VolumeUID: "v-uid"}}, testNetworks())
	if len(vols) != 1 {
		t.Fatalf("got %d volume grants, want 1", len(vols))
	}
	if _, ok := vols[0].Labels[storagev1alpha1.LabelVolumePool]; ok {
		t.Fatalf("an unplaced Volume's attachment got a pool label: %v", vols[0].Labels)
	}
	if nets, _ := ExpandGrants(testMachine(), 2, "i-uid", nil, map[string]NetworkResolution{"eth1": testNetworks()["eth1"]}); len(nets) != 1 || *nets[0].Spec.Interface != "eth1" {
		t.Fatalf("an interface without a resolution got a grant: %+v", nets)
	}
}

func TestExpandIsDeterministic(t *testing.T) {
	a, _ := json.Marshal(ExpandInstance(testMachine(), 1, testClass(), nil))
	b, _ := json.Marshal(ExpandInstance(testMachine(), 1, testClass(), nil))
	if string(a) != string(b) {
		t.Fatalf("ExpandInstance is not deterministic:\n%s\n%s", a, b)
	}
	n1, v1 := ExpandGrants(testMachine(), 1, "i", testVolumes(), testNetworks())
	n2, v2 := ExpandGrants(testMachine(), 1, "i", testVolumes(), testNetworks())
	ga, _ := json.Marshal([]any{n1, v1})
	gb, _ := json.Marshal([]any{n2, v2})
	if string(ga) != string(gb) {
		t.Fatalf("ExpandGrants is not deterministic:\n%s\n%s", ga, gb)
	}
}

func TestExpandInstancePower(t *testing.T) {
	m := testMachine()
	if got := *ExpandInstance(m, 1, testClass(), nil).Spec.Power; got != runtimev1alpha1.PowerOn {
		t.Fatalf("power of a Machine without one = %q, want On", got)
	}
	m.Spec.Power = computev1alpha1.PowerOff
	if got := *ExpandInstance(m, 1, testClass(), nil).Spec.Power; got != runtimev1alpha1.PowerOff {
		t.Fatalf("power = %q, want Off", got)
	}
}

func TestExpandInstanceCarriesTheClassRecoveryAndThePreviousCell(t *testing.T) {
	class := testClass()
	class.Recovery = &runtimev1alpha1.InstanceRecovery{Policy: runtimev1alpha1.RecoveryPolicyWait}
	got := ExpandInstance(testMachine(), 2, class, &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"})
	if got.Spec.Class.Recovery == nil || *got.Spec.Class.Recovery.Policy != runtimev1alpha1.RecoveryPolicyWait {
		t.Fatalf("class = %+v, want the Wait policy copied", got.Spec.Class)
	}
	if p := got.Spec.PreviousCellRef; p == nil || *p.Name != "cell-a" || *p.UID != "c1" {
		t.Fatalf("previousCellRef = %+v, want cell-a (c1)", p)
	}

	first := ExpandInstance(testMachine(), 1, testClass(), nil)
	if first.Spec.Class.Recovery != nil || first.Spec.PreviousCellRef != nil {
		t.Fatalf("an instance without either got %+v and %+v", first.Spec.Class.Recovery, first.Spec.PreviousCellRef)
	}
}

// TestExpandGrantsNameTheInstanceUID: every grant names its instance's UID
// in spec.instanceUID (immutable, cell-controllers spec §12), equal to its
// controller ownerReference's.
func TestExpandGrantsNameTheInstanceUID(t *testing.T) {
	nets, vols := ExpandGrants(testMachine(), 2, "i-uid", testVolumes(), testNetworks())
	if len(nets) == 0 || len(vols) == 0 {
		t.Fatalf("%d network and %d volume grants", len(nets), len(vols))
	}
	for _, n := range nets {
		if n.Spec.InstanceUID == nil || *n.Spec.InstanceUID != "i-uid" || *n.OwnerReferences[0].UID != *n.Spec.InstanceUID {
			t.Errorf("network grant %s: instanceUID %v", *n.Name, n.Spec.InstanceUID)
		}
	}
	for _, v := range vols {
		if v.Spec.InstanceUID == nil || *v.Spec.InstanceUID != "i-uid" || *v.OwnerReferences[0].UID != *v.Spec.InstanceUID {
			t.Errorf("volume grant %s: instanceUID %v", *v.Name, v.Spec.InstanceUID)
		}
	}
}

// TestExpandGrantsStorageProvider (user decision 2026-12-20): a placed
// Volume's attachment names its pool as its storage provider, by name and
// UID, with the pool label; a pool whose UID is unknown yet gets the label
// only.
func TestExpandGrantsStorageProvider(t *testing.T) {
	_, vols := ExpandGrants(testMachine(), 2, "i-uid", map[string]VolumeGrant{"root": {Epoch: 1, VolumeUID: "v-uid", Pool: "vpool-a", PoolUID: "pool-uid"}}, testNetworks())
	if ref := vols[0].Spec.StorageProviderRef; ref == nil || *ref.Name != "vpool-a" || *ref.UID != "pool-uid" {
		t.Fatalf("storage provider %+v, want vpool-a/pool-uid", ref)
	}
	if vols[0].Labels[storagev1alpha1.LabelVolumePool] != "vpool-a" {
		t.Fatalf("labels %v", vols[0].Labels)
	}
	_, vols = ExpandGrants(testMachine(), 2, "i-uid", map[string]VolumeGrant{"root": {Epoch: 1, VolumeUID: "v-uid", Pool: "vpool-a"}}, testNetworks())
	if vols[0].Spec.StorageProviderRef != nil {
		t.Fatalf("a pool of unknown UID named as the provider: %+v", vols[0].Spec.StorageProviderRef)
	}
}
