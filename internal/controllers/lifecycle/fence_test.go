// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func testMachine() *computev1alpha1.Machine {
	return &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web", UID: "m-uid"}}
}

func network(iface, provider, class string) runtimev1alpha1.NetworkAttachment {
	na := runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e2." + iface, Labels: map[string]string{}},
		Spec:       runtimev1alpha1.NetworkAttachmentSpec{ClassName: class, Interface: iface, Epoch: 2},
	}
	if provider != "" {
		na.Labels[runtimev1alpha1.LabelProvider] = provider
	}
	return na
}

func volume(name, uid, pool string, epoch int64) runtimev1alpha1.VolumeAttachment {
	va := runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e2." + name, Labels: map[string]string{}},
		Spec:       runtimev1alpha1.VolumeAttachmentSpec{Volume: name, Epoch: epoch},
	}
	if uid != "" {
		va.Labels[storagev1alpha1.LabelVolumeUID] = uid
	}
	if pool != "" {
		va.Labels[storagev1alpha1.LabelVolumePool] = pool
	}
	return va
}

func TestFenceFor(t *testing.T) {
	m := testMachine()
	nets := []runtimev1alpha1.NetworkAttachment{
		network("eth1", "evpn", "evpn"),
		network("eth0", "evpn", "evpn"),
		network("eth2", "", "sriov"),
	}
	vols := []runtimev1alpha1.VolumeAttachment{
		volume("root", "v-root", "vpool-b", 7),
		volume("data", "v-data", "vpool-a", 3),
		volume("unplaced", "v-new", "", 1),
		volume("unlabelled", "", "vpool-a", 4),
	}
	got := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, nets, vols)

	if got.Namespace != "tenant-a" || got.Name != "web.e2" {
		t.Fatalf("named %s/%s, want tenant-a/web.e2", got.Namespace, got.Name)
	}
	wantLabels := map[string]string{
		runtimev1alpha1.LabelMachineUID: "m-uid",
		runtimev1alpha1.LabelMachine:    "web",
		runtimev1alpha1.LabelEpoch:      "2",
	}
	if !reflect.DeepEqual(got.Labels, wantLabels) {
		t.Errorf("labels = %v, want %v", got.Labels, wantLabels)
	}
	if len(got.OwnerReferences) != 1 || got.OwnerReferences[0].UID != "m-uid" || got.OwnerReferences[0].Kind != "Machine" ||
		got.OwnerReferences[0].Controller != nil {
		t.Errorf("owner references = %+v, want the Machine, not as controller", got.OwnerReferences)
	}
	want := runtimev1alpha1.FenceSpec{
		MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
		Epoch:      2,
		Reason:     runtimev1alpha1.FenceReasonHostLost,
		Network:    &runtimev1alpha1.FenceNetwork{MachineUID: "m-uid", UpToEpoch: 2, Interfaces: []string{"eth0", "eth1", "eth2"}},
		Volumes: []runtimev1alpha1.FenceVolume{
			{VolumeUID: "v-data", UpToEpoch: 3, Pool: "vpool-a"},
			{VolumeUID: "v-root", UpToEpoch: 7, Pool: "vpool-b"},
		},
		Enforcers: []string{"evpn", "sriov", "volumepool/vpool-a", "volumepool/vpool-b"},
	}
	if !reflect.DeepEqual(got.Spec, want) {
		t.Fatalf("spec =\n%+v\nwant\n%+v", got.Spec, want)
	}
}

func TestFenceForAnEpochWithoutGrants(t *testing.T) {
	got := FenceFor(testMachine(), 1, runtimev1alpha1.FenceReasonManual, nil, nil)
	if got.Spec.Network != nil || got.Spec.Volumes != nil || got.Spec.Enforcers != nil {
		t.Fatalf("spec = %+v, want nothing to fence and no enforcer", got.Spec)
	}
}

func TestUnenforcedAndComplete(t *testing.T) {
	f := &runtimev1alpha1.Fence{
		Spec: runtimev1alpha1.FenceSpec{Enforcers: []string{"evpn", "volumepool/a", "volumepool/b"}},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerEnforced},
			{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed, Message: "backend down"},
			{Name: "stranger", Phase: runtimev1alpha1.FenceEnforcerFailed},
		}},
	}
	missing, failed := Unenforced(f)
	if !reflect.DeepEqual(missing, []string{"volumepool/b"}) {
		t.Errorf("missing = %v, want [volumepool/b]", missing)
	}
	if len(failed) != 1 || failed[0].Name != "volumepool/a" || failed[0].Message != "backend down" {
		t.Errorf("failed = %+v, want volumepool/a with its message; an enforcer the Fence does not name does not count", failed)
	}
	if Complete(f) {
		t.Fatal("a Fence without the Complete condition is complete")
	}
	f.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionComplete, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonEnforced}}
	if !Complete(f) {
		t.Fatal("a Fence with Complete=True is not complete")
	}
}
