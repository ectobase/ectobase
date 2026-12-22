// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"reflect"
	"slices"
	"testing"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/fakes"
)

func TestVolumeNeeds(t *testing.T) {
	inst := &runtimev1alpha1.MachineInstance{Spec: runtimev1alpha1.MachineInstanceSpec{Volumes: []runtimev1alpha1.InstanceVolume{
		{Name: "root", AttachmentName: "web.root"},
		{Name: "scratch", EmptyDisk: &runtimev1alpha1.EmptyDiskSource{}},
		{Name: "bad", AttachmentName: "web.bad"},
		{Name: "missing", AttachmentName: "web.missing"},
	}}}
	copyOf := func(context []byte) *runtimev1alpha1.VolumeAttachment {
		return &runtimev1alpha1.VolumeAttachment{Status: runtimev1alpha1.VolumeAttachmentStatus{Context: context}}
	}
	got := VolumeNeeds(inst, map[string]*runtimev1alpha1.VolumeAttachment{
		"web.root": copyOf(fakes.VolumeContext("v")), "web.bad": copyOf([]byte("not a connection"))})
	if want := []VolumeNeed{{Volume: "root", Driver: "fake"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("needs %+v, want %+v", got, want)
	}
}

func TestVolumeFit(t *testing.T) {
	plugin := func(name string, ready bool, ambiguous []string, drivers ...string) runtimev1alpha1.VolumePlugin {
		return runtimev1alpha1.VolumePlugin{Name: name, Ready: ready, Drivers: drivers, AmbiguousDrivers: ambiguous}
	}
	host := func(name string, plugins ...runtimev1alpha1.VolumePlugin) HostInfo {
		return HostInfo{Name: name, VolumePlugins: plugins}
	}
	rbd := []VolumeNeed{{Volume: "root", Driver: "rbd"}}
	hosts := []HostInfo{
		host("h-none"),
		host("h-other", plugin("local.test", true, nil, "local")),
		host("h-down", plugin("ceph.test", false, nil, "rbd")),
		host("h-marked", plugin("ceph.test", true, []string{"rbd"}, "rbd", "cephfs")),
		host("h-twice", plugin("ceph.test", true, nil, "rbd"), plugin("other.test", false, nil, "rbd")),
	}
	good := host("h-good", plugin("ceph.test", true, []string{"cephfs"}, "cephfs", "rbd"), plugin("local.test", false, nil, "local"))

	if fit, misfits := VolumeFit(append(slices.Clone(hosts), good), rbd); !slices.Equal(hostNames(fit), []string{"h-good"}) || misfits != nil {
		t.Errorf("fit %v, misfits %v: want h-good alone", hostNames(fit), misfits)
	}
	fit, misfits := VolumeFit(hosts, rbd)
	want := []HostMisfit{
		{Host: "h-down", Reason: "volume root: volume plugin ceph.test, which serves driver rbd, fails its check"},
		{Host: "h-marked", Reason: "volume root: driver rbd is ambiguous (ceph.test)"},
		{Host: "h-none", Reason: "volume root: no volume plugin serves driver rbd"},
		{Host: "h-other", Reason: "volume root: no volume plugin serves driver rbd"},
		{Host: "h-twice", Reason: "volume root: driver rbd is ambiguous (ceph.test, other.test)"},
	}
	if len(fit) != 0 || !reflect.DeepEqual(misfits, want) {
		t.Errorf("fit %v, misfits\n%v\nwant none and\n%v", hostNames(fit), misfits, want)
	}
	if _, misfits := VolumeFit([]HostInfo{good}, append(slices.Clone(rbd), VolumeNeed{Volume: "data", Driver: "local"})); len(misfits) != 1 {
		t.Errorf("misfits %v: want every volume's driver served", misfits)
	}
	if fit, _ := VolumeFit(hosts, nil); len(fit) != len(hosts) {
		t.Errorf("fit %v: want every host for an instance without volumes", hostNames(fit))
	}
}
