// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"reflect"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

var now = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func res(cpu, mem string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(mem),
	}
}

func lease(name string, renewed time.Time, seconds int32) coordinationv1.Lease {
	t := metav1.NewMicroTime(renewed)
	return coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       coordinationv1.LeaseSpec{RenewTime: &t, LeaseDurationSeconds: &seconds},
	}
}

func host(name, pool string, capacity corev1.ResourceList) runtimev1alpha1.Host {
	return runtimev1alpha1.Host{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{runtimev1alpha1.LabelPool: pool}},
		Spec:       runtimev1alpha1.HostSpec{Resources: capacity},
	}
}

func instance(name, class string, resources corev1.ResourceList, hostName string) runtimev1alpha1.MachineInstance {
	inst := runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: apitypes.UID("uid-" + name)},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			Epoch: 1,
			Role:  runtimev1alpha1.RoleActive,
			Class: runtimev1alpha1.InstanceClass{Name: class, Resources: resources},
		},
	}
	if hostName != "" {
		inst.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: hostName}
	}
	return inst
}

func terminating(inst runtimev1alpha1.MachineInstance) runtimev1alpha1.MachineInstance {
	ts := metav1.NewTime(now)
	inst.DeletionTimestamp = &ts
	return inst
}

func TestLive(t *testing.T) {
	fresh := lease("h", now.Add(-10*time.Second), 40)
	expired := lease("h", now.Add(-50*time.Second), 40)
	edge := lease("h", now.Add(-40*time.Second), 40)
	tests := []struct {
		name  string
		lease *coordinationv1.Lease
		want  bool
	}{
		{"no lease", nil, false},
		{"never renewed", &coordinationv1.Lease{}, false},
		{"renewed within its duration", &fresh, true},
		{"expired", &expired, false},
		{"expiring right now", &edge, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Live(tt.lease, now); got != tt.want {
				t.Fatalf("Live = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestExpiry(t *testing.T) {
	l := lease("h", now, 40)
	if got, ok := Expiry(&l); !ok || !got.Equal(now.Add(40*time.Second)) {
		t.Fatalf("Expiry = %v, %v; want %v, true", got, ok, now.Add(40*time.Second))
	}
	if _, ok := Expiry(&coordinationv1.Lease{}); ok {
		t.Fatal("a lease never renewed has no expiry")
	}
}

func TestFree(t *testing.T) {
	free := Free(HostInfo{Name: "h", Capacity: res("4", "8Gi"), Used: res("1500m", "2Gi")})
	if got := free.Cpu().MilliValue(); got != 2500 {
		t.Errorf("free cpu = %dm, want 2500m", got)
	}
	if got := free.Memory().Value(); got != 6<<30 {
		t.Errorf("free memory = %d, want 6Gi", got)
	}
	unused := Free(HostInfo{Capacity: res("2", "2Gi")})
	if got := unused.Cpu().MilliValue(); got != 2000 {
		t.Errorf("free cpu of an unused host = %dm, want 2000m", got)
	}
}

func TestFitCount(t *testing.T) {
	tests := []struct {
		name        string
		free, class corev1.ResourceList
		want        int64
	}{
		{"limited by memory", res("4", "8Gi"), res("1", "4Gi"), 2},
		{"limited by cpu", res("1200m", "8Gi"), res("500m", "1Gi"), 2},
		{"exact fit", res("1", "1Gi"), res("1", "1Gi"), 1},
		{"nothing free", res("0", "0"), res("1", "1Gi"), 0},
		{"overcommitted", res("-1", "1Gi"), res("1", "1Gi"), 0},
		{"class without cpu", res("4", "8Gi"), corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FitCount(tt.free, tt.class); got != tt.want {
				t.Fatalf("FitCount = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestChoose(t *testing.T) {
	class := res("1", "1Gi")
	hosts := []HostInfo{
		{Name: "b", Capacity: res("4", "4Gi"), Used: res("2", "2Gi")},
		{Name: "a", Capacity: res("4", "4Gi")},
		{Name: "full", Capacity: res("4", "4Gi"), Used: res("4", "4Gi")},
	}
	if got, ok := Choose(hosts, class); !ok || got != "b" {
		t.Errorf("Choose = %q, %v; want the most allocated host that fits, b", got, ok)
	}
	ties := []HostInfo{{Name: "d", Capacity: res("4", "4Gi")}, {Name: "c", Capacity: res("4", "4Gi")}}
	if got, ok := Choose(ties, class); !ok || got != "c" {
		t.Errorf("Choose = %q, %v; want the lexically smallest of equally allocated hosts, c", got, ok)
	}
	if got, ok := Choose(hosts[2:], class); ok {
		t.Errorf("Choose = %q on a full host; want no fit", got)
	}
	if got, ok := Choose(hosts, res("8", "8Gi")); ok {
		t.Errorf("Choose = %q for a class larger than every host; want no fit", got)
	}
}

func TestUsage(t *testing.T) {
	used := Usage([]runtimev1alpha1.MachineInstance{
		instance("x", "small", res("1", "1Gi"), "h1"),
		instance("y", "large", res("2", "2Gi"), "h1"),
		instance("queued", "large", res("8", "8Gi"), ""),
		terminating(instance("z", "small", res("1", "1Gi"), "h2")),
	})
	if len(used) != 2 {
		t.Fatalf("usage has %d hosts, want 2 (unbound instances use no host)", len(used))
	}
	h1, h2 := used["h1"], used["h2"]
	if got := h1.Cpu().MilliValue(); got != 3000 {
		t.Errorf("h1 cpu = %dm, want 3000m", got)
	}
	if got := h1.Memory().Value(); got != 3<<30 {
		t.Errorf("h1 memory = %d, want 3Gi", got)
	}
	if got := h2.Cpu().MilliValue(); got != 1000 {
		t.Errorf("h2 cpu = %dm, want 1000m: a terminating instance holds its host until released", got)
	}

	AddUsage(used, "h3", res("500m", "1Gi"))
	h3 := used["h3"]
	if got := h3.Cpu().MilliValue(); got != 500 {
		t.Errorf("AddUsage to a new host: cpu = %dm, want 500m", got)
	}
}

func TestLiveHosts(t *testing.T) {
	hosts := []runtimev1alpha1.Host{
		host("live", "pool-a", res("4", "4Gi")),
		host("stale", "pool-a", res("4", "4Gi")),
		host("leaseless", "pool-a", res("4", "4Gi")),
		host("elsewhere", "pool-b", res("4", "4Gi")),
	}
	leases := []coordinationv1.Lease{
		lease("live", now, 40),
		lease("stale", now.Add(-time.Hour), 40),
		lease("elsewhere", now, 40),
	}
	used := map[string]corev1.ResourceList{"live": res("1", "1Gi")}

	got := LiveHosts("pool-a", hosts, leases, used, now)
	if len(got) != 1 || got[0].Name != "live" {
		t.Fatalf("LiveHosts = %+v, want only host live", got)
	}
	if got[0].Used.Cpu().MilliValue() != 1000 || got[0].Capacity.Cpu().MilliValue() != 4000 {
		t.Fatalf("LiveHosts carried capacity %v and usage %v", got[0].Capacity, got[0].Used)
	}
}

func TestBindable(t *testing.T) {
	inst := func() *runtimev1alpha1.MachineInstance {
		i := instance("web", "small", res("1", "1Gi"), "")
		i.Spec.MachineRef = runtimev1alpha1.MachineReference{Name: "web", UID: "m-web"}
		i.Spec.Interfaces = []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}}
		i.Spec.Volumes = []runtimev1alpha1.InstanceVolume{
			{Name: "root", AttachmentName: "web.root"},
			{Name: "scratch", EmptyDisk: &runtimev1alpha1.EmptyDiskSource{}},
		}
		return &i
	}
	na := func(phase runtimev1alpha1.GrantPhase, epoch int64) map[string]*runtimev1alpha1.NetworkAttachment {
		return map[string]*runtimev1alpha1.NetworkAttachment{"web.eth0": {
			Spec:   runtimev1alpha1.NetworkAttachmentSpec{Epoch: epoch},
			Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: phase},
		}}
	}
	// va is the root volume grant copy, Ready or not, for the named instance,
	// owned by the instance copy uid-web. Its epoch is the volume's own (7), not the instance's (1).
	va := func(phase runtimev1alpha1.GrantPhase, instance string, mutate ...func(*runtimev1alpha1.VolumeAttachment)) map[string]*runtimev1alpha1.VolumeAttachment {
		copied := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web", UID: "uid-web"}}},
			Spec:       runtimev1alpha1.VolumeAttachmentSpec{InstanceName: instance, Epoch: 7},
			Status:     runtimev1alpha1.VolumeAttachmentStatus{Phase: phase},
		}
		for _, m := range mutate {
			m(copied)
		}
		return map[string]*runtimev1alpha1.VolumeAttachment{"web.root": copied}
	}
	ready := runtimev1alpha1.GrantPhaseReady
	ofEarlierInstance := func(va *runtimev1alpha1.VolumeAttachment) {
		va.OwnerReferences[0].UID = "uid-web-earlier"
	}
	labelledOnly := func(va *runtimev1alpha1.VolumeAttachment) {
		va.OwnerReferences = nil
		va.Labels = map[string]string{runtimev1alpha1.LabelMachineUID: "m-web"}
	}
	deleting := func(va *runtimev1alpha1.VolumeAttachment) {
		ts := metav1.NewTime(now)
		va.DeletionTimestamp = &ts
	}

	tests := []struct {
		name   string
		mutate func(*runtimev1alpha1.MachineInstance)
		nets   map[string]*runtimev1alpha1.NetworkAttachment
		vols   map[string]*runtimev1alpha1.VolumeAttachment
		want   bool
	}{
		{"every grant Ready for the instance", nil, na(ready, 1), va(ready, "web"), true},
		{"a grant copy missing", nil, nil, va(ready, "web"), false},
		{"a grant not Ready", nil, na(runtimev1alpha1.GrantPhaseConstrained, 1), va(ready, "web"), false},
		{"a network grant of another epoch", nil, na(ready, 2), va(ready, "web"), false},
		{"a volume grant of another instance", nil, na(ready, 1), va(ready, "web-old"), false},
		{"a volume grant not Ready", nil, na(ready, 1), va(runtimev1alpha1.GrantPhaseConstrained, "web"), false},
		{"a volume grant of an earlier incarnation of the Machine", nil, na(ready, 1), va(ready, "web", ofEarlierInstance), false},
		{"a volume grant carrying only the Machine's UID label", nil, na(ready, 1), va(ready, "web", labelledOnly), false},
		{"a volume grant naming the instance, owned by none", nil, na(ready, 1), va(ready, "web", func(va *runtimev1alpha1.VolumeAttachment) {
			va.OwnerReferences = nil
		}), false},
		{"a volume grant being deleted", nil, na(ready, 1), va(ready, "web", deleting), false},
		{"already bound", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: "h"}
		}, na(ready, 1), va(ready, "web"), false},
		{"a migration target", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role = runtimev1alpha1.RoleMigrationTarget
		}, na(ready, 1), va(ready, "web"), false},
		{"terminating", func(i *runtimev1alpha1.MachineInstance) {
			*i = terminating(*i)
		}, na(ready, 1), va(ready, "web"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			i := inst()
			if tt.mutate != nil {
				tt.mutate(i)
			}
			if got := Bindable(i, tt.nets, tt.vols); got != tt.want {
				t.Fatalf("Bindable = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCapacity(t *testing.T) {
	hosts := []HostInfo{
		{Name: "h1", Capacity: res("2", "2Gi"), Used: res("1", "1Gi")},
		{Name: "h2", Capacity: res("2", "2Gi")},
	}
	instances := []runtimev1alpha1.MachineInstance{
		instance("bound", "small", res("1", "1Gi"), "h1"),
		instance("queued", "small", res("1", "1Gi"), ""),
		terminating(instance("leaving", "small", res("1", "1Gi"), "h2")),
	}
	classes := map[string]corev1.ResourceList{
		"small": res("1", "1Gi"),
		"large": res("4", "4Gi"),
	}

	got := Capacity(hosts, instances, classes)
	want := []ClassCapacity{
		{Name: "large", Allocatable: 0, Allocated: 0},
		// fits: h1 has 1 free, h2 has 2 free; one queued instance claims one.
		{Name: "small", Allocatable: 2, Allocated: 2},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Capacity = %+v, want %+v", got, want)
	}

	if got := Capacity(nil, instances, classes); got[1].Allocatable != 0 {
		t.Fatalf("allocatable without live hosts = %d, want 0 (never negative)", got[1].Allocatable)
	}
}

func TestBecameLive(t *testing.T) {
	live := lease("h", now.Add(-10*time.Second), 40)
	stale := lease("h", now.Add(-time.Hour), 40)
	renewed := lease("h", now, 40)
	tests := []struct {
		name     string
		old, new *coordinationv1.Lease
		want     bool
	}{
		{"created live", nil, &live, true},
		{"created stale", nil, &stale, false},
		{"stale renewed", &stale, &renewed, true},
		{"live renewed: a heartbeat", &live, &renewed, false},
		{"live let lapse", &live, &stale, false},
		{"stale stays stale", &stale, &stale, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := BecameLive(tc.old, tc.new, now); got != tc.want {
				t.Fatalf("BecameLive = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLiveHostsLeavesLostHostsOut(t *testing.T) {
	lost := host("h-lost", "p", res("4", "8Gi"))
	lost.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLeaseExpired}}
	returned := host("h-returned", "p", res("4", "8Gi"))
	returned.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: "Returned"}}
	leases := []coordinationv1.Lease{lease("h-lost", now, 40), lease("h-returned", now, 40)}

	live := LiveHosts("p", []runtimev1alpha1.Host{lost, returned}, leases, nil, now)
	if len(live) != 1 || live[0].Name != "h-returned" {
		t.Fatalf("live hosts = %+v, want only h-returned: a Lost host is out whatever its Lease says", live)
	}
	if !HostLost(&lost) || HostLost(&returned) {
		t.Fatal("HostLost must follow the Lost condition's status")
	}
}
