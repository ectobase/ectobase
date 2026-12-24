// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/internal/liveness"
)

var now = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

// cfg is the cell configuration the tests decide with.
var cfg = runtimev1alpha1.CellConfigurationSpec{LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}}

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
		Spec: coordinationv1.LeaseSpec{HolderIdentity: new(hostlease.Holder(apitypes.UID("hu-"+name), "0f6c1e2a-8a3b-4c5d-9e7f-102030405060")),
			RenewTime: &t, LeaseDurationSeconds: &seconds},
	}
}

// host is a Ready host of the cell.
func host(name string, capacity corev1.ResourceList) runtimev1alpha1.Host {
	return runtimev1alpha1.Host{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: apitypes.UID("hu-" + name), Labels: map[string]string{}},
		Spec:       runtimev1alpha1.HostSpec{Resources: capacity},
		Status: runtimev1alpha1.HostStatus{HostGeneration: &runtimev1alpha1.HostGeneration{Name: "x", BootID: "boot-1"},
			Conditions: []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Test"}}},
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
		inst.Spec.HostRef = &runtimev1alpha1.HostReference{Name: hostName, UID: "host-uid", Generation: "x"}
	}
	return inst
}

func terminating(inst runtimev1alpha1.MachineInstance) runtimev1alpha1.MachineInstance {
	ts := metav1.NewTime(now)
	inst.DeletionTimestamp = &ts
	return inst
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

// TestLiveHosts: a host counts once its Lease is seen renewed
// (liveness.Observer.Renewed), by the local clock, whatever its renewer's
// clock says. A renewTime only found at a start (stale: its renewer may
// have died while nothing watched) makes no host eligible until a renewal
// is seen; a renewTime from the future is no evidence either, unless it
// changes.
func TestLiveHosts(t *testing.T) {
	hosts := []runtimev1alpha1.Host{
		host("live", res("4", "4Gi")),
		host("skewed", res("4", "4Gi")),
		host("ahead", res("4", "4Gi")),
		host("frozen-ahead", res("4", "4Gi")),
		host("stale", res("4", "4Gi")),
		host("leaseless", res("4", "4Gi")),
	}
	var o liveness.Observer
	leases := func(at time.Time) []coordinationv1.Lease {
		return []coordinationv1.Lease{
			lease("live", at, 40),
			// Renewed by a clock three hours behind, every time it is looked at.
			lease("skewed", at.Add(-3*time.Hour), 40),
			// Renewed by a clock three hours ahead.
			lease("ahead", at.Add(3*time.Hour), 40),
			// Written once by a clock three hours ahead, never again.
			lease("frozen-ahead", now.Add(3*time.Hour), 40),
			// Written once, before this process started; never renewed since.
			lease("stale", now, 40),
		}
	}
	used := map[string]corev1.ResourceList{"live": res("1", "1Gi")}
	renewedAt := func(at time.Time) func(*coordinationv1.Lease) bool {
		return func(l *coordinationv1.Lease) bool { return o.Renewed(l, at) }
	}

	if got := LiveHosts(hosts, leases(now), used, renewedAt(now), now, cfg); len(got) != 0 {
		t.Fatalf("LiveHosts at the first look = %v, want none: a renewTime only found is no renewal seen", hostNames(got))
	}

	later := now.Add(10 * time.Second)
	got := LiveHosts(hosts, leases(later), used, renewedAt(later), later, cfg)
	if names := hostNames(got); !reflect.DeepEqual(names, []string{"live", "skewed", "ahead"}) {
		t.Fatalf("LiveHosts after a renewal = %v, want the hosts seen renewed, the skewed ones included", names)
	}
	if got[0].Used.Cpu().MilliValue() != 1000 || got[0].Capacity.Cpu().MilliValue() != 4000 {
		t.Fatalf("LiveHosts carried capacity %v and usage %v", got[0].Capacity, got[0].Used)
	}

	muchLater := now.Add(time.Hour)
	got = LiveHosts(hosts, leases(later), used, renewedAt(muchLater), muchLater, cfg)
	if len(got) != 0 {
		t.Fatalf("LiveHosts an hour after the last renewal = %v, want none", hostNames(got))
	}
}

func hostNames(infos []HostInfo) []string {
	var names []string
	for _, h := range infos {
		names = append(names, h.Name)
	}
	return names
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
	// na is the eth0 network grant copy, owned by the instance copy uid-web,
	// or by owner when one is given.
	na := func(phase runtimev1alpha1.GrantPhase, epoch int64, owner ...apitypes.UID) map[string]*runtimev1alpha1.NetworkAttachment {
		uid := apitypes.UID("uid-web")
		if len(owner) > 0 {
			uid = owner[0]
		}
		return map[string]*runtimev1alpha1.NetworkAttachment{"web.eth0": {
			ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web", UID: uid}}},
			Spec:       runtimev1alpha1.NetworkAttachmentSpec{Epoch: epoch},
			Status:     runtimev1alpha1.NetworkAttachmentStatus{Phase: phase},
		}}
	}
	// va is the root volume grant copy, Ready or not, for the named instance,
	// owned by the instance copy uid-web. Its epoch is the volume's own (7), not the instance's (1).
	va := func(phase runtimev1alpha1.GrantPhase, instance string, mutate ...func(*runtimev1alpha1.VolumeAttachment)) map[string]*runtimev1alpha1.VolumeAttachment {
		copied := &runtimev1alpha1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", Name: "web", UID: "uid-web"}}},
			Spec:       runtimev1alpha1.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: "test-instance-uid", Epoch: 7},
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
		// A lingering same-name copy of an earlier incarnation of the Machine,
		// Ready at the same epoch.
		{"a network grant of an earlier incarnation of the Machine", nil, na(ready, 1, "uid-web-earlier"), va(ready, "web"), false},
		{"a volume grant of another instance", nil, na(ready, 1), va(ready, "web-old"), false},
		{"a volume grant not Ready", nil, na(ready, 1), va(runtimev1alpha1.GrantPhaseConstrained, "web"), false},
		{"a volume grant of an earlier incarnation of the Machine", nil, na(ready, 1), va(ready, "web", ofEarlierInstance), false},
		{"a volume grant carrying only the Machine's UID label", nil, na(ready, 1), va(ready, "web", labelledOnly), false},
		{"a volume grant naming the instance, owned by none", nil, na(ready, 1), va(ready, "web", func(va *runtimev1alpha1.VolumeAttachment) {
			va.OwnerReferences = nil
		}), false},
		{"a volume grant being deleted", nil, na(ready, 1), va(ready, "web", deleting), false},
		{"already bound", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "h", UID: "host-uid", Generation: "x"}
		}, na(ready, 1), va(ready, "web"), false},
		{"a migration target", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role = runtimev1alpha1.RoleMigrationTarget
		}, na(ready, 1), va(ready, "web"), true},
		{"a migration target with a grant not Ready", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role = runtimev1alpha1.RoleMigrationTarget
		}, na(runtimev1alpha1.GrantPhaseConstrained, 1), va(ready, "web"), false},
		{"neither Active nor a migration target", func(i *runtimev1alpha1.MachineInstance) {
			i.Spec.Role = runtimev1alpha1.Role("Other")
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

func TestLiveHostsLeavesLostHostsOut(t *testing.T) {
	lost := host("h-lost", res("4", "8Gi"))
	lost.Status.Conditions = append(lost.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonLeaseExpired})
	returned := host("h-returned", res("4", "8Gi"))
	returned.Status.Conditions = append(returned.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: "Returned"})
	leases := []coordinationv1.Lease{lease("h-lost", now, 40), lease("h-returned", now, 40)}

	live := LiveHosts([]runtimev1alpha1.Host{lost, returned}, leases, nil, func(*coordinationv1.Lease) bool { return true }, now, cfg)
	if len(live) != 1 || live[0].Name != "h-returned" {
		t.Fatalf("live hosts = %+v, want only h-returned: a Lost host is out whatever its Lease says", live)
	}
}

func TestLiveHostsLeavesDrainingHostsOut(t *testing.T) {
	draining := host("h-draining", res("4", "8Gi"))
	draining.Spec.Drain = true
	open := host("h-open", res("4", "8Gi"))
	open.Labels[runtimev1alpha1.LabelMigrationGroup] = "g1"
	leases := []coordinationv1.Lease{lease("h-draining", now, 40), lease("h-open", now, 40)}

	live := LiveHosts([]runtimev1alpha1.Host{draining, open}, leases, nil, func(*coordinationv1.Lease) bool { return true }, now, cfg)
	if len(live) != 1 || live[0].Name != "h-open" {
		t.Fatalf("live hosts = %+v, want only h-open: a draining host binds nothing new", live)
	}
	if live[0].Labels[runtimev1alpha1.LabelMigrationGroup] != "g1" {
		t.Fatalf("labels = %v, want the Host's labels carried", live[0].Labels)
	}
}

func TestBindableTakesMigrationTargets(t *testing.T) {
	target := instance("web.e2", "small", res("1", "1Gi"), "")
	target.Spec.Role = runtimev1alpha1.RoleMigrationTarget
	if !Bindable(&target, nil, nil) {
		t.Fatal("a MigrationTarget instance without grants is bindable")
	}
}

func TestSiblingHosts(t *testing.T) {
	of := func(inst runtimev1alpha1.MachineInstance, machineUID string) runtimev1alpha1.MachineInstance {
		inst.Labels = map[string]string{runtimev1alpha1.LabelMachineUID: machineUID}
		return inst
	}
	target := of(instance("web.e2", "small", res("1", "1Gi"), ""), "m-web")
	instances := []runtimev1alpha1.MachineInstance{
		target,
		of(instance("web.e1", "small", res("1", "1Gi"), "host-1"), "m-web"),
		terminating(of(instance("web.e0", "small", res("1", "1Gi"), "host-3"), "m-web")),
		of(instance("db.e1", "small", res("1", "1Gi"), "host-2"), "m-db"),
		instance("unlabelled", "small", res("1", "1Gi"), "host-4"),
	}
	if got := SiblingHosts(&target, instances); !got.Equal(sets.New("host-1", "host-3")) {
		t.Fatalf("siblings = %v, want the hosts of web's other epochs, terminating ones included", sets.List(got))
	}
	unlabelled := instance("x", "small", res("1", "1Gi"), "")
	if got := SiblingHosts(&unlabelled, instances); got.Len() != 0 {
		t.Fatalf("an instance without a Machine UID label has no siblings: %v", sets.List(got))
	}
}

func TestEligible(t *testing.T) {
	info := func(name, group string, live bool) HostInfo {
		labels := map[string]string{}
		if group != "" {
			labels[runtimev1alpha1.LabelMigrationGroup] = group
		}
		if live {
			labels[runtimev1alpha1.LabelLiveMigration] = "true"
		}
		return HostInfo{Name: name, Labels: labels}
	}
	hosts := []HostInfo{info("h-src", "g1", true), info("h-g1", "g1", true), info("h-g2", "g2", true), info("h-nolive", "g1", false), info("h-nogroup", "", true)}

	active := instance("web.e3", "small", res("1", "1Gi"), "")
	if got := hostNames(Eligible(hosts, &active, sets.New("h-src"))); !reflect.DeepEqual(got, []string{"h-g1", "h-g2", "h-nolive", "h-nogroup"}) {
		t.Errorf("an Active instance avoids only its siblings' hosts: %v", got)
	}
	target := active
	target.Spec.Role, target.Spec.MigrationGroup = runtimev1alpha1.RoleMigrationTarget, "g1"
	if got := hostNames(Eligible(hosts, &target, sets.New("h-src"))); !reflect.DeepEqual(got, []string{"h-g1"}) {
		t.Errorf("a target goes to a live-migration host of its group only: %v", got)
	}
	target.Spec.MigrationGroup = ""
	if got := Eligible(hosts, &target, nil); len(got) != 0 {
		t.Errorf("a target without a group fits nowhere: %v", hostNames(got))
	}
	pinned := target
	pinned.Spec.MigrationGroup = "g1"
	pinned.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "h-src"}
	if got := Eligible(hosts, &pinned, nil); len(got) != 1 || got[0].Name != "h-src" {
		t.Errorf("a live target's host hint is a requirement: %v", hostNames(got))
	}
	pinned.Spec.TargetHostRef.Name = "h-g2"
	if got := Eligible(hosts, &pinned, nil); len(got) != 0 {
		t.Errorf("a live target's host hint is a requirement, its group too: %v", hostNames(got))
	}
	preferring := active
	preferring.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "h-g2"}
	if got := hostNames(Eligible(hosts, &preferring, sets.New("h-src"))); !reflect.DeepEqual(got, []string{"h-g1", "h-g2", "h-nolive", "h-nogroup"}) {
		t.Errorf("an Active instance's host hint is a preference, which leaves every host eligible: %v", got)
	}
}

// TestPlace pins that an offline migration's host hint is a preference: a
// hint naming a full host, or none of the pool's, never strands the new
// epoch, whose source is stopped and fenced.
func TestPlace(t *testing.T) {
	host := func(name, cpu string) HostInfo {
		return HostInfo{Name: name, Capacity: res(cpu, "8Gi"), Used: corev1.ResourceList{}}
	}
	hosts := []HostInfo{host("a", "4"), host("b", "4"), host("full", "0")}
	inst := instance("web.e2", "small", res("1", "1Gi"), "")
	if got, ok := Place(hosts, &inst, nil); !ok || got != "a" {
		t.Errorf("no hint: %q, %v", got, ok)
	}
	inst.Spec.TargetHostRef = &runtimev1alpha1.LocalObjectReference{Name: "b"}
	if got, ok := Place(hosts, &inst, nil); !ok || got != "b" {
		t.Errorf("the hint is preferred: %q, %v", got, ok)
	}
	for _, name := range []string{"full", "nowhere"} {
		inst.Spec.TargetHostRef.Name = name
		if got, ok := Place(hosts, &inst, nil); !ok || got != "a" {
			t.Errorf("a hint to %s: %q, %v; want another host", name, got, ok)
		}
	}
	inst.Spec.Role, inst.Spec.MigrationGroup = runtimev1alpha1.RoleMigrationTarget, "g1"
	if got, ok := Place(hosts, &inst, nil); ok {
		t.Errorf("a live target keeps its hint a requirement: %q", got)
	}
}

// TestLiveHostsQuarantinesReturnedLostHosts: a host declared Lost stays out
// until lostAt plus the quarantine, even once an operator cleared Lost and
// its Lease is live again: a storage backend may still blocklist its
// addresses.
func TestLiveHostsQuarantinesReturnedLostHosts(t *testing.T) {
	returned := func(name string, lostAt time.Time) runtimev1alpha1.Host {
		h := host(name, res("4", "8Gi"))
		h.Status.LostAt = &metav1.Time{Time: lostAt}
		h.Status.Conditions = append(h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionFalse, Reason: "Returned"})
		return h
	}
	hosts := []runtimev1alpha1.Host{
		returned("h-recent", now.Add(-time.Hour)),
		returned("h-served", now.Add(-cfg.LostHostQuarantine.Duration)),
		host("h-never", res("4", "8Gi")),
	}
	leases := []coordinationv1.Lease{lease("h-recent", now, 40), lease("h-served", now, 40), lease("h-never", now, 40)}
	always := func(*coordinationv1.Lease) bool { return true }

	if names := hostNames(LiveHosts(hosts, leases, nil, always, now, cfg)); !reflect.DeepEqual(names, []string{"h-served", "h-never"}) {
		t.Fatalf("live hosts = %v, want h-recent left out until its quarantine ends", names)
	}
	later := now.Add(2 * time.Hour)
	if names := hostNames(LiveHosts(hosts, leases, nil, always, later, cfg)); !reflect.DeepEqual(names, []string{"h-recent", "h-served", "h-never"}) {
		t.Fatalf("live hosts two hours later = %v, want h-recent back once lostAt plus the quarantine passed", names)
	}
}

// TestLiveHostsLeavesHostsThatAreNotReadyOut: a live Lease does not make a
// host eligible while its computelet reports it not Ready (cell-controllers
// spec §4, the shared predicate).
func TestLiveHostsLeavesHostsThatAreNotReadyOut(t *testing.T) {
	notReady := host("h-not-ready", res("4", "8Gi"))
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	unreported := host("h-unreported", res("4", "8Gi"))
	unreported.Status.Conditions = nil
	ready := host("h-ready", res("4", "8Gi"))
	leases := []coordinationv1.Lease{lease("h-not-ready", now, 40), lease("h-unreported", now, 40), lease("h-ready", now, 40)}
	always := func(*coordinationv1.Lease) bool { return true }
	if names := hostNames(LiveHosts([]runtimev1alpha1.Host{notReady, unreported, ready}, leases, nil, always, now, cfg)); !reflect.DeepEqual(names, []string{"h-ready"}) {
		t.Fatalf("live hosts = %v, want only h-ready", names)
	}
}

// delegatedMachine is the assignment's copy of Machine name, of class small,
// with its current execution at epoch (0: none yet), frozen for reason.
func delegatedMachine(name string, epoch int64, reason runtimev1alpha1.FenceReason) runtimev1alpha1.MachineInstance {
	asg := instance(name+".e5", "small", res("1", "1Gi"), "")
	asg.Spec.Role, asg.Spec.Epoch = runtimev1alpha1.RoleAssignment, 5
	asg.Labels = map[string]string{runtimev1alpha1.LabelCentralUID: "central-" + name}
	if epoch > 0 {
		asg.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: epoch, FenceReason: reason}
	}
	return asg
}

// executionOf is Machine name's execution at epoch, on hostName unless empty.
func executionOf(name string, epoch int64, hostName string) runtimev1alpha1.MachineInstance {
	x := instance(fmt.Sprintf("%s.e%d", name, epoch), "small", res("1", "1Gi"), hostName)
	x.Spec.Role, x.Spec.Epoch = runtimev1alpha1.RoleExecution, epoch
	x.Spec.AssignmentRef = &runtimev1alpha1.AssignmentReference{Name: name + ".e5", UID: apitypes.UID("central-" + name)}
	return x
}

// TestCapacityOfADelegatedMachine: a delegated Machine is counted as an
// undelegated one in the same situation is, whatever executions it has.
func TestCapacityOfADelegatedMachine(t *testing.T) {
	classes := map[string]corev1.ResourceList{"small": res("1", "1Gi")}
	lost := runtimev1alpha1.FenceReasonHostLost
	draining := delegatedMachine("a", 6, "")
	draining.Status.Execution.Release = &runtimev1alpha1.ExecutionRelease{Reason: runtimev1alpha1.ExecutionMigration, Since: metav1.NewTime(now)}
	undelegated := func(hosts ...string) []runtimev1alpha1.MachineInstance {
		var out []runtimev1alpha1.MachineInstance
		for i, h := range hosts {
			out = append(out, instance(fmt.Sprintf("plain-%d", i), "small", res("1", "1Gi"), h))
		}
		return out
	}
	for _, tc := range []struct {
		name            string
		delegated, like []runtimev1alpha1.MachineInstance
	}{
		{"no execution yet", []runtimev1alpha1.MachineInstance{delegatedMachine("a", 0, "")}, undelegated("")},
		{"its execution unbound", []runtimev1alpha1.MachineInstance{delegatedMachine("a", 6, ""), executionOf("a", 6, "")}, undelegated("")},
		{"its execution bound", []runtimev1alpha1.MachineInstance{delegatedMachine("a", 6, ""), executionOf("a", 6, "h1")}, undelegated("h1")},
		{"frozen after its host was lost", []runtimev1alpha1.MachineInstance{delegatedMachine("a", 6, lost), executionOf("a", 6, "h1")}, undelegated("")},
		{"released for a drain", []runtimev1alpha1.MachineInstance{draining, executionOf("a", 6, "h1")}, undelegated("")},
		{"the next execution unbound beside the old one",
			[]runtimev1alpha1.MachineInstance{delegatedMachine("a", 7, ""), executionOf("a", 6, "h1"), executionOf("a", 7, "")}, undelegated("")},
		{"the next one bound, the old one terminating",
			[]runtimev1alpha1.MachineInstance{delegatedMachine("a", 7, ""), terminating(executionOf("a", 6, "h1")), executionOf("a", 7, "h2")}, undelegated("h2")},
		{"the assignment being deleted, its execution still bound",
			[]runtimev1alpha1.MachineInstance{terminating(delegatedMachine("a", 6, "")), executionOf("a", 6, "h1")},
			[]runtimev1alpha1.MachineInstance{terminating(undelegated("h1")[0])}},
		{"two Machines, one running at an epoch the other waits at",
			[]runtimev1alpha1.MachineInstance{delegatedMachine("a", 6, ""), executionOf("a", 6, "h1"), delegatedMachine("b", 6, ""), executionOf("b", 6, "")},
			undelegated("h1", "")},
		{"two Machines, both running",
			[]runtimev1alpha1.MachineInstance{delegatedMachine("a", 6, ""), executionOf("a", 6, "h1"), delegatedMachine("b", 6, ""), executionOf("b", 6, "h2")},
			undelegated("h1", "h2")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The hosts' free room is the records', the same for both.
			hosts := []HostInfo{{Name: "h1", Capacity: res("4", "4Gi")}, {Name: "h2", Capacity: res("4", "4Gi")}}
			got, want := Capacity(hosts, tc.delegated, classes), Capacity(hosts, tc.like, classes)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Capacity = %+v, want %+v as without a delegation", got, want)
			}
		})
	}
}
