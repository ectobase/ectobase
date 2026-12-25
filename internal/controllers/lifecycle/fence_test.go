// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

func testMachine() *computev1alpha1.Machine {
	return &computev1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web", UID: "m-uid"}}
}

// network is a grant of iface pinning plugin, of class "class-<plugin>",
// labelled with provider unless it is empty.
func network(iface, provider, plugin string) runtimev1alpha1.NetworkAttachment {
	na := runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e2." + iface, Labels: map[string]string{}},
		Spec:       runtimev1alpha1.NetworkAttachmentSpec{ClassName: "class-" + plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, Interface: iface, Epoch: 2},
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
		network("eth0", "sriov", "sriov"),
	}
	vols := []runtimev1alpha1.VolumeAttachment{
		volume("root", "v-root", "vpool-b", 7),
		volume("data", "v-data", "vpool-a", 3),
		volume("unplaced", "v-new", "", 1),
		volume("unlabelled", "", "vpool-a", 4),
	}
	got := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, HostCut{Addresses: []string{"10.0.0.1", "fd00::1"}, Required: true}, nets, vols)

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
		Network: &runtimev1alpha1.FenceNetwork{MachineUID: "m-uid", UpToEpoch: 2, Interfaces: []string{"eth0", "eth1", "eth2"},
			Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0", "eth1"}}, {Plugin: "sriov", Interfaces: []string{"eth0", "eth2"}}}},
		Volumes: []runtimev1alpha1.FenceVolume{
			{VolumeUID: "v-data", UpToEpoch: 3, Pool: "vpool-a"},
			{VolumeUID: "v-root", UpToEpoch: 7, Pool: "vpool-b"},
		},
		Enforcers:     []string{"evpn", "sriov", "volumepool/vpool-a", "volumepool/vpool-b"},
		HostAddresses: []string{"10.0.0.1", "fd00::1"},

		HostExclusionRequired: true,
	}
	if !reflect.DeepEqual(got.Spec, want) {
		t.Fatalf("spec =\n%+v\nwant\n%+v", got.Spec, want)
	}
}

func TestFenceForAnEpochWithoutGrants(t *testing.T) {
	got := FenceFor(testMachine(), 1, runtimev1alpha1.FenceReasonManual, HostCut{}, nil, nil)
	if got.Spec.Network != nil || got.Spec.Volumes != nil || got.Spec.Enforcers != nil {
		t.Fatalf("spec = %+v, want nothing to fence and no enforcer", got.Spec)
	}
}

func TestUnenforcedAndComplete(t *testing.T) {
	f := &runtimev1alpha1.Fence{
		ObjectMeta: metav1.ObjectMeta{Generation: 2},
		Spec:       runtimev1alpha1.FenceSpec{Enforcers: []string{"evpn", "volumepool/a", "volumepool/b", "volumepool/c", "volumepool/d"}},
		Status: runtimev1alpha1.FenceStatus{Enforcers: []runtimev1alpha1.FenceEnforcerStatus{
			{Name: "evpn", Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 2},
			{Name: "volumepool/a", Phase: runtimev1alpha1.FenceEnforcerFailed, Message: "backend down", ObservedGeneration: 2},
			{Name: "volumepool/c", Phase: runtimev1alpha1.FenceEnforcerEnforced, ObservedGeneration: 1},
			{Name: "volumepool/d", Phase: runtimev1alpha1.FenceEnforcerEnforced},
			{Name: "stranger", Phase: runtimev1alpha1.FenceEnforcerFailed, ObservedGeneration: 2},
		}},
	}
	missing, failed := Unenforced(f)
	if !reflect.DeepEqual(missing, []string{"volumepool/b", "volumepool/c", "volumepool/d"}) {
		t.Errorf("missing = %v, want volumepool/b, the one that enforced an older spec, and the one that does not say which", missing)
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
	if missing, failed := Unenforced(f); missing != nil || failed != nil {
		t.Fatalf("a Complete Fence waits for %v, %v", missing, failed)
	}
}

func TestFenceForKeepsTheHighestEpochOfAVolume(t *testing.T) {
	for _, vols := range [][]runtimev1alpha1.VolumeAttachment{
		{volume("data", "v-data", "vpool-a", 3), volume("again", "v-data", "vpool-a", 5)},
		{volume("again", "v-data", "vpool-a", 5), volume("data", "v-data", "vpool-a", 3)},
	} {
		got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, HostCut{}, nil, vols)
		want := []runtimev1alpha1.FenceVolume{{VolumeUID: "v-data", UpToEpoch: 5, Pool: "vpool-a"}}
		if !reflect.DeepEqual(got.Spec.Volumes, want) {
			t.Errorf("volumes = %+v, want one entry up to the highest volume epoch the epoch held", got.Spec.Volumes)
		}
	}
}

func TestCovers(t *testing.T) {
	m := testMachine()
	ofMachine := func(labels map[string]string, uid string) map[string]string {
		labels[runtimev1alpha1.LabelMachineUID] = uid
		return labels
	}
	na := func(iface string, epoch int64, uid string) *runtimev1alpha1.NetworkAttachment {
		g := network(iface, "evpn", "evpn")
		g.Spec.Epoch = epoch
		g.Labels = ofMachine(g.Labels, uid)
		return &g
	}
	va := func(volumeUID, pool string, epoch int64, uid string) *runtimev1alpha1.VolumeAttachment {
		g := volume("data", volumeUID, pool, epoch)
		g.Labels = ofMachine(g.Labels, uid)
		return &g
	}
	f := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, HostCut{},
		[]runtimev1alpha1.NetworkAttachment{*na("eth0", 2, "m-uid")},
		[]runtimev1alpha1.VolumeAttachment{*va("v-data", "vpool-a", 4, "m-uid")})

	for _, tt := range []struct {
		name  string
		grant client.Object
		want  bool
	}{
		{"a listed interface at the fenced epoch", na("eth0", 2, "m-uid"), true},
		{"a listed interface at an earlier epoch", na("eth0", 1, "m-uid"), true},
		{"an interface the Fence does not list", na("eth1", 2, "m-uid"), false},
		{"a listed interface above the fenced epoch", na("eth0", 3, "m-uid"), false},
		{"another Machine's interface", na("eth0", 2, "other-uid"), false},
		{"a listed volume at its fenced volume epoch", va("v-data", "vpool-a", 4, "m-uid"), true},
		{"a listed volume below it", va("v-data", "vpool-a", 3, "m-uid"), true},
		{"a listed volume above it", va("v-data", "vpool-a", 5, "m-uid"), false},
		{"a volume the Fence does not list", va("v-other", "vpool-a", 1, "m-uid"), false},
		{"a listed volume in another pool", va("v-data", "vpool-b", 4, "m-uid"), false},
		{"a listed volume of another Machine", va("v-data", "vpool-a", 4, "other-uid"), false},
		{"an attachment without a volume", va("", "vpool-a", 1, "m-uid"), false},
	} {
		if got := Covers(f, tt.grant); got != tt.want {
			t.Errorf("%s: Covers = %v, want %v", tt.name, got, tt.want)
		}
	}

	noNetwork := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, HostCut{}, nil, nil)
	if Covers(noNetwork, na("eth0", 2, "m-uid")) {
		t.Error("a Fence without a network part covers a network grant")
	}
}

func TestFenceForFencesAVolumeInEveryPoolThatHoldsAPublication(t *testing.T) {
	m := testMachine()
	vols := []runtimev1alpha1.VolumeAttachment{
		volume("data", "v-data", "vpool-a", 3),
		volume("moved", "v-data", "vpool-b", 4),
		volume("again", "v-data", "vpool-a", 2),
	}
	got := FenceFor(m, 2, runtimev1alpha1.FenceReasonCellLost, HostCut{}, nil, vols)
	want := []runtimev1alpha1.FenceVolume{
		{VolumeUID: "v-data", UpToEpoch: 3, Pool: "vpool-a"},
		{VolumeUID: "v-data", UpToEpoch: 4, Pool: "vpool-b"},
	}
	if !reflect.DeepEqual(got.Spec.Volumes, want) {
		t.Fatalf("volumes = %+v, want one entry per pool that holds a publication of the volume", got.Spec.Volumes)
	}
	if wantEnforcers := []string{"volumepool/vpool-a", "volumepool/vpool-b"}; !reflect.DeepEqual(got.Spec.Enforcers, wantEnforcers) {
		t.Errorf("enforcers = %v, want %v", got.Spec.Enforcers, wantEnforcers)
	}

	of := func(pool string, epoch int64) *runtimev1alpha1.VolumeAttachment {
		g := volume("data", "v-data", pool, epoch)
		g.Labels[runtimev1alpha1.LabelMachineUID] = "m-uid"
		return &g
	}
	for _, tt := range []struct {
		name  string
		grant *runtimev1alpha1.VolumeAttachment
		want  bool
	}{
		{"the publication in vpool-a", of("vpool-a", 3), true},
		{"the publication in vpool-b", of("vpool-b", 4), true},
		{"one in vpool-b above its fenced epoch", of("vpool-b", 5), false},
		{"one in a pool the Fence does not list", of("vpool-c", 1), false},
	} {
		if got := Covers(got, tt.grant); got != tt.want {
			t.Errorf("%s: Covers = %v, want %v", tt.name, got, tt.want)
		}
	}
}

// TestFenceForFencesHostAddressesOnlyForALostHost: a Fence carries the
// host's addresses only when the host may be lost (HostLost, CellLost, and
// Manual, for which createFence decides). The Fence of a host that is alive
// by its reason never does, whatever it is given: fencing the host's
// addresses would cut off healthy workloads on it.
func TestFenceForFencesHostAddressesOnlyForALostHost(t *testing.T) {
	addrs := []string{"10.0.0.1", "fd00:10::1"}
	for _, tt := range []struct {
		reason runtimev1alpha1.FenceReason
		want   []string
	}{
		{runtimev1alpha1.FenceReasonHostLost, addrs},
		{runtimev1alpha1.FenceReasonCellLost, addrs},
		{runtimev1alpha1.FenceReasonManual, addrs},
	} {
		t.Run(string(tt.reason), func(t *testing.T) {
			got := FenceFor(testMachine(), 2, tt.reason, HostCut{Addresses: addrs, Required: true}, []runtimev1alpha1.NetworkAttachment{network("eth0", "evpn", "evpn")}, nil)
			if !reflect.DeepEqual(got.Spec.HostAddresses, tt.want) {
				t.Fatalf("hostAddresses = %v, want %v", got.Spec.HostAddresses, tt.want)
			}
			if got.Spec.HostExclusionRequired != (tt.want != nil) {
				t.Fatalf("hostExclusionRequired = %v", got.Spec.HostExclusionRequired)
			}
		})
	}
	t.Run("a copy", func(t *testing.T) {
		in := []string{"10.0.0.1"}
		got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, HostCut{Addresses: in}, nil, nil)
		in[0] = "10.0.0.9"
		if got.Spec.HostAddresses[0] != "10.0.0.1" {
			t.Fatal("the Fence shares the instance's slice")
		}
	})
	t.Run("none known", func(t *testing.T) {
		if got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, HostCut{}, nil, nil); got.Spec.HostAddresses != nil {
			t.Fatalf("hostAddresses = %v, want none", got.Spec.HostAddresses)
		}
	})
}

// TestSharedHostAddresses: a lost host's address that a different host, not
// lost, also reports is never fenced (a docker0 bridge, a shared VIP); one
// unique to the lost host, or shared only with hosts that are lost too, is.
func TestSharedHostAddresses(t *testing.T) {
	on := func(name, cell, host string, lost bool, addrs ...string) runtimev1alpha1.MachineInstance {
		inst := runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: name, UID: types.UID(name)},
			Spec:       runtimev1alpha1.MachineInstanceSpec{CellRef: &runtimev1alpha1.CellObjectReference{Name: cell, UID: types.UID("uid-" + cell)}},
			Status:     runtimev1alpha1.MachineInstanceStatus{HostAddresses: addrs},
		}
		if host != "" {
			inst.Status.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host), Generation: "x"}
		}
		if lost {
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost}}
		}
		return inst
	}
	const docker0, unique, sharedWithLost = "172.17.0.1", "10.0.0.1", "10.0.9.9"
	self := on("web.e1", "cell-a", "host-1", true, unique, docker0, sharedWithLost)
	for _, tt := range []struct {
		name     string
		others   []runtimev1alpha1.MachineInstance
		cellLost bool
		want     []string
	}{
		{name: "none else", want: nil},
		{
			name:   "a docker0 address another live host reports",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-a", "host-2", false, "10.0.0.2", docker0)},
			want:   []string{docker0},
		},
		{
			name: "addresses shared only with a lost host",
			others: []runtimev1alpha1.MachineInstance{
				on("db.e1", "cell-a", "host-3", true, sharedWithLost),
				on("db.e2", "cell-a", "host-3", false, docker0), // host-3 is lost: another of its instances says so
			},
			want: nil,
		},
		{
			name:     "every host of a lost cell is lost",
			others:   []runtimev1alpha1.MachineInstance{on("db.e1", "cell-a", "host-2", false, docker0)},
			cellLost: true,
			want:     nil,
		},
		{
			// It could keep the lost host's address from being fenced.
			name:   "what another cell states plays no part",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-b", "host-2", false, unique, docker0)},
			want:   nil,
		},
		{
			// A cell recreated under the name is another cell.
			name: "nor does what a recreated cell of the name states",
			others: func() []runtimev1alpha1.MachineInstance {
				other := on("db.e1", "cell-a", "host-1", false, docker0)
				other.Spec.CellRef.UID = "uid-of-a-recreated-cell-a"
				return []runtimev1alpha1.MachineInstance{other}
			}(),
			want: nil,
		},
		{
			// Neither shows status.host: their computelet never reported them.
			name:   "another instance on the lost host, not asked to recover yet",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-a", "host-1", false, unique, docker0)},
			want:   nil,
		},
		{
			name: "a docker0 address of a live host whose machine terminated",
			others: []runtimev1alpha1.MachineInstance{func() runtimev1alpha1.MachineInstance {
				dead := on("db.e1", "cell-a", "host-2", false, docker0)
				dead.Status.Conditions = []metav1.Condition{{
					Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonTerminated,
				}}
				return dead
			}()},
			want: []string{docker0},
		},
		{
			name:   "an instance bound to no host",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-a", "", false, docker0)},
			want:   nil,
		},
		{
			name: "every address shared",
			others: []runtimev1alpha1.MachineInstance{
				on("db.e1", "cell-a", "host-2", false, docker0),
				on("db.e2", "cell-a", "host-4", false, unique, sharedWithLost),
			},
			want: []string{unique, docker0, sharedWithLost},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			all := append([]runtimev1alpha1.MachineInstance{self}, tt.others...)
			got := SharedHostAddresses(self.Status.HostAddresses, &self, all, tt.cellLost)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("SharedHostAddresses = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestOwnAddresses: an address is its cell's own only if it is in its ranges and
// in no other cell's.
func TestOwnAddresses(t *testing.T) {
	cell := func(name string, ranges ...string) computev1alpha1.ComputeCell {
		return computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}, Spec: computev1alpha1.ComputeCellSpec{HostRanges: ranges}}
	}
	cells := []computev1alpha1.ComputeCell{
		cell("a", "10.1.0.0/16", "fd00:1::/64", "10.9.0.0/24"),
		cell("b", "10.2.0.0/16", "10.9.0.0/16"), // overlaps a: neither has 10.9.0.0/24
		cell("bare"),
	}
	for _, tt := range []struct {
		name, cell           string
		stated, own, foreign []string
	}{
		{name: "in its ranges", cell: "a", stated: []string{"10.1.0.5", "fd00:1::5"}, own: []string{"10.1.0.5", "fd00:1::5"}},
		{name: "another cell's", cell: "a", stated: []string{"10.2.0.5"}, foreign: []string{"10.2.0.5"}},
		{name: "nobody's", cell: "a", stated: []string{"172.17.0.1", "10.1.0.5"}, own: []string{"10.1.0.5"}, foreign: []string{"172.17.0.1"}},
		{name: "in two cells' ranges, for the one", cell: "a", stated: []string{"10.9.0.5"}, foreign: []string{"10.9.0.5"}},
		{name: "and for the other", cell: "b", stated: []string{"10.9.0.5", "10.9.1.5"}, own: []string{"10.9.1.5"}, foreign: []string{"10.9.0.5"}},
		{name: "a cell without ranges", cell: "bare", stated: []string{"10.1.0.5"}, foreign: []string{"10.1.0.5"}},
		{name: "a cell that is gone", cell: "gone", stated: []string{"10.1.0.5"}, foreign: []string{"10.1.0.5"}},
		{name: "one address in two forms", cell: "a", stated: []string{"::ffff:10.1.0.5", "10.1.0.5"}, own: []string{"10.1.0.5"}},
		{name: "no address", cell: "a", stated: []string{"host-1"}, foreign: []string{"host-1"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			own, foreign := OwnAddresses(tt.stated, types.UID("uid-"+tt.cell), cells)
			if !slices.Equal(own, tt.own) || !slices.Equal(foreign, tt.foreign) {
				t.Fatalf("OwnAddresses = %v, %v, want %v, %v", own, foreign, tt.own, tt.foreign)
			}
		})
	}
}

// lostCell is a Lost cell whose exclusion is confirmed, and an assignment there whose
// delegation is ended for that. The cell states n addresses of its hosts, 16 a host, the
// last of them only in the assignment.
func lostCell(n int) (*computev1alpha1.ComputeCell, *runtimev1alpha1.MachineInstance) {
	cc := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-a", UID: "c1", Annotations: map[string]string{computev1alpha1.AnnotationExclusionConfirmed: "loss-1"}},
		Spec: computev1alpha1.ComputeCellSpec{HostRanges: []string{"2001:db8:1111:2222::/64"}},
		Status: computev1alpha1.ComputeCellStatus{Conditions: []metav1.Condition{
			{Type: computev1alpha1.ConditionLost, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonHeartbeatLost, Message: computev1alpha1.LostMessage("loss-1", "expired")}}}}
	all := make([]string, n)
	for i := range all {
		all[i] = fmt.Sprintf("2001:db8:1111:2222:3333:4444:5555:%x", 0x1000+i)
	}
	for i, addresses := range slices.Collect(slices.Chunk(all[:n-1], runtimev1alpha1.MaxHostAddresses)) {
		cc.Status.Hosts = append(cc.Status.Hosts, computev1alpha1.CellHost{Name: fmt.Sprintf("h%d", i), UID: types.UID(fmt.Sprint(i)), Addresses: addresses})
	}
	a := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1", UID: "a1", Labels: map[string]string{runtimev1alpha1.LabelMachineUID: "m-uid", runtimev1alpha1.LabelMachine: "web", runtimev1alpha1.LabelEpoch: "1"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"}, Epoch: 1, Role: runtimev1alpha1.RoleAssignment,
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 1000}},
		Status: runtimev1alpha1.MachineInstanceStatus{HostAddresses: append(all[n-1:], "10.0.0.1"),
			Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhaseRevoking, RevokeReason: runtimev1alpha1.FenceReasonCellLost}}}
	return cc, a
}

// lostCellReconciler reads and writes objs.
func lostCellReconciler(objs ...client.Object) *Reconciler {
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(objs...).WithStatusSubresource(&computev1alpha1.Machine{}).Build()
	return &Reconciler{Client: c, APIReader: c}
}

// TestCellFenceNamesEveryAddress: the Fence of a Lost cell names all the addresses that the
// cell states of its hosts, or there is none: at one that is left out, a host could write.
func TestCellFenceNamesEveryAddress(t *testing.T) {
	cc, a := lostCell(MaxFenceAddresses)
	r := lostCellReconciler(cc, a)
	cut, err := r.cellCut(t.Context(), a.Spec.CellRef)
	if err != nil || len(cut.Addresses) != MaxFenceAddresses || !slices.Equal(cut.Foreign, []string{"10.0.0.1"}) {
		t.Fatalf("with as many as a Fence can name: %d addresses, foreign %v, %v", len(cut.Addresses), cut.Foreign, err)
	}
	f, err := r.createDelegationFence(t.Context(), testMachine(), a)
	if err != nil || len(f.Spec.HostAddresses) != MaxFenceAddresses {
		t.Fatalf("no Fence with them: %v", err)
	}
	raw, err := json.Marshal(f)
	if err != nil || len(raw) > 3<<18 {
		t.Errorf("that Fence has %d bytes (%v), more than half of what etcd takes", len(raw), err)
	}

	cc, a = lostCell(MaxFenceAddresses + 1)
	r = lostCellReconciler(cc, a)
	end, err := r.endByFence(t.Context(), testMachine(), a)
	if err != nil || end.many == nil {
		t.Fatalf("with one more: %+v, %v; want the Fence held back", end, err)
	}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(a), &runtimev1alpha1.Fence{}); !apierrors.IsNotFound(err) {
		t.Errorf("a Fence that leaves an address out: %v", err)
	}
	c := TooManyAddresses(end.many)
	if c.Reason != computev1alpha1.ReasonAwaitingOperator || !strings.Contains(c.Message, "epoch 1 is not fenced: cell cell-a states 16385 addresses") || !strings.Contains(c.Message, "status.hosts of the ComputeCell") {
		t.Errorf("an operator sees %s: %s", c.Reason, c.Message)
	}
}

// TestOpenFenceIsToldOfTheLostCell: a Fence that is made takes no further address, so the
// number of those that the cell states does not keep it from saying that the cell is lost.
func TestOpenFenceIsToldOfTheLostCell(t *testing.T) {
	cc, a := lostCell(MaxFenceAddresses + 1)
	open := DelegationFenceFor(testMachine(), a, HostCut{Addresses: []string{"2001:db8:1111:2222::1"}})
	open.Spec.Reason, open.Spec.Enforcers = runtimev1alpha1.FenceReasonManual, []string{"evpn"}
	r := lostCellReconciler(cc, a, open)
	end, err := r.endByFence(t.Context(), testMachine(), a)
	if err != nil || end.fence == nil || end.many != nil {
		t.Fatalf("%+v, %v; want the open Fence", end, err)
	}
	f := &runtimev1alpha1.Fence{}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(open), f); err != nil || !f.Spec.CellLost || len(f.Spec.HostAddresses) != 1 {
		t.Errorf("the Fence says cellLost %t with %d addresses (%v), want it told of the loss, and nothing else", f.Spec.CellLost, len(f.Spec.HostAddresses), err)
	}
}

// TestAnEarlierEpochWaitsForTheOperator: the Machine is at its new epoch, as after a live
// move, and that of the cell it left has too many addresses. Its Recovery is of the new
// one, so an event says it, and central looks again although nothing of the Machine changes.
func TestAnEarlierEpochWaitsForTheOperator(t *testing.T) {
	cc, a := lostCell(MaxFenceAddresses + 1)
	a.DeletionTimestamp, a.Finalizers = &metav1.Time{Time: time.Unix(1, 0)}, []string{runtimev1alpha1.FinalizerDelegation}
	m := testMachine()
	m.Status.Epoch = 1001
	r := lostCellReconciler(cc, a, m)
	recorder := events.NewFakeRecorder(5)
	r.Recorder = recorder
	res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)})
	if err != nil || res.RequeueAfter != exclusionRetry {
		t.Errorf("Reconcile = %+v, %v; want another look after %s", res, err, exclusionRetry)
	}
	select {
	case e := <-recorder.Events:
		if !strings.Contains(e, "AwaitingOperator epoch 1 is not fenced: cell cell-a states 16385 addresses") {
			t.Errorf("event %q", e)
		}
	default:
		t.Error("nobody is told")
	}
}

// TestADelegationShowsWhatTheEarlierOneWaitsFor: no backend delegates the Machine's range
// before the one of the cell that it left is over, so that is why it does not run.
func TestADelegationShowsWhatTheEarlierOneWaitsFor(t *testing.T) {
	m := testMachine()
	m.Status.Epoch, m.Status.DelegatedUpToEpoch = 1001, 2000
	_, a := lostCell(1)
	a.Name, a.UID, a.Spec.Epoch, a.Spec.CellRef = "web.e1001", "a2", 1001, &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}
	a.Spec.Delegation.UpToEpoch = 2000
	a.Status = runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing}}
	r := lostCellReconciler(a, m, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: "cell-b", UID: "c2"}})
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(m), m); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileDelegated(t.Context(), m, endState{many: &tooManyAddresses{epoch: 1, cell: "cell-a", n: 16385}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(m), m); err != nil {
		t.Fatal(err)
	}
	if c := meta.FindStatusCondition(m.Status.Conditions, computev1alpha1.ConditionRecovery); c == nil || !strings.HasPrefix(c.Message, "epoch 1 is not fenced") {
		t.Errorf("Recovery %+v, want what the earlier epoch waits for", c)
	}
}

// TestSome: an event's note has at most 1024 bytes.
func TestSome(t *testing.T) {
	all := slices.Repeat([]string{"2001:db8:1111:2222:3333:4444:5555:6666"}, 100)
	if s := some(all); len(s) > 800 || !strings.HasSuffix(s, " and 84 more") {
		t.Errorf("some of 100: %d bytes: %s", len(s), s)
	}
	if s := some(all[:2]); s != strings.Join(all[:2], ", ") {
		t.Errorf("some of 2: %s", s)
	}
}

// TestHostIsLost: only HostLost and CellLost say by themselves that the host
// is lost as a whole; a Manual Fence's host may be either.
func TestHostIsLost(t *testing.T) {
	for reason, want := range map[runtimev1alpha1.FenceReason]bool{
		runtimev1alpha1.FenceReasonHostLost: true,
		runtimev1alpha1.FenceReasonCellLost: true,
		runtimev1alpha1.FenceReasonManual:   false,
	} {
		if got := HostIsLost(reason); got != want {
			t.Errorf("HostIsLost(%s) = %v, want %v", reason, got, want)
		}
	}
}

// TestFenceForABurnedTarget: given the grants of a burned migration target
// above the epoch too (see CoversEpoch), the Fence fences the network up to
// the target's epoch, and each volume up to the target's higher volume
// epoch (terminated-recovery spec §2).
func TestFenceForABurnedTarget(t *testing.T) {
	source, target := network("eth0", "evpn", "evpn"), network("eth0", "evpn", "evpn")
	source.Spec.Epoch, target.Spec.Epoch = 1, 2
	m := testMachine()
	m.Status.Epoch, m.Status.Migration = 1, &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 2, SourceEpoch: 1}
	got := FenceFor(m, 1, runtimev1alpha1.FenceReasonManual, HostCut{},
		[]runtimev1alpha1.NetworkAttachment{target, source},
		[]runtimev1alpha1.VolumeAttachment{volume("data", "v-data", "vpool-a", 3), volume("data", "v-data", "vpool-a", 5)})
	if n := got.Spec.Network; n == nil || n.UpToEpoch != 2 || !reflect.DeepEqual(n.Interfaces, []string{"eth0"}) {
		t.Fatalf("network = %+v, want eth0 up to the target's epoch 2", n)
	}
	if want := []runtimev1alpha1.FenceVolume{{VolumeUID: "v-data", UpToEpoch: 5, Pool: "vpool-a"}}; !reflect.DeepEqual(got.Spec.Volumes, want) {
		t.Fatalf("volumes = %+v, want %+v", got.Spec.Volumes, want)
	}
	if got.Spec.BurnedUpToEpoch != 2 {
		t.Fatalf("burnedUpToEpoch = %d, want the last attempt's epoch, 2", got.Spec.BurnedUpToEpoch)
	}
	m.Status.Epoch = 2
	if got := FenceFor(m, 2, runtimev1alpha1.FenceReasonManual, HostCut{}, nil, nil); got.Spec.BurnedUpToEpoch != 0 {
		t.Fatalf("burnedUpToEpoch = %d for an epoch at the last attempt's, want none", got.Spec.BurnedUpToEpoch)
	}
	if got.Spec.Epoch != 1 || got.Name != "web.e1" {
		t.Fatalf("the Fence is of epoch %d (%s), want the source's, 1", got.Spec.Epoch, got.Name)
	}
}

// TestCoversEpoch: the Fence of a Machine's epoch covers the grants of that
// epoch, of those below it, and of the burned epochs above it, up to lastAttemptEpoch, but never
// those of an attempt in progress that may still become the Machine's.
func TestCoversEpoch(t *testing.T) {
	at := func(st *computev1alpha1.MachineMigrationStatus) *computev1alpha1.Machine {
		m := testMachine()
		m.Status.Epoch, m.Status.Migration = 3, st
		return m
	}
	ended := &computev1alpha1.MachineMigrationStatus{LastAttemptEpoch: 4, SourceEpoch: 3}
	active := func(mode computev1alpha1.MigrationMode, phase computev1alpha1.MigrationPhase, target int64) *computev1alpha1.MachineMigrationStatus {
		return &computev1alpha1.MachineMigrationStatus{TargetEpoch: target, LastAttemptEpoch: target, Phase: phase, Mode: mode, SourceEpoch: 3}
	}
	for _, tt := range []struct {
		name  string
		m     *computev1alpha1.Machine
		epoch int64
		want  bool
	}{
		{"its own epoch", at(nil), 3, true},
		{"an epoch below, still on its way out", at(nil), 2, true},
		{"an epoch above, never taken", at(nil), 4, false},
		{"a burned epoch of an ended attempt", at(ended), 4, true},
		{"above the last attempt", at(ended), 5, false},
		{"the target of a live attempt rolling back", at(active(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseRollingBack, 4)), 4, true},
		{"the target of a live attempt migrating", at(active(computev1alpha1.MigrationModeLive, computev1alpha1.MigrationPhaseMigrating, 4)), 4, false},
		{"the target of an offline attempt", at(active(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 5)), 5, false},
		{"an epoch an earlier attempt burned, below an offline target", at(active(computev1alpha1.MigrationModeOffline, computev1alpha1.MigrationPhaseStopping, 5)), 4, true},
	} {
		if got := CoversEpoch(tt.m, tt.epoch); got != tt.want {
			t.Errorf("%s: CoversEpoch(%d) = %v, want %v", tt.name, tt.epoch, got, tt.want)
		}
	}
}

// TestFenceForLabelsItsCells (design §4.26): a Fence carries a label for
// each ComputeCell its grants were assigned to, so the cells it involves
// keep its enforcers among their providers until it is gone.
func TestFenceForLabelsItsCells(t *testing.T) {
	net := network("eth0", "evpn", "evpn")
	net.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}
	vol := volume("root", "v-root", "vpool-b", 7)
	vol.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: "cell-b", UID: "c2"}
	f := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonManual, HostCut{},
		[]runtimev1alpha1.NetworkAttachment{net}, []runtimev1alpha1.VolumeAttachment{vol, volume("data", "v-data", "vpool-b", 3)})
	for _, cell := range []string{"cell-a", "cell-b"} {
		if _, ok := f.Labels[runtimev1alpha1.FenceCellLabel(cell)]; !ok {
			t.Errorf("no label of %s: %v", cell, f.Labels)
		}
	}
	if len(f.Labels) != 5 {
		t.Errorf("labels %v: want the machine's three and two cells", f.Labels)
	}
}
