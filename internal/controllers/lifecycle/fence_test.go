// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
	got := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, []string{"10.0.0.1", "fd00::1"}, nets, vols)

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
	}
	if !reflect.DeepEqual(got.Spec, want) {
		t.Fatalf("spec =\n%+v\nwant\n%+v", got.Spec, want)
	}
}

func TestFenceForAnEpochWithoutGrants(t *testing.T) {
	got := FenceFor(testMachine(), 1, runtimev1alpha1.FenceReasonManual, nil, nil, nil)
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

func TestFenceForKeepsTheHighestEpochOfAVolume(t *testing.T) {
	for _, vols := range [][]runtimev1alpha1.VolumeAttachment{
		{volume("data", "v-data", "vpool-a", 3), volume("again", "v-data", "vpool-a", 5)},
		{volume("again", "v-data", "vpool-a", 5), volume("data", "v-data", "vpool-a", 3)},
	} {
		got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, nil, nil, vols)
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
	f := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, nil,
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

	noNetwork := FenceFor(m, 2, runtimev1alpha1.FenceReasonHostLost, nil, nil, nil)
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
	got := FenceFor(m, 2, runtimev1alpha1.FenceReasonCellLost, nil, nil, vols)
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
		{runtimev1alpha1.FenceReasonMigration, nil},
		{runtimev1alpha1.FenceReasonTerminated, nil},
		{runtimev1alpha1.FenceReasonBindingChanged, nil},
	} {
		t.Run(string(tt.reason), func(t *testing.T) {
			got := FenceFor(testMachine(), 2, tt.reason, addrs, []runtimev1alpha1.NetworkAttachment{network("eth0", "evpn", "evpn")}, nil)
			if !reflect.DeepEqual(got.Spec.HostAddresses, tt.want) {
				t.Fatalf("hostAddresses = %v, want %v", got.Spec.HostAddresses, tt.want)
			}
		})
	}
	t.Run("a copy", func(t *testing.T) {
		in := []string{"10.0.0.1"}
		got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, in, nil, nil)
		in[0] = "10.0.0.9"
		if got.Spec.HostAddresses[0] != "10.0.0.1" {
			t.Fatal("the Fence shares the instance's slice")
		}
	})
	t.Run("none known", func(t *testing.T) {
		if got := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonHostLost, nil, nil, nil); got.Spec.HostAddresses != nil {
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
			inst.Status.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host)}
		}
		if lost {
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionRecoveryRequested, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonHostLost}}
		}
		return inst
	}
	const docker0, unique, sharedWithLost = "172.17.0.1", "10.0.0.1", "10.0.9.9"
	self := on("web.e1", "cell-a", "host-1", true, unique, docker0, sharedWithLost)
	for _, tt := range []struct {
		name      string
		others    []runtimev1alpha1.MachineInstance
		lostCells []string
		want      []string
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
			name:      "addresses shared only with hosts of a lost cell",
			others:    []runtimev1alpha1.MachineInstance{on("db.e1", "cell-b", "host-1", false, docker0)},
			lostCells: []string{"uid-cell-b"},
			want:      nil,
		},
		{
			name:   "a host of the same name in another cell is another host",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-b", "host-1", false, docker0)},
			want:   []string{docker0},
		},
		{
			// A cell recreated under the name is another cell: its host-1 is
			// another host, which is not lost.
			name: "a host of the same name in a recreated cell of the name is another host",
			others: func() []runtimev1alpha1.MachineInstance {
				other := on("db.e1", "cell-a", "host-1", false, docker0)
				other.Spec.CellRef.UID = "uid-of-a-recreated-cell-a"
				return []runtimev1alpha1.MachineInstance{other}
			}(),
			want: []string{docker0},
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
			got := SharedHostAddresses(self.Status.HostAddresses, &self, all, sets.New(tt.lostCells...))
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("SharedHostAddresses = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestHostIsLost: only HostLost and CellLost say by themselves that the host
// is lost as a whole; a Manual Fence's host may be either.
func TestHostIsLost(t *testing.T) {
	for reason, want := range map[runtimev1alpha1.FenceReason]bool{
		runtimev1alpha1.FenceReasonHostLost:   true,
		runtimev1alpha1.FenceReasonCellLost:   true,
		runtimev1alpha1.FenceReasonManual:     false,
		runtimev1alpha1.FenceReasonMigration:  false,
		runtimev1alpha1.FenceReasonTerminated: false,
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
	got := FenceFor(m, 1, runtimev1alpha1.FenceReasonManual, nil,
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
	if got := FenceFor(m, 2, runtimev1alpha1.FenceReasonManual, nil, nil, nil); got.Spec.BurnedUpToEpoch != 0 {
		t.Fatalf("burnedUpToEpoch = %d for an epoch at the last attempt's, want none", got.Spec.BurnedUpToEpoch)
	}
	if got.Spec.Epoch != 1 || got.Name != "web.e1" {
		t.Fatalf("the Fence is of epoch %d (%s), want the source's, 1", got.Spec.Epoch, got.Name)
	}
}

// TestCoversEpoch: the Fence of a Machine's epoch covers the grants of that
// epoch and of the burned epochs above it, up to lastAttemptEpoch, but never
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
		{"an epoch below", at(nil), 2, false},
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
	f := FenceFor(testMachine(), 2, runtimev1alpha1.FenceReasonManual, nil,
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
