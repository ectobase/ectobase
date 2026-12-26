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

// network is a grant of iface pinning plugin.
func network(iface, plugin string) runtimev1alpha1.NetworkAttachment {
	return runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e2." + iface, Labels: map[string]string{runtimev1alpha1.LabelProvider: plugin}},
		Spec:       runtimev1alpha1.NetworkAttachmentSpec{ClassName: "class-" + plugin, PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: plugin, UID: "plugin-uid"}, Interface: iface, Epoch: 2},
	}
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

// TestDelegationFenceFor: the Fence says of m's range what the record of its assignment says,
// and names the cell, which keeps the enforcers among its providers until it is gone.
func TestDelegationFenceFor(t *testing.T) {
	m := testMachine()
	m.ResourceVersion = "7"
	a := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e2", UID: "a-uid"},
		Spec: runtimev1alpha1.MachineInstanceSpec{Epoch: 2, Role: runtimev1alpha1.RoleAssignment, Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 1002},
			CellRef: &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "c1"}},
		Status: runtimev1alpha1.MachineInstanceStatus{Delegation: &runtimev1alpha1.InstanceDelegationStatus{
			Phase: runtimev1alpha1.DelegationPhaseRevoking, RevokeReason: runtimev1alpha1.FenceReasonManual,
			Subjects: &runtimev1alpha1.DelegatedSubjects{
				Plugins: []runtimev1alpha1.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []string{"eth0", "eth1"}}, {Plugin: "sriov", Interfaces: []string{"eth0", "eth2"}}},
				Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v-data", UpToEpoch: 1003, Pool: "vpool-a"}, {VolumeUID: "v-root", UpToEpoch: 1007, Pool: "vpool-b"}},
			}}}}
	got := DelegationFenceFor(m, a, HostCut{Addresses: []string{"10.0.0.1", "fd00::1"}, Required: true})
	if got.Namespace != "tenant-a" || got.Name != "web.e2" || !slices.Equal(got.Finalizers, []string{FinalizerRelease}) {
		t.Fatalf("named %s/%s, held by %v; want tenant-a/web.e2, held from its create", got.Namespace, got.Name, got.Finalizers)
	}
	wantLabels := map[string]string{
		runtimev1alpha1.LabelMachineUID:          "m-uid",
		runtimev1alpha1.LabelMachine:             "web",
		runtimev1alpha1.LabelEpoch:               "2",
		runtimev1alpha1.FenceCellLabel("cell-a"): "",
	}
	if !reflect.DeepEqual(got.Labels, wantLabels) {
		t.Errorf("labels = %v, want %v", got.Labels, wantLabels)
	}
	if len(got.OwnerReferences) != 1 || got.OwnerReferences[0].UID != "m-uid" || got.OwnerReferences[0].Kind != "Machine" ||
		got.OwnerReferences[0].Controller != nil {
		t.Errorf("owner references = %+v, want the Machine, not as controller", got.OwnerReferences)
	}
	want := runtimev1alpha1.FenceSpec{
		MachineRef:         runtimev1alpha1.MachineReference{Name: "web", UID: "m-uid"},
		Epoch:              2,
		DelegatedUpToEpoch: 1002,
		AssignmentRef:      &runtimev1alpha1.AssignmentReference{Name: "web.e2", UID: "a-uid"},
		Reason:             runtimev1alpha1.FenceReasonManual,
		Network: &runtimev1alpha1.FenceNetwork{MachineUID: "m-uid", UpToEpoch: 1002, Interfaces: []string{"eth0", "eth1", "eth2"},
			Plugins: a.Status.Delegation.Subjects.Plugins},
		Volumes:       a.Status.Delegation.Subjects.Volumes,
		Enforcers:     []string{"evpn", "sriov", "volumepool/vpool-a", "volumepool/vpool-b"},
		HostAddresses: []string{"10.0.0.1", "fd00::1"},

		HostExclusionRequired: true,
	}
	if !reflect.DeepEqual(got.Spec, want) {
		t.Fatalf("spec =\n%+v\nwant\n%+v", got.Spec, want)
	}

	a.Status.Delegation.Subjects = nil
	if got := DelegationFenceFor(m, a, HostCut{}); got.Spec.Network != nil || got.Spec.Volumes != nil || got.Spec.Enforcers != nil {
		t.Errorf("spec = %+v, want nothing to fence and no enforcer without a record", got.Spec)
	}
	if got := DelegationFenceFor(testMachine(), a, HostCut{}); got.OwnerReferences[0].UID != "a-uid" {
		t.Errorf("owner references = %+v of a Machine that is gone, want the assignment", got.OwnerReferences)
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

func TestCovers(t *testing.T) {
	m := testMachine()
	ofMachine := func(labels map[string]string, uid string) map[string]string {
		labels[runtimev1alpha1.LabelMachineUID] = uid
		return labels
	}
	na := func(iface string, epoch int64, uid string) *runtimev1alpha1.NetworkAttachment {
		g := network(iface, "evpn")
		g.Spec.Epoch = epoch
		g.Labels = ofMachine(g.Labels, uid)
		return &g
	}
	va := func(volumeUID, pool string, epoch int64, uid string) *runtimev1alpha1.VolumeAttachment {
		g := volume("data", volumeUID, pool, epoch)
		g.Labels = ofMachine(g.Labels, uid)
		return &g
	}
	f := &runtimev1alpha1.Fence{Spec: runtimev1alpha1.FenceSpec{
		MachineRef: runtimev1alpha1.MachineReference{Name: m.Name, UID: m.UID}, Epoch: 2,
		Network: &runtimev1alpha1.FenceNetwork{MachineUID: m.UID, UpToEpoch: 2, Interfaces: []string{"eth0"}},
		Volumes: []runtimev1alpha1.FenceVolume{{VolumeUID: "v-data", UpToEpoch: 4, Pool: "vpool-a"}, {VolumeUID: "v-data", UpToEpoch: 6, Pool: "vpool-c"}},
	}}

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
		{"a volume in the second pool that has it", va("v-data", "vpool-c", 6, "m-uid"), true},
		{"a volume above its epoch in that pool", va("v-data", "vpool-c", 7, "m-uid"), false},
		{"a listed volume of another Machine", va("v-data", "vpool-a", 4, "other-uid"), false},
		{"an attachment without a volume", va("", "vpool-a", 1, "m-uid"), false},
	} {
		if got := Covers(f, tt.grant); got != tt.want {
			t.Errorf("%s: Covers = %v, want %v", tt.name, got, tt.want)
		}
	}

	noNetwork := f.DeepCopy()
	noNetwork.Spec.Network = nil
	if Covers(noNetwork, na("eth0", 2, "m-uid")) {
		t.Error("a Fence without a network part covers a network grant")
	}
}

// TestSharedHostAddresses: a lost host's address that a different host, not
// lost, also reports is never fenced (a docker0 bridge, a shared VIP); one
// unique to the lost host, or shared only with hosts that are lost too, is.
func TestSharedHostAddresses(t *testing.T) {
	on := func(name, cell, host string, lost bool, addrs ...string) runtimev1alpha1.MachineInstance {
		inst := runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: name, UID: types.UID(name)},
			Spec: runtimev1alpha1.MachineInstanceSpec{Role: runtimev1alpha1.RoleAssignment,
				CellRef: &runtimev1alpha1.CellObjectReference{Name: cell, UID: types.UID("uid-" + cell)}},
			Status: runtimev1alpha1.MachineInstanceStatus{HostAddresses: addrs},
		}
		if host != "" {
			inst.Status.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: types.UID("uid-" + host), Generation: "x"}
		}
		if lost {
			inst.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLocalRecovery, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonHostsLost}}
		}
		return inst
	}
	const docker0, unique, sharedWithLost = "172.17.0.1", "10.0.0.1", "10.0.9.9"
	self := on("web.e1", "cell-a", "host-1", true, unique, docker0, sharedWithLost)
	cell := &computev1alpha1.ComputeCell{Status: computev1alpha1.ComputeCellStatus{Hosts: []computev1alpha1.CellHost{
		{Name: "host-2"}, {Name: "listed", Lost: true}}}} // and host-4 is too new for its list
	for _, tt := range []struct {
		name   string
		others []runtimev1alpha1.MachineInstance
		want   []string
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
			name:   "an address shared only with a host that the cell lists as lost",
			others: []runtimev1alpha1.MachineInstance{on("db.e1", "cell-a", "listed", false, docker0)},
			want:   nil,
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
					Type: runtimev1alpha1.ConditionLocalRecovery, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReleaseUnsure,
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
			got := SharedHostAddresses(self.Status.HostAddresses, &self, cell, all)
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
