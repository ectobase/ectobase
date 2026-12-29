// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellagent

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func assertJSON(t *testing.T, got any, want string) {
	t.Helper()
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var g, w any
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("bad want JSON: %v", err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("mismatch\n got: %s\nwant: %s", raw, want)
	}
}

func instance(pool string) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e1", Namespace: "t", UID: "central-inst-uid", Labels: map[string]string{"runtime.ectobase.dev/epoch": "1"}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			Epoch:      1,
			Role:       runtimev1alpha1.RoleAssignment,
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.e1.eth0"}},
			Volumes: []runtimev1alpha1.InstanceVolume{
				{Name: "root", AttachmentName: "web.e1.root"},
			},
		},
	}
	if pool != "" {
		inst.Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: pool, UID: "cell-uid"}
	}
	return inst
}

func grants(netPhase, volPhase runtimev1alpha1.GrantPhase) Grants {
	return Grants{
		Network: map[string]*runtimev1alpha1.NetworkAttachment{"web.e1.eth0": {
			ObjectMeta: metav1.ObjectMeta{Name: "web.e1.eth0", Namespace: "t", UID: "na-uid"},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{
				ClassName: "evpn", InstanceName: "web.e1", InstanceUID: "central-inst-uid", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
				BackendRef: &runtimev1alpha1.TypedObjectReference{Kind: "FabricNIC", Name: "nic"},
				CellRef:    &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "cell-uid"},
			},
			Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: netPhase, Context: []byte("ctx")},
		}},
		Volume: map[string]*runtimev1alpha1.VolumeAttachment{"web.e1.root": {
			ObjectMeta: metav1.ObjectMeta{Name: "web.e1.root", Namespace: "t", UID: "va-uid"},
			Spec: runtimev1alpha1.VolumeAttachmentSpec{
				VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "disk"}, InstanceName: "web.e1", InstanceUID: "central-inst-uid", Volume: "root", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			},
			Status: runtimev1alpha1.VolumeAttachmentStatus{Phase: volPhase},
		}},
	}
}

func TestDeliverable(t *testing.T) {
	cell := "cell-a"
	ready := runtimev1alpha1.GrantPhaseReady
	// readyOn returns Ready grants whose volume grant is placed on cell ("" for unplaced).
	readyOn := func(pool string) Grants {
		g := grants(ready, ready)
		if pool != "" {
			g.Volume["web.e1.root"].Spec.CellRef = &runtimev1alpha1.CellObjectReference{Name: pool, UID: "cell-uid"}
		}
		return g
	}
	changed := func(change func(Grants)) Grants {
		g := readyOn(cell)
		change(g)
		return g
	}
	tests := []struct {
		name   string
		inst   *runtimev1alpha1.MachineInstance
		grants Grants
		want   bool
	}{
		{name: "placed on the served cell, all grants Ready on it", inst: instance("cell-a"), grants: readyOn("cell-a"), want: true},
		{name: "a disk has its own epoch", inst: instance(cell), grants: changed(func(g Grants) {
			g.Volume["web.e1.root"].Spec.Epoch = 7
		}), want: true},
		{name: "an interface that was added later has its own epoch", inst: instance(cell), grants: changed(func(g Grants) {
			g.Network["web.e1.eth0"].Spec.Epoch = 1006
		}), want: true},
		{name: "an interface of an earlier assignment", inst: instance(cell), grants: changed(func(g Grants) {
			g.Network["web.e1.eth0"].Spec.InstanceUID = "earlier"
		})},
		{name: "an interface names another assignment", inst: instance(cell), grants: changed(func(g Grants) {
			g.Network["web.e1.eth0"].Spec.InstanceName = "other"
		})},
		{name: "a disk of an earlier assignment", inst: instance(cell), grants: changed(func(g Grants) {
			g.Volume["web.e1.root"].Spec.InstanceUID = "earlier"
		})},
		{name: "a disk names another assignment", inst: instance(cell), grants: changed(func(g Grants) {
			g.Volume["web.e1.root"].Spec.InstanceName = "other"
		})},
		{name: "not placed", inst: instance(""), grants: readyOn("cell-a")},
		{name: "placed on another cell", inst: instance("cell-b"), grants: readyOn("cell-a")},
		{name: "a grant only Constrained", inst: instance("cell-a"), grants: grants(ready, runtimev1alpha1.GrantPhaseConstrained)},
		{name: "a grant missing", inst: instance("cell-a"), grants: Grants{Network: readyOn("cell-a").Network}},
		{name: "a grant Ready but not placed", inst: instance("cell-a"), grants: readyOn("")},
		{name: "a grant Ready on a different cell", inst: instance("cell-a"), grants: readyOn("cell-b")},
		{name: "a grant Ready on an earlier cell of the name", inst: instance("cell-a"), grants: func() Grants {
			g := readyOn("cell-a")
			g.Volume["web.e1.root"].Spec.CellRef.UID = "earlier-cell-uid"
			return g
		}()},
		{name: "a grant being deleted", inst: instance("cell-a"), grants: func() Grants {
			g := readyOn("cell-a")
			g.Volume["web.e1.root"].DeletionTimestamp = &metav1.Time{Time: time.Now()}
			return g
		}()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Deliverable(tt.inst, tt.grants, cell); got != tt.want {
				t.Fatalf("Deliverable = %v, want %v", got, tt.want)
			}
		})
	}
}

// An instance that holds a place has no grants to wait for. An assignment has.
func TestPlacedOn(t *testing.T) {
	place := func(cell string) *runtimev1alpha1.MachineInstance {
		inst := instance(cell)
		inst.Spec.Role, inst.Spec.Reservation = runtimev1alpha1.RoleReservation, &runtimev1alpha1.InstanceReservation{}
		return inst
	}
	for _, tt := range []struct {
		name string
		inst *runtimev1alpha1.MachineInstance
		want bool
	}{
		{"on the served cell", place("cell-a"), true},
		{"on another cell", place("cell-b"), false},
		{"on none yet", place(""), false},
		{"no place", instance("cell-a"), false},
	} {
		if got := placedOn(tt.inst, "cell-a"); got != tt.want {
			t.Errorf("%s: %t, want %t", tt.name, got, tt.want)
		}
	}
}

func TestInstanceReplica(t *testing.T) {
	replica, err := InstanceReplica(instance("cell-a"))
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, replica, `{
		"kind": "MachineInstance",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {
			"name": "web.e1",
			"namespace": "t",
			"labels": {"runtime.ectobase.dev/epoch": "1", "runtime.ectobase.dev/central-uid": "central-inst-uid"}
		},
		"spec": {
			"machineRef": {"name": "", "uid": ""},
			"epoch": 1,
			"role": "Assignment",
			"class": {"name": "small"},
			"cellRef": {"name": "cell-a", "uid": "cell-uid"},
			"interfaces": [{"name": "eth0", "attachmentName": "web.e1.eth0"}],
			"volumes": [{"name": "root", "attachmentName": "web.e1.root"}]
		}
	}`)
}

// TestNetworkAttachmentReplica: the copy keeps the central instance's UID in
// spec.instanceUID (cell-controllers spec §12), its ownerReference names the
// pool-local instance.
func TestNetworkAttachmentReplica(t *testing.T) {
	na := grants(runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady).Network["web.e1.eth0"]
	obj, status, err := NetworkAttachmentReplica(na, "replica-inst-uid")
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, obj, `{
		"kind": "NetworkAttachment",
		"apiVersion": "runtime.ectobase.dev/v1alpha1",
		"metadata": {
			"name": "web.e1.eth0",
			"namespace": "t",
			"labels": {"runtime.ectobase.dev/central-uid": "na-uid"},
			"ownerReferences": [{
				"apiVersion": "runtime.ectobase.dev/v1alpha1", "kind": "MachineInstance", "name": "web.e1",
				"uid": "replica-inst-uid", "controller": true, "blockOwnerDeletion": true
			}]
		},
		"spec": {
			"className": "evpn", "instanceName": "web.e1", "instanceUID": "central-inst-uid", "interface": "eth0",
			"cellRef": {"name": "cell-a", "uid": "cell-uid"}, "epoch": 1, "mode": "Active"
		}
	}`)
	assertJSON(t, status.Status, `{"phase": "Ready", "context": "Y3R4"}`)
}

func TestVolumeAttachmentReplica(t *testing.T) {
	va := grants(runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady).Volume["web.e1.root"]
	obj, status, err := VolumeAttachmentReplica(va, "replica-inst-uid")
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, obj.Spec, `{"volumeRef": {"name": "disk"}, "instanceName": "web.e1", "instanceUID": "central-inst-uid", "volume": "root", "epoch": 1, "mode": "Active"}`)
	assertJSON(t, obj.Labels, `{"runtime.ectobase.dev/central-uid": "va-uid"}`)
	assertJSON(t, status.Status, `{"phase": "Ready"}`)
}

func TestSuperseded(t *testing.T) {
	copied := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{
		Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "inst-uid"},
	}}
	unlabeled := &runtimev1alpha1.MachineInstance{}
	tests := []struct {
		name   string
		copied *runtimev1alpha1.MachineInstance
		live   string
		want   bool
	}{
		{name: "original gone", copied: copied, want: true},
		{name: "original replaced by a new incarnation", copied: copied, live: "new-uid", want: true},
		{name: "original live, the copy's incarnation", copied: copied, live: "inst-uid", want: false},
		{name: "a copy without a central UID", copied: unlabeled, live: "inst-uid", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Superseded(tt.copied, types.UID(tt.live)); got != tt.want {
				t.Fatalf("Superseded = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDecide(t *testing.T) {
	central := instance("cell-a")
	same := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{
		Labels: map[string]string{runtimev1alpha1.LabelCentralUID: string(central.UID)},
	}}
	other := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{
		Labels: map[string]string{runtimev1alpha1.LabelCentralUID: "older-incarnation"},
	}}
	going := central.DeepCopy()
	going.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	tests := []struct {
		name        string
		central     *runtimev1alpha1.MachineInstance
		replica     *runtimev1alpha1.MachineInstance
		deliverable bool
		want        Fate
	}{
		{name: "neither exists", want: Keep},
		{name: "central gone", replica: same, want: Delete},
		{name: "new incarnation", central: central, replica: other, deliverable: true, want: Delete},
		{name: "delivered, keep in sync", central: central, replica: same, want: Sync},
		{name: "deliverable, not yet delivered", central: central, deliverable: true, want: Sync},
		{name: "not yet deliverable", central: central, want: Keep},
		{name: "central being deleted", central: going, replica: same, deliverable: true, want: Delete},
		{name: "central being deleted, not delivered", central: going, deliverable: true, want: Keep},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Decide(tt.central, tt.replica, tt.deliverable); got != tt.want {
				t.Fatalf("Decide = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNetworkAttachmentReplicaKeepsThePins(t *testing.T) {
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "web.e1.eth0", Namespace: "t", UID: "c-uid"},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: "web.e1", InstanceUID: "central-inst-uid", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
			PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "evpn.ectobase.dev", UID: "plugin-uid"}, LiveMigration: true, DeviceKinds: []runtimev1alpha1.DeviceKind{runtimev1alpha1.DeviceKindTAP},
			Selectors: []runtimev1alpha1.NetworkPluginSelector{{CEL: &runtimev1alpha1.CELSelector{Expression: "plugin.name != ''"}}}},
	}
	obj, _, err := NetworkAttachmentReplica(na, "i-uid")
	if err != nil {
		t.Fatal(err)
	}
	s := obj.Spec
	if s.PluginRef == nil || *s.PluginRef.Name != "evpn.ectobase.dev" || *s.PluginRef.UID != "plugin-uid" || !ptr.Deref(s.LiveMigration, false) || len(s.DeviceKinds) != 1 || s.DeviceKinds[0] != runtimev1alpha1.DeviceKindTAP ||
		len(s.Selectors) != 1 || s.Selectors[0].CEL == nil || ptr.Deref(s.Selectors[0].CEL.Expression, "") != "plugin.name != ''" {
		t.Fatalf("the pool copy loses what the grant pinned: %+v", s)
	}

	// A grant that pins no live migration, no selectors and no device kinds
	// keeps its plugin, and its copy pins none of the others either.
	na.Spec.LiveMigration, na.Spec.Selectors, na.Spec.DeviceKinds = false, nil, nil
	obj, _, err = NetworkAttachmentReplica(na, "i-uid")
	if err != nil {
		t.Fatal(err)
	}
	s = obj.Spec
	if s.PluginRef == nil || *s.PluginRef.Name != "evpn.ectobase.dev" || *s.PluginRef.UID != "plugin-uid" || ptr.Deref(s.LiveMigration, false) || len(s.DeviceKinds) != 0 || len(s.Selectors) != 0 {
		t.Fatalf("the pool copy of a grant without live migration, selectors or device kinds: %+v", s)
	}
}

// TestReplicasNeverCarryTheHostLabel: the host label is cell-owned (spec
// §4.4); a central object that carries one does not hand it to its copy.
func TestReplicasNeverCarryTheHostLabel(t *testing.T) {
	inst := instance("cell-a")
	inst.Labels = map[string]string{runtimev1alpha1.LabelHost: "mallory", "keep": "me"}
	replica, err := InstanceReplica(inst)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := replica.Labels[runtimev1alpha1.LabelHost]; ok || replica.Labels["keep"] != "me" {
		t.Errorf("instance replica labels %v", replica.Labels)
	}
	na := &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Name: "n", Namespace: "ns", UID: "cn",
		Labels: map[string]string{runtimev1alpha1.LabelHost: "mallory"}}, Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "i", InstanceUID: "central-i-uid"}}
	obj, _, err := NetworkAttachmentReplica(na, "pool-uid")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := obj.Labels[runtimev1alpha1.LabelHost]; ok {
		t.Errorf("network attachment replica labels %v", obj.Labels)
	}
	va := &runtimev1alpha1.VolumeAttachment{ObjectMeta: metav1.ObjectMeta{Name: "v", Namespace: "ns", UID: "cv",
		Labels: map[string]string{runtimev1alpha1.LabelHost: "mallory"}}, Spec: runtimev1alpha1.VolumeAttachmentSpec{InstanceName: "i", InstanceUID: "central-i-uid"}}
	vobj, _, err := VolumeAttachmentReplica(va, "pool-uid")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := vobj.Labels[runtimev1alpha1.LabelHost]; ok {
		t.Errorf("volume attachment replica labels %v", vobj.Labels)
	}
}

// TestInstanceReplicaNeverCarriesTheHostRef: spec.hostRef is the cell's
// host scheduler's (spec §4.4). A central instance that carries one (central
// refuses it; an older object might) does not hand it to its copy: the
// cell agent's forced apply would place the copy past the host scheduler, or,
// on a bound copy, be refused as a rebind and stop its sync.
func TestInstanceReplicaNeverCarriesTheHostRef(t *testing.T) {
	inst := instance("cell-a")
	inst.Spec.HostRef = &runtimev1alpha1.HostReference{Name: "mallory", UID: "host-uid", Generation: "x"}
	replica, err := InstanceReplica(inst)
	if err != nil {
		t.Fatal(err)
	}
	if replica.Spec.HostRef != nil {
		t.Errorf("the replica carries central's hostRef %v", *replica.Spec.HostRef.Name)
	}
}

// TestInstanceReplicaCarriesItsMachineUID: every instance copy carries the
// machine-uid label, equal to its spec.machineRef.uid, whatever central's
// labels say: the cell's sibling exclusion keys a host's allocation on it
// (cell allocation and fencing design §10 A6).
func TestInstanceReplicaCarriesItsMachineUID(t *testing.T) {
	for name, labels := range map[string]map[string]string{
		"none":    nil,
		"another": {runtimev1alpha1.LabelMachineUID: "someone-else"},
		"its own": {runtimev1alpha1.LabelMachineUID: "m-uid"},
	} {
		inst := instance("cell-a")
		inst.Spec.MachineRef.UID = "m-uid"
		inst.Labels = labels
		replica, err := InstanceReplica(inst)
		if err != nil {
			t.Fatal(err)
		}
		if got := replica.Labels[runtimev1alpha1.LabelMachineUID]; got != "m-uid" {
			t.Errorf("%s: the copy's machine-uid label is %q", name, got)
		}
	}
}

// A grant copy carries its provider's Ready condition, and only that one. Nothing of a
// host is on it, whatever central's grant says. A volume grant copy carries the cell agent's
// finalizer.
func TestReplicasCarryTheProvidersReady(t *testing.T) {
	g := grants(runtimev1alpha1.GrantPhaseReady, runtimev1alpha1.GrantPhaseReady)
	ready := metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady,
		Message: "handed over", ObservedGeneration: 3, LastTransitionTime: metav1.NewTime(time.Unix(100, 0).UTC())}
	other := metav1.Condition{Type: "Other", Status: metav1.ConditionTrue, Reason: "X", LastTransitionTime: ready.LastTransitionTime}
	na, va := g.Network["web.e1.eth0"], g.Volume["web.e1.root"]
	na.Status.Conditions = []metav1.Condition{other, ready}
	host := runtimev1alpha1.HostReference{Name: "h1", UID: "u1", Generation: "x"}
	na.Status.CommittedBinding, na.Status.PromotedEpoch = &runtimev1alpha1.NetworkBinding{Data: []byte("vtep-1"), Epoch: 2}, 2
	va.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 1, HostRef: host, InstanceUID: "central-inst-uid", MachineEpoch: 1}
	va.Status.Authorization = &runtimev1alpha1.VolumeAuthorization{BindingRevision: 1, HostRef: host, Credential: []byte("k")}
	va.Status.PromotedEpoch, va.Status.Handover = 1, &runtimev1alpha1.VolumeHandover{Source: runtimev1alpha1.HandoverFenced}
	va.Status.Conditions = []metav1.Condition{ready, other}
	want := `{"phase": "Ready", %s"conditions": [{"type": "Ready", "status": "True", "observedGeneration": 3,
		"lastTransitionTime": "1970-01-01T00:01:40Z", "reason": "Ready", "message": "handed over"}]}`
	_, nstatus, err := NetworkAttachmentReplica(na, "i-uid")
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, nstatus.Status, fmt.Sprintf(want, `"context": "Y3R4", `))
	vobj, vstatus, err := VolumeAttachmentReplica(va, "i-uid")
	if err != nil {
		t.Fatal(err)
	}
	assertJSON(t, vstatus.Status, fmt.Sprintf(want, ""))
	if len(vobj.Finalizers) != 1 || vobj.Finalizers[0] != runtimev1alpha1.FinalizerCellAgent {
		t.Fatalf("the volume grant copy's finalizers %v, want the cell agent's", vobj.Finalizers)
	}
}
