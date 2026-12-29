// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package grantassignment_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/api/runtime"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/admission/grantassignment"
)

func attrs(cur, old kruntime.Object, kind, resource string, u string) admission.Attributes {
	op := admission.Create
	if old != nil {
		op = admission.Update
	}
	return admission.NewAttributesRecord(cur, old, runtime.Kind(kind).WithVersion(""), "ns", "g",
		runtime.Resource(resource).WithVersion(""), "", op, nil, false, &user.DefaultInfo{Name: u})
}

func TestGrantAssignment(t *testing.T) {
	const w = int64(runtime.DelegatedEpochs)
	delegation := &grantassignment.Delegation{Subjects: &runtime.DelegatedSubjects{
		Volumes: []runtime.FenceVolume{{VolumeUID: "v", Pool: "ssd", UpToEpoch: 1 + w}},
		Plugins: []runtime.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtime.FenceInterface{{Name: "eth0", UpToEpoch: 1 + w}}}},
	}}
	instances := map[string]grantassignment.Instance{"web": {UID: "i1", Cell: cellRef("cell-a/ca1"), Delegation: delegation}, "unplaced": {UID: "i2", Delegation: delegation},
		"deleted":  {UID: "i3", Cell: cellRef("cell-a/ca1"), Deleted: true, Delegation: delegation},
		"reserved": {UID: "i4", Cell: cellRef("cell-a/ca1")}}
	p := grantassignment.New()
	p.SetInstance(func(_ context.Context, _, name string) (grantassignment.Instance, bool, error) {
		i, ok := instances[name]
		return i, ok, nil
	})
	if err := p.ValidateInitialization(); err != nil {
		t.Fatal(err)
	}
	na := func(instance, uid, pool string) *runtime.NetworkAttachment {
		g := &runtime.NetworkAttachment{Spec: runtime.NetworkAttachmentSpec{InstanceName: instance, InstanceUID: types.UID(uid), Interface: "eth0", Epoch: 1,
			PluginRef: &runtime.NetworkPluginReference{Name: "evpn"}, Delegation: &runtime.EpochDelegation{UpToEpoch: 1 + w}}}
		if pool != "" {
			g.Spec.CellRef = cellRef(pool)
		}
		return g
	}
	va := func(instance, uid, pool string) *runtime.VolumeAttachment {
		g := &runtime.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{storagev1alpha1.LabelVolumeUID: "v", storagev1alpha1.LabelVolumePool: "ssd"}},
			Spec:       runtime.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: types.UID(uid), Epoch: 1, Delegation: &runtime.EpochDelegation{UpToEpoch: 1 + w}}}
		if pool != "" {
			g.Spec.CellRef = cellRef(pool)
		}
		return g
	}
	for _, tc := range []struct {
		name     string
		old, cur *runtime.NetworkAttachment
		ok       bool
	}{
		{"create with the instance's UID", nil, na("web", "i1", ""), true},
		{"create with another UID", nil, na("web", "i0", ""), false},
		{"create for a missing instance", nil, na("gone", "i1", ""), false},
		{"create for an instance being deleted", nil, na("deleted", "i3", ""), false},
		{"create for an instance that only holds a place yet", nil, na("reserved", "i4", ""), false},
		{"assign the cell of an instance being deleted", na("deleted", "i3", ""), na("deleted", "i3", "cell-a/ca1"), true},
		{"create assigned to the instance's cell", nil, na("web", "i1", "cell-a/ca1"), true},
		{"create assigned to another cell", nil, na("web", "i1", "cell-b/cb1"), false},
		{"assign the instance's cell", na("web", "i1", ""), na("web", "i1", "cell-a/ca1"), true},
		{"assign another cell", na("web", "i1", ""), na("web", "i1", "cell-b/cb1"), false},
		// A cell recreated under the name is another cell (another UID).
		{"create assigned to a recreated cell of the name", nil, na("web", "i1", "cell-a/ca2"), false},
		{"assign a recreated cell of the name", na("web", "i1", ""), na("web", "i1", "cell-a/ca2"), false},
		{"assign while the instance is unplaced", na("unplaced", "i2", ""), na("unplaced", "i2", "cell-a/ca1"), false},
		{"assign after the instance was replaced", na("web", "i0", ""), na("web", "i0", "cell-a/ca1"), false},
		{"unchanged", na("web", "i1", "cell-a/ca1"), na("web", "i1", "cell-a/ca1"), true},
		{"unchanged after the instance was replaced", na("web", "i0", "cell-a/ca1"), na("web", "i0", "cell-a/ca1"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var old kruntime.Object
			if tc.old != nil {
				old = tc.old
			}
			if err := p.Validate(context.Background(), attrs(tc.cur, old, "NetworkAttachment", "networkattachments", "scheduler"), nil); (err == nil) != tc.ok {
				t.Errorf("NetworkAttachment: err = %v", err)
			}
			// The same rows for a VolumeAttachment.
			cur := va(tc.cur.Spec.InstanceName, string(tc.cur.Spec.InstanceUID), cellOf(tc.cur.Spec.CellRef))
			var oldVA kruntime.Object
			if tc.old != nil {
				oldVA = va(tc.old.Spec.InstanceName, string(tc.old.Spec.InstanceUID), cellOf(tc.old.Spec.CellRef))
			}
			if err := p.Validate(context.Background(), attrs(cur, oldVA, "VolumeAttachment", "volumeattachments", "scheduler"), nil); (err == nil) != tc.ok {
				t.Errorf("VolumeAttachment: err = %v", err)
			}
		})
	}

	owned := na("web", "i1", "")
	owned.OwnerReferences = []metav1.OwnerReference{{APIVersion: "runtime.ectobase.dev/v1alpha1", Kind: "MachineInstance", Name: "web", UID: "i0", Controller: ptr.To(true)}}
	if err := p.Validate(context.Background(), attrs(owned, nil, "NetworkAttachment", "networkattachments", "instance-controller"), nil); err == nil {
		t.Fatal("a controller ownerReference naming another UID than spec.instanceUID must be refused")
	}
	owned.OwnerReferences[0].UID = "i1"
	if err := p.Validate(context.Background(), attrs(owned, nil, "NetworkAttachment", "networkattachments", "instance-controller"), nil); err != nil {
		t.Fatalf("a controller ownerReference naming the grant's instance: %v", err)
	}
	foreignGroup := owned.DeepCopy()
	foreignGroup.OwnerReferences[0].APIVersion = "other.example/v1"
	if err := p.Validate(context.Background(), attrs(foreignGroup, nil, "NetworkAttachment", "networkattachments", "instance-controller"), nil); err == nil {
		t.Fatal("a controller ownerReference to a MachineInstance of another group must be refused")
	}
	// An update is checked too: a grant's controller cannot be moved to
	// another instance later.
	moved := owned.DeepCopy()
	moved.OwnerReferences[0].UID = "i0"
	if err := p.Validate(context.Background(), attrs(moved, owned, "NetworkAttachment", "networkattachments", "someone"), nil); err == nil {
		t.Fatal("an update naming another controller instance must be refused")
	}
	if err := p.Validate(context.Background(), attrs(owned.DeepCopy(), owned, "NetworkAttachment", "networkattachments", "someone"), nil); err != nil {
		t.Fatalf("an update keeping the controller: %v", err)
	}

	status := attrs(na("web", "i0", "cell-b/cb1"), na("web", "i0", ""), "NetworkAttachment", "networkattachments", "provider")
	status = admission.NewAttributesRecord(status.GetObject(), status.GetOldObject(), status.GetKind(), "ns", "g", status.GetResource(), "status",
		admission.Update, nil, false, status.GetUserInfo())
	if err := p.Validate(context.Background(), status, nil); err != nil {
		t.Fatalf("a status write is not checked (the strategy keeps the spec): %v", err)
	}
}

// A failed instance read is the server's fault: 500, not 403.
func TestGrantAssignmentReadFails(t *testing.T) {
	p := grantassignment.New()
	p.SetInstance(func(context.Context, string, string) (grantassignment.Instance, bool, error) {
		return grantassignment.Instance{}, false, errors.New("etcd unavailable")
	})
	g := &runtime.NetworkAttachment{Spec: runtime.NetworkAttachmentSpec{InstanceName: "web", InstanceUID: "i1"}}
	err := p.Validate(context.Background(), attrs(g, nil, "NetworkAttachment", "networkattachments", "scheduler"), nil)
	if !apierrors.IsInternalError(err) {
		t.Fatalf("err = %v, want an internal error", err)
	}
}

func TestGrantAssignmentNeedsALookup(t *testing.T) {
	if err := grantassignment.New().ValidateInitialization(); err == nil {
		t.Fatal("a plugin without a lookup must not initialize")
	}
}

// cellOf is r as "name/uid", "" for none.
func cellOf(r *runtime.CellObjectReference) string {
	if r == nil {
		return ""
	}
	return r.Name + "/" + string(r.UID)
}

// cellRef parses "name/uid" (nil for "").
func cellRef(s string) *runtime.CellObjectReference {
	if s == "" {
		return nil
	}
	name, uid, _ := strings.Cut(s, "/")
	return &runtime.CellObjectReference{Name: name, UID: types.UID(uid)}
}

// TestDelegatedGrants: a grant that delegates epochs is created only for a
// subject its assignment has on record, with the recorded epochs.
func TestDelegatedGrants(t *testing.T) {
	const w = int64(runtime.DelegatedEpochs)
	// An assignment that is being deleted, whose record is being released or not.
	ends := func(releasing bool) grantassignment.Instance {
		return grantassignment.Instance{UID: "i", Deleted: true, Delegation: &grantassignment.Delegation{Releasing: releasing,
			Subjects: &runtime.DelegatedSubjects{
				Volumes: []runtime.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 7 + w}},
				Plugins: []runtime.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtime.FenceInterface{{Name: "eth0", UpToEpoch: 3 + w}}}},
			}}}
	}
	instances := map[string]grantassignment.Instance{
		"released": ends(true),
		"ended":    ends(false), // Active still, Revoking with a reason, or Revoked
		"place":    {UID: "i"},
		"gone":     {UID: "i", Deleted: true},
		"bare":     {UID: "i", Delegation: &grantassignment.Delegation{}},
		"web": {UID: "i", Delegation: &grantassignment.Delegation{Subjects: &runtime.DelegatedSubjects{
			Volumes: []runtime.FenceVolume{{VolumeUID: "v1", Pool: "ssd", UpToEpoch: 7 + w}},
			Plugins: []runtime.FenceNetworkPlugin{{Plugin: "evpn", Interfaces: []runtime.FenceInterface{{Name: "eth0", UpToEpoch: 3 + w}, {Name: "eth2", UpToEpoch: 1004 + w}}}},
		}}},
	}
	p := grantassignment.New()
	p.SetInstance(func(_ context.Context, _, name string) (grantassignment.Instance, bool, error) {
		i, ok := instances[name]
		return i, ok, nil
	})
	upTo := func(e int64) *runtime.EpochDelegation {
		if e == 0 {
			return nil
		}
		return &runtime.EpochDelegation{UpToEpoch: e}
	}
	na := func(instance, iface, plugin string, epoch, end int64) *runtime.NetworkAttachment {
		return &runtime.NetworkAttachment{Spec: runtime.NetworkAttachmentSpec{InstanceName: instance, InstanceUID: "i", Interface: iface, Epoch: epoch,
			PluginRef: &runtime.NetworkPluginReference{Name: plugin}, Delegation: upTo(end)}}
	}
	va := func(instance, uid, pool string, epoch, end int64) *runtime.VolumeAttachment {
		return &runtime.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{storagev1alpha1.LabelVolumeUID: uid, storagev1alpha1.LabelVolumePool: pool}},
			Spec:       runtime.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: "i", Volume: "root", Epoch: epoch, Delegation: upTo(end)}}
	}
	for _, tc := range []struct {
		name string
		obj  kruntime.Object
		want string // "" is admitted
	}{
		{"a recorded interface", na("web", "eth0", "evpn", 3, 3+w), ""},
		{"a recorded interface with a range of its own", na("web", "eth2", "evpn", 1004, 1004+w), ""},
		{"that one at the Machine's epoch", na("web", "eth2", "evpn", 3, 3+w), "is recorded with epochs 1004 to"},
		{"a recorded volume", va("web", "v1", "ssd", 7, 7+w), ""},
		{"an interface not recorded", na("web", "eth1", "evpn", 3, 3+w), "is not in its record"},
		{"an interface of another plugin", na("web", "eth0", "bridge", 3, 3+w), "is not in its record"},
		{"an interface at another epoch", na("web", "eth0", "evpn", 4, 4+w), "is recorded with epochs 3 to"},
		{"a volume not recorded", va("web", "v2", "ssd", 7, 7+w), "is not in its record"},
		{"a volume in another pool", va("web", "v1", "hdd", 7, 7+w), "is not in its record"},
		{"a volume at an earlier range", va("web", "v1", "ssd", 6, 6+w), "is recorded with epochs 7 to"},
		{"a volume at the Machine's epoch", va("web", "v1", "ssd", 3, 3+w), "is recorded with epochs 7 to"},
		{"nothing recorded yet", na("bare", "eth0", "evpn", 3, 3+w), "is not in its record"},
		{"an assignment's grant that delegates nothing", na("web", "eth0", "evpn", 3, 0), "whose grants all delegate"},
		{"a place's grant that delegates", va("place", "v1", "ssd", 7, 7+w), "is no assignment"},
		{"a place's grant that delegates nothing", va("place", "v1", "ssd", 7, 0), "is no assignment"},
		{"a grant of a deleted place", va("gone", "v1", "ssd", 7, 7+w), "is no assignment"},
		{"a recorded interface, to release it", na("released", "eth0", "evpn", 3, 3+w), ""},
		{"a recorded volume, to release it", va("released", "v1", "ssd", 7, 7+w), ""},
		{"an interface not recorded, of a record being released", na("released", "eth1", "evpn", 3, 3+w), "is not in its record"},
		{"a volume not recorded, of a record being released", va("released", "v2", "ssd", 7, 7+w), "is not in its record"},
		{"an interface of an assignment being deleted", na("ended", "eth0", "evpn", 3, 3+w), "is being deleted"},
		{"a volume of an assignment being deleted", va("ended", "v1", "ssd", 7, 7+w), "is being deleted"},
	} {
		kind, resource := "NetworkAttachment", "networkattachments"
		if _, ok := tc.obj.(*runtime.VolumeAttachment); ok {
			kind, resource = "VolumeAttachment", "volumeattachments"
		}
		err := p.Validate(context.Background(), attrs(tc.obj, nil, kind, resource, "controller"), nil)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want != "" && (!apierrors.IsForbidden(err) || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: %v, want forbidden: %s", tc.name, err, tc.want)
		}
	}
}
