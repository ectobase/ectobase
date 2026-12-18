// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package grantassignment_test

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	"github.com/ectobase/ectobase/api/runtime"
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
	instances := map[string]grantassignment.Instance{"web": {UID: "i1", Pool: "pool-a"}, "unplaced": {UID: "i2"}}
	p := grantassignment.New()
	p.SetInstance(func(_ context.Context, _, name string) (grantassignment.Instance, bool, error) {
		i, ok := instances[name]
		return i, ok, nil
	})
	if err := p.ValidateInitialization(); err != nil {
		t.Fatal(err)
	}
	na := func(instance, uid, pool string) *runtime.NetworkAttachment {
		g := &runtime.NetworkAttachment{Spec: runtime.NetworkAttachmentSpec{InstanceName: instance, InstanceUID: types.UID(uid)}}
		if pool != "" {
			g.Spec.PoolRef = &runtime.LocalObjectReference{Name: pool}
		}
		return g
	}
	va := func(instance, uid, pool string) *runtime.VolumeAttachment {
		g := &runtime.VolumeAttachment{Spec: runtime.VolumeAttachmentSpec{InstanceName: instance, InstanceUID: types.UID(uid)}}
		if pool != "" {
			g.Spec.PoolRef = &runtime.LocalObjectReference{Name: pool}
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
		{"create assigned to the instance's pool", nil, na("web", "i1", "pool-a"), true},
		{"create assigned to another pool", nil, na("web", "i1", "pool-b"), false},
		{"assign the instance's pool", na("web", "i1", ""), na("web", "i1", "pool-a"), true},
		{"assign another pool", na("web", "i1", ""), na("web", "i1", "pool-b"), false},
		{"assign while the instance is unplaced", na("unplaced", "i2", ""), na("unplaced", "i2", "pool-a"), false},
		{"assign after the instance was replaced", na("web", "i0", ""), na("web", "i0", "pool-a"), false},
		{"unchanged", na("web", "i1", "pool-a"), na("web", "i1", "pool-a"), true},
		{"unchanged after the instance was replaced", na("web", "i0", "pool-a"), na("web", "i0", "pool-a"), true},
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
			cur := va(tc.cur.Spec.InstanceName, string(tc.cur.Spec.InstanceUID), poolOf(tc.cur.Spec.PoolRef))
			var oldVA kruntime.Object
			if tc.old != nil {
				oldVA = va(tc.old.Spec.InstanceName, string(tc.old.Spec.InstanceUID), poolOf(tc.old.Spec.PoolRef))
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

	status := attrs(na("web", "i0", "pool-b"), na("web", "i0", ""), "NetworkAttachment", "networkattachments", "provider")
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

func poolOf(r *runtime.LocalObjectReference) string {
	if r == nil {
		return ""
	}
	return r.Name
}
