// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package boundary

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func vInstance(name string, uid types.UID, host, rv string) *runtimev1alpha1.MachineInstance {
	i := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: uid, ResourceVersion: rv}}
	if host != "" {
		i.Spec.HostRef = &runtimev1alpha1.LocalObjectReference{Name: host}
	}
	return i
}

func vGrant(name string, owner types.UID) *runtimev1alpha1.NetworkAttachment {
	return &runtimev1alpha1.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name,
		OwnerReferences: []metav1.OwnerReference{{Kind: "MachineInstance", APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Name: "web.e1", UID: owner, Controller: ptr.To(true)}}}}
}

func TestGraph(t *testing.T) {
	r := NewRevocations()
	r.SetFloor(1)
	g := NewGraph(r)
	a := &stopper{}
	if err := r.open("a", nil, a); err != nil {
		t.Fatal(err)
	}

	g.grantUpserted(KindNetworkAttachment, vGrant("before", "u1")) // a grant created before its instance
	g.instanceUpserted(nil, vInstance("web.e1", "u1", "a", "10"))  // bind
	g.grantUpserted(KindNetworkAttachment, vGrant("after", "u1"))
	for _, n := range []string{"before", "after"} {
		if !g.MayAccess("a", KindNetworkAttachment, "ns", n) || g.MayAccess("b", KindNetworkAttachment, "ns", n) {
			t.Fatalf("grant %s", n)
		}
	}
	if !g.MayAccess("a", KindMachineInstance, "ns", "web.e1") {
		t.Fatal("bound instance")
	}

	g.instanceUpserted(vInstance("web.e1", "u1", "a", "10"), vInstance("web.e1", "u1", "b", "20")) // rebind
	if !a.stopped {
		t.Fatal("rebinding away from a did not revoke a")
	}
	if g.MayAccess("a", KindNetworkAttachment, "ns", "before") || !g.MayAccess("b", KindNetworkAttachment, "ns", "before") {
		t.Fatal("after rebind")
	}

	b := &stopper{}
	_ = r.open("b", nil, b)
	g.instanceDeleted(cache.DeletedFinalStateUnknown{Key: "ns/web.e1", Obj: vInstance("web.e1", "u1", "b", "20")})
	if !b.stopped || g.MayAccess("b", KindMachineInstance, "ns", "web.e1") {
		t.Fatal("deletion (tombstone) did not revoke b")
	}

	g.instanceUpserted(nil, vInstance("web.e1", "u2", "a", "30")) // replacement, same name
	if g.MayAccess("a", KindNetworkAttachment, "ns", "before") {
		t.Fatal("a grant of the old UID is reachable through the replacement")
	}
}
